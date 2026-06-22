from __future__ import annotations

import asyncio
import logging
import random
import uuid
from collections import defaultdict
from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException, status
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Job, utcnow
from app.schemas import JobCreateRequest, JobListResponse, JobResponse, JobStatus
from app.settings import Settings


logger = logging.getLogger("uvicorn.error")

STAGES: list[tuple[str, int]] = [
    ("download", 25),
    ("transcribe", 50),
    ("ai_analysis", 75),
    ("render", 100),
]


def _normalize_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _normalize_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_normalize_value(v) for v in value]
    return value


def _job_to_response(job: Job) -> JobResponse:
    return JobResponse(
        job_id=job.job_id,
        status=JobStatus(job.status),
        progress=job.progress,
        task_type=job.task_type,
        source_url=job.source_url,
        parameters=_normalize_value(job.parameters or {}),
        attempts=job.attempts,
        current_stage=job.current_stage,
        error_message=job.error_message,
        idempotency_key=job.idempotency_key,
        client_request_id=job.client_request_id,
        created_at=job.created_at,
        updated_at=job.updated_at,
    )


@dataclass(slots=True)
class JobSnapshot:
    job_id: str
    status: JobStatus
    progress: int
    task_type: str
    source_url: str
    parameters: dict[str, Any]
    attempts: int
    current_stage: str | None
    error_message: str | None
    idempotency_key: str | None
    client_request_id: str | None
    created_at: Any
    updated_at: Any

    @classmethod
    def from_model(cls, job: Job) -> "JobSnapshot":
        return cls(
            job_id=job.job_id,
            status=JobStatus(job.status),
            progress=job.progress,
            task_type=job.task_type,
            source_url=job.source_url,
            parameters=_normalize_value(job.parameters or {}),
            attempts=job.attempts,
            current_stage=job.current_stage,
            error_message=job.error_message,
            idempotency_key=job.idempotency_key,
            client_request_id=job.client_request_id,
            created_at=job.created_at,
            updated_at=job.updated_at,
        )

    def as_response(self) -> JobResponse:
        return JobResponse.model_validate(self.__dict__)


class JobService:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession], settings: Settings):
        self._session_factory = session_factory
        self._settings = settings
        self._tasks: dict[str, asyncio.Task[None]] = {}
        self._limiters: dict[str, asyncio.Semaphore] = {}
        self._subscribers: dict[str, set[asyncio.Queue[JobResponse]]] = defaultdict(set)
        self._lock = asyncio.Lock()

    @property
    def settings(self) -> Settings:
        return self._settings

    async def create_job(self, payload: JobCreateRequest, idempotency_key: str | None) -> tuple[JobResponse, bool]:
        if not idempotency_key and not payload.client_request_id:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Idempotency-Key or client_request_id is required",
            )

        existing = await self.find_existing_job(idempotency_key, payload.client_request_id)
        if existing:
            logger.info(
                "=======IDEMPOTENCY_HIT======= job_id=%s task_type=%s idempotency_key=%s client_request_id=%s",
                existing.job_id,
                existing.task_type,
                idempotency_key,
                payload.client_request_id,
            )
            return _job_to_response(existing), False

        job = Job(
            job_id=str(uuid.uuid4()),
            idempotency_key=idempotency_key,
            client_request_id=payload.client_request_id,
            source_url=payload.source_url,
            task_type=payload.task_type or "default",
            parameters=payload.model_dump(mode="json")["parameters"],
            status=JobStatus.PENDING.value,
            progress=0,
            current_stage=None,
            attempts=0,
            error_message=None,
        )
        async with self._session_factory() as session:
            session.add(job)
            try:
                await session.commit()
            except IntegrityError:
                await session.rollback()
                existing = await self.find_existing_job(idempotency_key, payload.client_request_id)
                if existing:
                    return _job_to_response(existing), False
                raise

        self._schedule_job(job.job_id)
        logger.info(
            "=======JOB_SUBMIT======= job_id=%s task_type=%s idempotency_key=%s client_request_id=%s",
            job.job_id,
            job.task_type,
            idempotency_key,
            payload.client_request_id,
        )
        fresh = await self.get_job(job.job_id)
        assert fresh is not None
        return _job_to_response(fresh), True

    async def get_job(self, job_id: str) -> Job | None:
        async with self._session_factory() as session:
            return await session.get(Job, job_id)

    async def get_job_by_key(
        self, *, idempotency_key: str | None = None, client_request_id: str | None = None
    ) -> Job | None:
        if not idempotency_key and not client_request_id:
            return None
        async with self._session_factory() as session:
            stmt = select(Job)
            if idempotency_key:
                stmt = stmt.where(Job.idempotency_key == idempotency_key)
            if client_request_id:
                stmt = stmt.where(Job.client_request_id == client_request_id)
            result = await session.execute(stmt)
            return result.scalar_one_or_none()

    async def find_existing_job(self, idempotency_key: str | None, client_request_id: str | None) -> Job | None:
        existing_by_header = await self.get_job_by_key(idempotency_key=idempotency_key)
        existing_by_request = await self.get_job_by_key(client_request_id=client_request_id)
        if (
            existing_by_header
            and existing_by_request
            and existing_by_header.job_id != existing_by_request.job_id
        ):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Idempotency-Key and client_request_id point to different jobs",
            )
        return existing_by_header or existing_by_request

    async def list_jobs(self, status_filter: JobStatus | None, page: int, page_size: int) -> JobListResponse:
        offset = (page - 1) * page_size
        async with self._session_factory() as session:
            conditions = []
            if status_filter:
                conditions.append(Job.status == status_filter.value)
            total_stmt = select(func.count()).select_from(Job)
            items_stmt = select(Job).order_by(Job.created_at.desc()).offset(offset).limit(page_size)
            if conditions:
                total_stmt = total_stmt.where(*conditions)
                items_stmt = items_stmt.where(*conditions)
            total_result = await session.execute(total_stmt)
            items_result = await session.execute(items_stmt)
            total = int(total_result.scalar_one())
            items = [_job_to_response(job) for job in items_result.scalars().all()]
        return JobListResponse(items=items, total=total, page=page, page_size=page_size)

    async def cancel_job(self, job_id: str) -> JobResponse:
        async with self._session_factory() as session:
            job = await session.get(Job, job_id)
            if not job:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
            if job.status in {JobStatus.SUCCESS.value, JobStatus.FAILED.value, JobStatus.CANCELLED.value}:
                return _job_to_response(job)
            previous_status = job.status
            job.status = JobStatus.CANCELLED.value
            job.error_message = "cancelled by request"
            job.updated_at = utcnow()
            await session.commit()
            logger.info(
                "=======JOB_CANCEL======= job_id=%s task_type=%s previous_status=%s",
                job.job_id,
                job.task_type,
                previous_status,
            )

        task = self._tasks.get(job_id)
        if task and not task.done():
            task.cancel()

        snapshot = await self.get_job(job_id)
        assert snapshot is not None
        return _job_to_response(snapshot)

    async def subscribe(self, job_id: str) -> AsyncIterator[asyncio.Queue[JobResponse]]:
        queue: asyncio.Queue[JobResponse] = asyncio.Queue(maxsize=100)
        async with self._lock:
            self._subscribers[job_id].add(queue)
        try:
            yield queue
        finally:
            async with self._lock:
                self._subscribers[job_id].discard(queue)
                if not self._subscribers[job_id]:
                    self._subscribers.pop(job_id, None)

    async def get_stream_payload(self, job_id: str) -> JobResponse:
        job = await self.get_job(job_id)
        if not job:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
        return _job_to_response(job)

    async def shutdown(self) -> None:
        tasks = [task for task in self._tasks.values() if not task.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks.clear()

    def _limiter_for(self, task_type: str) -> asyncio.Semaphore:
        if task_type not in self._limiters:
            self._limiters[task_type] = asyncio.Semaphore(self._settings.job_concurrency_limit)
        return self._limiters[task_type]

    def _schedule_job(self, job_id: str) -> None:
        task = asyncio.create_task(self._process_job(job_id))
        self._tasks[job_id] = task
        task.add_done_callback(lambda finished: self._tasks.pop(job_id, None))

    async def _publish(self, job: Job) -> None:
        snapshot = _job_to_response(job)
        async with self._lock:
            queues = list(self._subscribers.get(job.job_id, set()))
        for queue in queues:
            if queue.full():
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                queue.put_nowait(snapshot)
            except asyncio.QueueFull:
                pass

    async def _update_job(self, job_id: str, **fields: Any) -> Job:
        async with self._session_factory() as session:
            job = await session.get(Job, job_id)
            if not job:
                raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
            for key, value in fields.items():
                setattr(job, key, value)
            job.updated_at = utcnow()
            await session.commit()
            await session.refresh(job)
        await self._publish(job)
        return job

    async def _maybe_sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    async def _process_job(self, job_id: str) -> None:
        async with self._session_factory() as session:
            job = await session.get(Job, job_id)
            if not job or job.status == JobStatus.CANCELLED.value:
                return
            task_type = job.task_type

        limiter = self._limiter_for(task_type)
        logger.info("=======WAIT_RESOURCE======= job_id=%s task_type=%s", job_id, task_type)
        async with limiter:
            try:
                logger.info("=======JOB_START======= job_id=%s task_type=%s", job_id, task_type)
                current = await self._update_job(
                    job_id,
                    status=JobStatus.RUNNING.value,
                    progress=0,
                    current_stage=None,
                    error_message=None,
                )
                await self._publish(current)
                await self._run_with_retries(job_id)
            except asyncio.CancelledError:
                try:
                    logger.info("=======JOB_INTERRUPTED======= job_id=%s task_type=%s", job_id, task_type)
                    cancelled = await self._update_job(
                        job_id,
                        status=JobStatus.CANCELLED.value,
                        error_message="cancelled by request",
                    )
                    await self._publish(cancelled)
                except Exception:
                    pass
            except Exception as exc:
                logger.exception(
                    "=======JOB_EXCEPTION======= job_id=%s task_type=%s error=%s",
                    job_id,
                    task_type,
                    exc,
                )
                failed = await self._update_job(
                    job_id,
                    status=JobStatus.FAILED.value,
                    error_message=str(exc),
                )
                await self._publish(failed)

    async def _run_with_retries(self, job_id: str) -> None:
        for retry_index in range(self._settings.job_max_retries + 1):
            try:
                if retry_index > 0:
                    logger.info(
                        "=======JOB_RETRY======= job_id=%s attempt=%s max_retries=%s",
                        job_id,
                        retry_index + 1,
                        self._settings.job_max_retries,
                    )
                    await self._update_job(
                        job_id,
                        status=JobStatus.RETRYING.value,
                        error_message=None,
                    )
                    await asyncio.sleep(self._settings.job_retry_backoff_seconds * (2**(retry_index - 1)))

                await self._update_job(job_id, attempts=retry_index + 1)
                await self._run_once(job_id)
                job = await self._update_job(
                    job_id,
                    status=JobStatus.SUCCESS.value,
                    progress=100,
                    current_stage="finished",
                    error_message=None,
                )
                logger.info(
                    "=======JOB_SUCCESS======= job_id=%s attempts=%s",
                    job_id,
                    retry_index + 1,
                )
                await self._publish(job)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if retry_index >= self._settings.job_max_retries:
                    logger.warning(
                        "=======JOB_FAILED======= job_id=%s attempts=%s error=%s",
                        job_id,
                        retry_index + 1,
                        exc,
                    )
                    job = await self._update_job(
                        job_id,
                        status=JobStatus.FAILED.value,
                        error_message=str(exc),
                    )
                    await self._publish(job)
                    return
                await self._update_job(
                    job_id,
                    status=JobStatus.RETRYING.value,
                    error_message=str(exc),
                )

    async def _run_once(self, job_id: str) -> None:
        for stage_name, progress in STAGES:
            logger.info("=======STAGE_START======= job_id=%s stage=%s", job_id, stage_name)
            await self._update_job(job_id, current_stage=stage_name)
            await self._maybe_sleep(self._settings.job_stage_duration_seconds)
            if random.random() < self._settings.job_failure_probability:
                logger.warning("=======STAGE_FAILED======= job_id=%s stage=%s", job_id, stage_name)
                raise RuntimeError(f"{stage_name} failed")
            job = await self._update_job(job_id, progress=progress)
            logger.info(
                "=======STAGE_DONE======= job_id=%s stage=%s progress=%s",
                job_id,
                stage_name,
                progress,
            )
            await self._publish(job)
