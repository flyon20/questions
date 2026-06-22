from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import StreamingResponse

from app.database import create_engine_and_sessionmaker, dispose_engine, init_db
from app.schemas import JobCreateRequest, JobListResponse, JobResponse, JobStatus
from app.service import JobService, _job_to_response
from app.settings import Settings


def get_service(request: Request) -> JobService:
    return request.app.state.job_service


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings: Settings = app.state.settings
    engine, session_factory = create_engine_and_sessionmaker(settings.database_url)
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.state.job_service = JobService(session_factory, settings)
    await init_db(engine)
    try:
        yield
    finally:
        await app.state.job_service.shutdown()
        await dispose_engine(engine)


def create_app(settings: Settings | None = None) -> FastAPI:
    app = FastAPI(title="FastAPI Job SaaS", lifespan=lifespan)
    app.state.settings = settings or Settings()

    @app.post("/jobs", response_model=JobResponse, status_code=201)
    async def create_job(
        payload: JobCreateRequest,
        response: Response,
        request: Request,
        service: JobService = Depends(get_service),
    ):
        idempotency_key = request.headers.get("Idempotency-Key")
        job, created = await service.create_job(payload, idempotency_key)
        response.status_code = 201 if created else 200
        return job

    @app.get("/jobs/{job_id}", response_model=JobResponse)
    async def get_job(job_id: str, service: JobService = Depends(get_service)):
        job = await service.get_job(job_id)
        if not job:
            raise HTTPException(status_code=404, detail="Job not found")
        return _job_to_response(job)

    @app.get("/jobs", response_model=JobListResponse)
    async def list_jobs(
        status: JobStatus | None = None,
        page: int = 1,
        page_size: int | None = None,
        service: JobService = Depends(get_service),
    ):
        effective_page_size = page_size or service.settings.job_list_page_size
        return await service.list_jobs(status, page, effective_page_size)

    @app.post("/jobs/{job_id}/cancel", response_model=JobResponse)
    async def cancel_job(job_id: str, service: JobService = Depends(get_service)):
        return await service.cancel_job(job_id)

    @app.get("/jobs/{job_id}/events")
    async def stream_job(job_id: str, service: JobService = Depends(get_service)):
        async def event_generator():
            current = await service.get_stream_payload(job_id)
            yield f"event: job.update\ndata: {current.model_dump_json()}\n\n"
            if current.status in {JobStatus.SUCCESS, JobStatus.FAILED, JobStatus.CANCELLED}:
                return

            async for queue in service.subscribe(job_id):
                while True:
                    payload = await queue.get()
                    yield f"event: job.update\ndata: {payload.model_dump_json()}\n\n"
                    if payload.status in {JobStatus.SUCCESS, JobStatus.FAILED, JobStatus.CANCELLED}:
                        return

        return StreamingResponse(event_generator(), media_type="text/event-stream")

    return app

