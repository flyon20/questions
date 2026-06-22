from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Any

from pydantic import BaseModel, Field


class JobStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    RETRYING = "RETRYING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class JobCreateRequest(BaseModel):
    source_url: str
    parameters: dict[str, Any] = Field(default_factory=dict)
    task_type: str = "default"
    client_request_id: str | None = None


class JobResponse(BaseModel):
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
    created_at: datetime
    updated_at: datetime

    model_config = {"from_attributes": True}


class JobListResponse(BaseModel):
    items: list[JobResponse]
    total: int
    page: int
    page_size: int


class ProgressEvent(BaseModel):
    event: str = "job.update"
    data: JobResponse

