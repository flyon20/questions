from __future__ import annotations

import os
from dataclasses import dataclass


def _get_int(name: str, default: int) -> int:
    value = os.getenv(name)
    return default if value is None else int(value)


def _get_float(name: str, default: float) -> float:
    value = os.getenv(name)
    return default if value is None else float(value)


@dataclass(slots=True)
class Settings:
    database_url: str = os.getenv(
        "DATABASE_URL",
        "mysql+aiomysql://root:password@127.0.0.1:3306/fastapi_jobs",
    )
    job_stage_duration_seconds: float = _get_float("JOB_STAGE_DURATION_SECONDS", 2.0)
    job_failure_probability: float = _get_float("JOB_FAILURE_PROBABILITY", 0.3)
    job_max_retries: int = _get_int("JOB_MAX_RETRIES", 3)
    job_concurrency_limit: int = _get_int("JOB_CONCURRENCY_LIMIT", 1)
    job_retry_backoff_seconds: float = _get_float("JOB_RETRY_BACKOFF_SECONDS", 1.0)
    job_list_page_size: int = _get_int("JOB_LIST_PAGE_SIZE", 10)

