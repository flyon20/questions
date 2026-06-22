import asyncio
import os
import uuid
from collections.abc import AsyncIterator

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from app.main import create_app
from app.settings import Settings


@pytest.fixture
def mysql_database_url() -> str:
    base_url = os.getenv("DATABASE_URL")
    if not base_url:
        raise RuntimeError("Set DATABASE_URL to a local MySQL connection string before running tests")

    url = make_url(base_url)
    if "mysql" not in url.drivername:
        raise RuntimeError("DATABASE_URL must point to MySQL for this test suite")

    db_name = f"fastapi_jobs_test_{uuid.uuid4().hex[:8]}"
    admin_url = url.set(database=os.getenv("MYSQL_ADMIN_DATABASE", "mysql")).render_as_string(
        hide_password=False
    )
    test_url = url.set(database=db_name).render_as_string(hide_password=False)

    asyncio.run(_create_database(admin_url, db_name))
    try:
        yield test_url
    finally:
        asyncio.run(_drop_database(admin_url, db_name))


async def _create_database(admin_url: str, db_name: str) -> None:
    admin_engine = create_async_engine(admin_url, future=True)
    async with admin_engine.begin() as conn:
        await conn.execute(
            text(f"CREATE DATABASE `{db_name}` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        )
    await admin_engine.dispose()


async def _drop_database(admin_url: str, db_name: str) -> None:
    cleanup_engine = create_async_engine(admin_url, future=True)
    async with cleanup_engine.begin() as conn:
        await conn.execute(text(f"DROP DATABASE IF EXISTS `{db_name}`"))
    await cleanup_engine.dispose()


@pytest.fixture
def test_settings(mysql_database_url: str) -> Settings:
    return Settings(
        database_url=mysql_database_url,
        job_stage_duration_seconds=0.05,
        job_failure_probability=0.0,
        job_max_retries=3,
        job_concurrency_limit=1,
        job_retry_backoff_seconds=0.01,
    )


@pytest.fixture
async def app(test_settings: Settings):
    application = create_app(test_settings)
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture
async def client(app) -> AsyncIterator[AsyncClient]:
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
    ) as async_client:
        yield async_client


async def wait_for_status(client: AsyncClient, job_id: str, expected: str, timeout: float = 5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        response = await client.get(f"/jobs/{job_id}")
        response.raise_for_status()
        payload = response.json()
        if payload["status"] == expected:
            return payload
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError(f"job {job_id} did not reach {expected}: {payload}")
        await asyncio.sleep(0.05)
