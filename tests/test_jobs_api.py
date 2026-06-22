import logging

import pytest
from httpx import ASGITransport, AsyncClient

from app.main import create_app
from app.settings import Settings
from tests.conftest import wait_for_status


@pytest.mark.anyio
async def test_created_job_can_be_queried(client):
    response = await client.post(
        "/jobs",
        json={
            "source_url": "https://example.com/source.mp4",
            "task_type": "video",
            "parameters": {"quality": "high"},
            "client_request_id": "req-001",
        },
    )
    assert response.status_code == 201
    job = response.json()
    assert job["status"] in {"PENDING", "RUNNING"}
    assert job["progress"] == 0

    fetched = await client.get(f"/jobs/{job['job_id']}")
    assert fetched.status_code == 200
    assert fetched.json()["job_id"] == job["job_id"]

    finished = await wait_for_status(client, job["job_id"], "SUCCESS")
    assert finished["progress"] == 100


@pytest.mark.anyio
async def test_successful_job_emits_key_lifecycle_logs(client, caplog):
    caplog.set_level(logging.INFO, logger="uvicorn.error")

    response = await client.post(
        "/jobs",
        json={
            "source_url": "https://example.com/source.mp4",
            "task_type": "video",
            "parameters": {"quality": "high"},
            "client_request_id": "req-logs",
        },
    )

    assert response.status_code == 201
    job_id = response.json()["job_id"]
    await wait_for_status(client, job_id, "SUCCESS")

    messages = "\n".join(record.getMessage() for record in caplog.records)
    assert f"=======JOB_START======= job_id={job_id}" in messages
    assert f"=======STAGE_START======= job_id={job_id} stage=download" in messages
    assert f"=======JOB_SUCCESS======= job_id={job_id}" in messages


@pytest.mark.anyio
async def test_idempotency_key_reuses_existing_job(client):
    payload = {
        "source_url": "https://example.com/source.mp4",
        "task_type": "video",
        "parameters": {"quality": "high"},
        "client_request_id": "req-duplicate",
    }
    headers = {"Idempotency-Key": "idem-123"}

    first = await client.post("/jobs", json=payload, headers=headers)
    second = await client.post("/jobs", json=payload, headers=headers)

    assert first.status_code == 201
    assert second.status_code == 200
    assert first.json()["job_id"] == second.json()["job_id"]

    listing = await client.get("/jobs")
    assert listing.status_code == 200
    assert listing.json()["total"] == 1


@pytest.mark.anyio
async def test_same_idempotency_key_wins_over_changed_client_request_id(client):
    headers = {"Idempotency-Key": "idem-stable"}

    first = await client.post(
        "/jobs",
        json={
            "source_url": "https://example.com/source.mp4",
            "task_type": "video",
            "parameters": {"quality": "high"},
            "client_request_id": "req-original",
        },
        headers=headers,
    )
    second = await client.post(
        "/jobs",
        json={
            "source_url": "https://example.com/source.mp4",
            "task_type": "video",
            "parameters": {"quality": "low"},
            "client_request_id": "req-changed",
        },
        headers=headers,
    )

    assert first.status_code == 201
    assert second.status_code == 200
    assert second.json()["job_id"] == first.json()["job_id"]
    assert second.json()["client_request_id"] == "req-original"


@pytest.mark.anyio
async def test_cancel_running_job_marks_it_cancelled(client):
    response = await client.post(
        "/jobs",
        json={
            "source_url": "https://example.com/source.mp4",
            "task_type": "video",
            "parameters": {"quality": "high"},
            "client_request_id": "req-cancel",
        },
    )
    job_id = response.json()["job_id"]

    await wait_for_status(client, job_id, "RUNNING")

    cancel = await client.post(f"/jobs/{job_id}/cancel")
    assert cancel.status_code == 200

    cancelled = await wait_for_status(client, job_id, "CANCELLED")
    assert cancelled["progress"] < 100


@pytest.mark.anyio
async def test_failed_job_records_each_retry_attempt(mysql_database_url):
    application = create_app(
        Settings(
            database_url=mysql_database_url,
            job_stage_duration_seconds=0.01,
            job_failure_probability=1.0,
            job_max_retries=2,
            job_concurrency_limit=1,
            job_retry_backoff_seconds=0.01,
        )
    )

    async with application.router.lifespan_context(application):
        async with AsyncClient(
            transport=ASGITransport(app=application),
            base_url="http://testserver",
        ) as retry_client:
            response = await retry_client.post(
                "/jobs",
                json={
                    "source_url": "https://example.com/source.mp4",
                    "task_type": "video",
                    "parameters": {"quality": "high"},
                    "client_request_id": "req-retry",
                },
            )

            assert response.status_code == 201
            failed = await wait_for_status(retry_client, response.json()["job_id"], "FAILED")
            assert failed["attempts"] == 3
