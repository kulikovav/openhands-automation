"""Governed entrypoint jobs: dispatch, reconciliation, cancel, and logs."""

import asyncio
import json
import uuid
from datetime import timedelta
from typing import Any
from unittest.mock import MagicMock

import httpx
import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker
from sqlalchemy.orm import selectinload

from openhands.automation.backends.governed import (
    ExecutionClaim,
    cancel_governed_job,
    claim_execution,
    governed_job_id_for,
)
from openhands.automation.backends.job import JOB_KEY_HEADER
from openhands.automation.config import ServiceSettings, clear_config_cache
from openhands.automation.dispatcher import _execute_run
from openhands.automation.models import (
    Automation,
    AutomationRun,
    AutomationRunStatus,
    TarballUpload,
    UploadStatus,
)
from openhands.automation.schemas import AutomationRunResponse
from openhands.automation.targets import JOB_CAPABILITY, resolve_target
from openhands.automation.utils.tarball_validation import build_internal_url
from openhands.automation.utils.time import utcnow
from openhands.automation.watchdog import prune_job_outputs, reconcile_governed_runs


TEST_USER_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
TEST_ORG_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")
TARGET_ID = "governed-job"
TARGET_URL = "https://governed.example:8443"
TARGET_ORIGIN = "https://governed.example:8443"
TARGET_SECRET = "sk-session-secret-do-not-reuse"
JOB_KEY = "sk-job-secret-do-not-leak"
PROFILE_ID = "0a1b2c3d-0000-4000-8000-000000000042"
BUNDLE_BYTES = b"job-bundle-bytes"
BASE_ENTRY = {
    "id": TARGET_ID,
    "name": "Governed Job Target",
    "url": TARGET_URL,
    "api_key": TARGET_SECRET,
    "agent_profile_id": PROFILE_ID,
    "kinds": ["script"],
}


@pytest.fixture(autouse=True)
def reset_config_cache():
    clear_config_cache()
    yield
    clear_config_cache()


@pytest.fixture
def tarball_store(monkeypatch):
    store = MagicMock()
    monkeypatch.setattr("openhands.automation.storage.get_file_store", lambda: store)
    return store


async def store_upload(session_factory, *, job_compatible: bool = True) -> str:
    upload_id = uuid.uuid4()
    async with session_factory() as session:
        session.add(
            TarballUpload(
                id=upload_id,
                user_id=TEST_USER_ID,
                org_id=TEST_ORG_ID,
                name="bundle",
                job_compatible=job_compatible,
                status=UploadStatus.COMPLETED,
                storage_path=f"uploads/{upload_id}.tar.gz",
            )
        )
        await session.commit()
    return build_internal_url(upload_id)


async def make_script_run(
    session_factory,
    *,
    tarball_path: str,
    timeout_at=None,
    automation_id: uuid.UUID | None = None,
    kind: str = "script",
) -> AutomationRun:
    async with session_factory() as session:
        automation = Automation(
            id=automation_id or uuid.uuid4(),
            user_id=TEST_USER_ID,
            created_by_user_id=TEST_USER_ID,
            org_id=TEST_ORG_ID,
            name="Job Bundle",
            preset_metadata=(
                {"template": {"id": "job-bundle", "version": "1.0.0"}}
                if kind == "script"
                else None
            ),
            trigger={"type": "cron", "schedule": "0 9 * * 1", "timezone": "UTC"},
            tarball_path=tarball_path,
            entrypoint="python3 main.py",
            target_id=TARGET_ID,
        )
        run = AutomationRun(
            id=uuid.uuid4(),
            automation=automation,
            status=AutomationRunStatus.RUNNING,
            started_at=utcnow(),
            timeout_at=timeout_at or (utcnow() + timedelta(hours=1)),
            target_id=TARGET_ID,
            target_name="Governed Job Target",
        )
        session.add(run)
        await session.commit()
        return run


async def reload_run(session_factory, run_id) -> AutomationRun:
    async with session_factory() as session:
        return (
            (
                await session.execute(
                    select(AutomationRun)
                    .where(AutomationRun.id == run_id)
                    .options(selectinload(AutomationRun.automation))
                )
            )
            .scalars()
            .one()
        )


def configure_target(monkeypatch, automation_id: uuid.UUID, **overrides) -> None:
    entry = {
        **BASE_ENTRY,
        "job_api_key": JOB_KEY,
        "job_automation_ids": [str(automation_id)],
        **overrides,
    }
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([entry]))
    clear_config_cache()


class FakeJobServer:
    """The target's job API, plus /server_info, as the httpx transport sees it."""

    def __init__(self):
        self.requests: list[tuple[str, str]] = []
        self.headers: list[dict[str, str]] = []
        self.put_bodies: list[dict[str, Any]] = []
        self.get_body: dict[str, Any] = {"state": "running"}
        self.get_status = 200
        self.delete_status = 204
        self.capabilities = [JOB_CAPABILITY]
        self.fail_put_once = False

    def client(self) -> httpx.AsyncClient:
        return httpx.AsyncClient(transport=httpx.MockTransport(self.handle))

    async def handle(self, request: httpx.Request) -> httpx.Response:
        self.requests.append((request.method, request.url.path))
        self.headers.append(dict(request.headers))
        if request.method == "GET" and request.url.path == "/server_info":
            return httpx.Response(200, json={"capabilities": self.capabilities})
        if request.url.path.startswith("/api/automation-jobs/"):
            if request.method == "PUT":
                self.put_bodies.append(json.loads(request.content))
                if self.fail_put_once:
                    self.fail_put_once = False
                    raise httpx.ReadTimeout("lost acknowledgement", request=request)
                return httpx.Response(202, json={"state": "running"})
            if request.method == "GET":
                return httpx.Response(self.get_status, json=self.get_body)
            if request.method == "DELETE":
                return httpx.Response(self.delete_status)
        return httpx.Response(404, json={"detail": "unexpected"})


async def dispatch(run, session_factory, client):
    await _execute_run(run, ServiceSettings(), session_factory, client)


class TestJobDispatch:
    @pytest.mark.parametrize("kind", ["script", "custom_tarball"])
    async def test_target_routes_new_stored_bundles_to_jobs_without_enrollment(
        self, async_session_factory, tarball_store, monkeypatch, kind
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(async_session_factory),
            kind=kind,
        )
        configure_target(
            monkeypatch,
            run.automation_id,
            job_automation_ids=[],
            job_bundle_default=True,
            kinds=[kind],
        )
        server = FakeJobServer()

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        assert server.requests[-1] == ("PUT", f"/api/automation-jobs/{run.id}")
        assert (await reload_run(async_session_factory, run.id)).conversation_id is None

    async def test_simultaneous_dispatches_send_one_put(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(async_session_factory),
        )
        duplicate = await reload_run(async_session_factory, run.id)
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()

        async with server.client() as client:
            await asyncio.gather(
                dispatch(run, async_session_factory, client),
                dispatch(duplicate, async_session_factory, client),
            )

        assert server.requests.count(("PUT", f"/api/automation-jobs/{run.id}")) == 1

    async def test_one_put_by_run_id_with_the_separate_job_key(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        monkeypatch.setenv("AUTOMATION_KV_SECRET", "run-secret-for-testing-0123456789")
        tarball_store.read.return_value = BUNDLE_BYTES
        tarball_path = await store_upload(async_session_factory)
        run = await make_script_run(async_session_factory, tarball_path=tarball_path)
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        assert server.requests[-1] == (
            "PUT",
            f"/api/automation-jobs/{governed_job_id_for(run.id)}",
        )
        job_headers = [
            headers
            for method_path, headers in zip(server.requests, server.headers)
            if method_path[0] == "PUT"
        ]
        header_name = JOB_KEY_HEADER.lower()
        assert job_headers[0][header_name] == JOB_KEY
        assert job_headers[0][header_name] != TARGET_SECRET
        [body] = server.put_bodies
        assert body["timeout_seconds"] > 0
        assert body["bundle"]["entrypoint"] == "python3 main.py"
        assert body["bundle"]["tarball_b64"]
        # The run-scoped KV token rides the bundle to the target, never the
        # persisted claim.
        assert body["bundle"]["env"]["AUTOMATION_KV_TOKEN"]

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_mode == "job"
        assert stored.conversation_id is None
        claim = ExecutionClaim.from_dict(stored.execution_claim)
        assert claim is not None and claim.is_job
        assert claim.job_id == str(run.id)
        assert "AUTOMATION_KV_TOKEN" not in json.dumps(stored.execution_claim)

    async def test_missing_capability_fails_closed_without_a_claim(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        tarball_path = await store_upload(async_session_factory)
        run = await make_script_run(async_session_factory, tarball_path=tarball_path)
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()
        server.capabilities = []

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.FAILED
        assert stored.status_detail is not None
        assert stored.status_detail["code"] == "job_capability_unavailable"
        assert stored.execution_claim is None
        assert server.put_bodies == []

    async def test_ambiguous_put_keeps_the_claim_and_never_replays(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        tarball_path = await store_upload(async_session_factory)
        run = await make_script_run(async_session_factory, tarball_path=tarball_path)
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()
        server.fail_put_once = True

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)
            second = await reload_run(async_session_factory, run.id)
            await dispatch(second, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_claim is not None
        assert stored.conversation_id is None
        # One PUT, the ambiguous one. The second dispatch only reads the claim.
        assert len(server.put_bodies) == 1

    async def test_a_declared_job_compatible_upload_admits_a_job(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(async_session_factory, job_compatible=True),
        )
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_mode == "job"
        assert stored.conversation_id is None
        assert server.requests[-1] == ("PUT", f"/api/automation-jobs/{run.id}")

    async def test_a_compatible_upload_under_job_bundle_default_admits_a_job(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(async_session_factory, job_compatible=True),
        )
        configure_target(
            monkeypatch,
            run.automation_id,
            job_automation_ids=[],
            job_bundle_default=True,
        )
        server = FakeJobServer()

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_mode == "job"
        assert stored.conversation_id is None
        assert server.requests[-1] == ("PUT", f"/api/automation-jobs/{run.id}")

    async def test_default_keeps_an_incompatible_upload_on_the_conversation_route(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(
                async_session_factory, job_compatible=False
            ),
        )
        configure_target(
            monkeypatch,
            run.automation_id,
            job_automation_ids=[],
            job_bundle_default=True,
        )
        server = FakeJobServer()
        server.capabilities = [
            "automation_bundle_v1",
            "automation_bundle_env_v1",
        ]

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        # The bundle's declaration wins over the group default: no job, no
        # refusal, and the conversation start is attempted.
        assert stored.execution_mode is None
        assert server.put_bodies == []
        assert any(path == "/api/conversations" for _, path in server.requests)
        assert (stored.status_detail or {}).get("code") != "bundle_job_incompatible"

    async def test_an_explicitly_enrolled_incompatible_upload_is_refused_before_the_put(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        run = await make_script_run(
            async_session_factory,
            tarball_path=await store_upload(
                async_session_factory, job_compatible=False
            ),
        )
        configure_target(monkeypatch, run.automation_id)
        server = FakeJobServer()

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.FAILED
        assert stored.status_detail is not None
        assert stored.status_detail["code"] == "bundle_job_incompatible"
        assert stored.execution_mode == "job"
        # No sandbox: no job PUT and no conversation start.
        assert stored.execution_claim is None
        assert server.put_bodies == []
        assert all(path != "/api/conversations" for _, path in server.requests)

    async def test_no_opt_in_keeps_the_conversation_route(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        tarball_store.read.return_value = BUNDLE_BYTES
        tarball_path = await store_upload(async_session_factory, job_compatible=False)
        run = await make_script_run(async_session_factory, tarball_path=tarball_path)
        monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([{**BASE_ENTRY}]))
        clear_config_cache()
        server = FakeJobServer()
        server.capabilities = [
            "automation_bundle_v1",
            "automation_bundle_env_v1",
        ]

        async with server.client() as client:
            await dispatch(run, async_session_factory, client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_mode is None
        assert server.put_bodies == []
        # The legacy path starts a conversation, not a job.
        assert any(path == "/api/conversations" for _, path in server.requests)


class TestJobReconcile:
    async def test_exit_zero_completes_and_stores_the_output(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        claim = await claim_execution(async_session_factory, run, target, mode="job")
        assert claim is not None
        server = FakeJobServer()
        server.get_body = {
            "state": "exited",
            "exit_code": 0,
            "stdout": "all good",
            "stderr": "",
            "stdout_truncated": False,
            "stderr_truncated": False,
            "cleanup_pending": True,
        }

        async with server.client() as client:
            marked = await reconcile_governed_runs(async_session_factory, client=client)

        assert marked == 1
        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.COMPLETED
        assert stored.execution_output is not None
        assert stored.execution_output["state"] == "available"
        assert stored.execution_output["stdout"] == "all good"
        assert stored.execution_output["stdout_truncated"] is False
        assert ("DELETE", f"/api/automation-jobs/{run.id}") in server.requests
        claim_after = ExecutionClaim.from_dict(stored.execution_claim)
        assert claim_after is not None and claim_after.job_cleanup_pending is False

    async def test_nonzero_exit_keeps_log_content_out_of_status(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        server = FakeJobServer()
        server.get_body = {
            "state": "exited",
            "exit_code": 2,
            "stdout": "OUTPUTMARKER",
            "stderr": "ERRORMARKER",
            "cleanup_pending": False,
        }

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.FAILED
        assert stored.status_detail is not None
        assert stored.status_detail["code"] == "job_exited"
        assert "OUTPUTMARKER" not in (stored.error_detail or "")
        assert "ERRORMARKER" not in (stored.error_detail or "")
        assert "OUTPUTMARKER" not in json.dumps(stored.status_detail)
        assert stored.execution_output is not None
        assert stored.execution_output["stdout"] == "OUTPUTMARKER"

    @pytest.mark.parametrize(
        ("state", "code", "run_status"),
        [
            ("timed_out", "job_timed_out", AutomationRunStatus.FAILED),
            ("cancelled", "job_cancelled", AutomationRunStatus.CANCELLED),
            (
                "result_unavailable",
                "job_result_unavailable",
                AutomationRunStatus.FAILED,
            ),
            (
                "preparation_failed",
                "job_preparation_failed",
                AutomationRunStatus.FAILED,
            ),
        ],
    )
    async def test_terminal_states_stay_distinct(
        self,
        async_session_factory,
        tarball_store,
        monkeypatch,
        state,
        code,
        run_status,
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        server = FakeJobServer()
        server.get_body = {"state": state, "exit_code": None, "cleanup_pending": False}

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == run_status
        if run_status is AutomationRunStatus.FAILED:
            assert stored.status_detail is not None
            assert stored.status_detail["code"] == code

    async def test_missing_job_after_the_start_grace_is_unavailable(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        # Age the claim past the start grace.
        async with async_session_factory() as session:
            stored = await session.get(AutomationRun, run.id)
            assert stored is not None
            claim = ExecutionClaim.from_dict(stored.execution_claim)
            assert claim is not None
            stored.execution_claim = ExecutionClaim(
                target_id=claim.target_id,
                target_url=claim.target_url,
                claimed_at=(utcnow() - timedelta(minutes=10)).isoformat(),
                mode="job",
                job_id=claim.job_id,
            ).to_dict()
            await session.commit()
        server = FakeJobServer()
        server.get_status = 404
        server.get_body = {"detail": "gone"}

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.FAILED
        assert stored.status_detail is not None
        assert stored.status_detail["code"] == "job_result_unavailable"

    async def test_output_is_bounded_and_flagged(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        monkeypatch.setenv("AUTOMATION_JOB_OUTPUT_MAX_CHARS", "5")
        clear_config_cache()
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        server = FakeJobServer()
        server.get_body = {
            "state": "exited",
            "exit_code": 0,
            "stdout": "123456789",
            "stderr": "ab",
            "cleanup_pending": False,
        }

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.execution_output is not None
        assert stored.execution_output["stdout"] == "56789"
        assert stored.execution_output["stdout_truncated"] is True
        assert stored.execution_output["stderr"] == "ab"
        assert stored.execution_output["stderr_truncated"] is False

    async def test_a_drained_target_still_reconciles_a_stored_job_claim(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        # The operator stops new starts but keeps the job key for cleanup.
        monkeypatch.setenv(
            "AUTOMATION_TARGETS",
            json.dumps(
                [
                    {
                        **BASE_ENTRY,
                        "job_api_key": JOB_KEY,
                        "job_automation_ids": [],
                    }
                ]
            ),
        )
        clear_config_cache()
        server = FakeJobServer()
        server.get_body = {
            "state": "exited",
            "exit_code": 0,
            "cleanup_pending": True,
        }

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.COMPLETED
        assert ("DELETE", f"/api/automation-jobs/{run.id}") in server.requests

    @pytest.mark.parametrize("delete_status", [202, 503])
    async def test_unconfirmed_cleanup_leaves_the_janitor_stamp(
        self, async_session_factory, tarball_store, monkeypatch, delete_status
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        server = FakeJobServer()
        server.get_body = {
            "state": "exited",
            "exit_code": 0,
            "cleanup_pending": True,
        }
        server.delete_status = delete_status

        async with server.client() as client:
            await reconcile_governed_runs(async_session_factory, client=client)

        stored = await reload_run(async_session_factory, run.id)
        assert stored.status == AutomationRunStatus.COMPLETED
        assert stored.sandbox_cleanup_due_at is not None


class TestJobCancelAndLogs:
    async def test_retention_sweep_advances_past_expired_outputs(
        self, dual_db_engine, monkeypatch
    ):
        async_session_factory = async_sessionmaker(
            dual_db_engine, expire_on_commit=False
        )
        monkeypatch.setenv("AUTOMATION_JOB_OUTPUT_RETENTION_DAYS", "1")
        monkeypatch.setattr(
            "openhands.automation.watchdog.JOB_OUTPUT_PRUNE_BATCH_SIZE", 1
        )
        expired = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        due = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        legacy = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        now = utcnow()
        async with async_session_factory() as session:
            for run in (expired, due, legacy):
                stored = await session.get(AutomationRun, run.id)
                stored.status = AutomationRunStatus.COMPLETED
                stored.completed_at = now - timedelta(days=2)
                if run.id == expired.id:
                    stored.completed_at = now - timedelta(days=3)
                    stored.execution_mode = "job"
                    stored.execution_output = {"state": "expired"}
                if run.id == due.id:
                    stored.execution_mode = "job"
                    stored.execution_output = {"state": "available", "stdout": "old"}
            await session.commit()

        assert await prune_job_outputs(async_session_factory) == 1
        assert (await reload_run(async_session_factory, due.id)).execution_output == {
            "state": "expired"
        }
        assert (
            await reload_run(async_session_factory, legacy.id)
        ).execution_output is None
        assert await prune_job_outputs(async_session_factory) == 0

    async def test_cancel_deletes_the_job_by_run_id(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        run = await reload_run(async_session_factory, run.id)
        server = FakeJobServer()

        async with server.client() as client:
            done = await cancel_governed_job(client, run)

        assert done is True
        assert server.requests == [("DELETE", f"/api/automation-jobs/{run.id}")]

    async def test_run_response_reports_the_job_mode(
        self, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        target = resolve_target(TARGET_ID)
        assert target is not None
        await claim_execution(async_session_factory, run, target, mode="job")
        stored = await reload_run(async_session_factory, run.id)

        response = AutomationRunResponse.model_validate(stored)

        assert response.execution_mode == "job"

    async def test_logs_route_serves_a_stored_artifact(
        self, async_client, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        async with async_session_factory() as session:
            stored = await session.get(AutomationRun, run.id)
            assert stored is not None
            stored.execution_mode = "job"
            stored.execution_output = {
                "stdout": "hello",
                "stderr": "oops",
                "stdout_truncated": False,
                "stderr_truncated": True,
                "state": "available",
                "stored_at": utcnow().isoformat(),
            }
            await session.commit()

        response = await async_client.get(f"/api/automation/v1/runs/{run.id}/logs")

        assert response.status_code == 200
        assert response.json() == {
            "stdout": "hello",
            "stderr": "oops",
            "stdout_truncated": False,
            "stderr_truncated": True,
            "state": "available",
        }

    async def test_logs_route_reports_pending_and_expired(
        self, async_client, async_session_factory, tarball_store, monkeypatch
    ):
        pending = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        async with async_session_factory() as session:
            stored = await session.get(AutomationRun, pending.id)
            assert stored is not None
            stored.execution_mode = "job"
            await session.commit()

        response = await async_client.get(f"/api/automation/v1/runs/{pending.id}/logs")
        assert response.json()["state"] == "pending"

        expired = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        async with async_session_factory() as session:
            stored = await session.get(AutomationRun, expired.id)
            assert stored is not None
            stored.execution_mode = "job"
            stored.status = AutomationRunStatus.COMPLETED
            stored.execution_output = {
                "state": "expired",
                "stored_at": utcnow().isoformat(),
            }
            await session.commit()

        response = await async_client.get(f"/api/automation/v1/runs/{expired.id}/logs")
        assert response.json()["state"] == "expired"

    async def test_logs_route_hides_another_orgs_run(
        self, async_client, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        async with async_session_factory() as session:
            automation = await session.get(Automation, run.automation_id)
            assert automation is not None
            automation.org_id = uuid.uuid4()
            await session.commit()

        response = await async_client.get(f"/api/automation/v1/runs/{run.id}/logs")

        assert response.status_code == 404

    async def test_capabilities_never_expose_the_job_key(
        self, async_client, async_session_factory, tarball_store, monkeypatch
    ):
        run = await make_script_run(
            async_session_factory, tarball_path=build_internal_url(uuid.uuid4())
        )
        configure_target(monkeypatch, run.automation_id)
        monkeypatch.setenv("AUTOMATION_SERVICE_KEY", "service-key")
        clear_config_cache()

        response = await async_client.get("/api/automation/v1/capabilities")

        assert response.status_code == 200
        assert JOB_KEY not in response.text
        assert "governedAutomationJobs" in response.json()["features"]
