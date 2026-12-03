"""The run-scoped entrypoint job API on a governed execution target.

A job is one short-lived command in a fresh sandbox on the target, addressed by
the automation run id. The service stages the run's bundle with an idempotent
PUT, observes it with GET, and asks the target to stop or clean it with DELETE.
The job key is separate from the Agent Server session key and is never logged.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Any
from urllib.parse import quote

import httpx

from openhands.automation.backends.base import AutomationBundle
from openhands.automation.targets import AutomationTarget


JOB_PATH = "/api/automation-jobs"
JOB_KEY_HEADER = "X-Automation-Job-Key"
JOB_REQUEST_TIMEOUT_SECONDS = 30.0


class JobState(StrEnum):
    """The target's view of one job."""

    RUNNING = "running"
    EXITED = "exited"
    PREPARATION_FAILED = "preparation_failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    RESULT_UNAVAILABLE = "result_unavailable"

    @property
    def terminal(self) -> bool:
        return self is not JobState.RUNNING


@dataclass(frozen=True)
class JobObservation:
    """One parsed job response, including the bounded output it carries."""

    state: JobState
    exit_code: int | None = None
    stdout: str | None = None
    stderr: str | None = None
    stdout_truncated: bool = False
    stderr_truncated: bool = False
    cleanup_pending: bool = False
    detail: str | None = None
    # A 404: the target has no job record. The caller decides whether the
    # claim is still inside its start grace or the result is truly gone.
    missing: bool = False


@dataclass(frozen=True)
class JobStartOutcome:
    """The one idempotent PUT's acknowledgement."""

    confirmed: bool = False
    # The request may have reached the target before the failure. The claim
    # stays and GET reconciles by the run id; the PUT is never replayed.
    ambiguous: bool = False
    error: str | None = None
    status_code: int | None = None


def job_url(target: AutomationTarget, run_id: object) -> str:
    """The target's job resource for one automation run."""
    return f"{target.url}{JOB_PATH}/{quote(str(run_id), safe='')}"


class JobAuthError(RuntimeError):
    """The target has no job credential; the session key is never reused."""


def job_headers(target: AutomationTarget) -> dict[str, str]:
    """The job API's own credential, never the Agent Server session key."""
    if not target.job_api_key:
        raise JobAuthError(
            "The target has no job_api_key; refusing to reuse the session key"
        )
    return {JOB_KEY_HEADER: target.job_api_key}


def _optional_text(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _flag(value: object) -> bool:
    return value if isinstance(value, bool) else False


def parse_job_observation(body: object) -> JobObservation | None:
    """Parse one response body strictly; None means a malformed reply.

    A malformed body is not a terminal result: the caller retries on its next
    pass, and the run deadline bounds the wait.
    """
    if not isinstance(body, dict):
        return None
    try:
        state = JobState(str(body.get("state")))
    except ValueError:
        return None
    exit_code = body.get("exit_code")
    if exit_code is not None and (
        type(exit_code) is not int or not 0 <= exit_code <= 255
    ):
        return None
    if state is JobState.EXITED and exit_code is None:
        # An exit state without a code cannot prove success or failure.
        return JobObservation(state=JobState.RESULT_UNAVAILABLE)
    if any(
        not isinstance(body.get(name), (str, type(None)))
        for name in ("stdout", "stderr")
    ):
        return None
    return JobObservation(
        state=state,
        exit_code=exit_code,
        stdout=_optional_text(body.get("stdout")),
        stderr=_optional_text(body.get("stderr")),
        stdout_truncated=_flag(body.get("stdout_truncated")),
        stderr_truncated=_flag(body.get("stderr_truncated")),
        cleanup_pending=_flag(body.get("cleanup_pending")),
    )


async def put_job(
    client: httpx.AsyncClient,
    target: AutomationTarget,
    run_id: object,
    *,
    bundle: AutomationBundle,
    timeout_seconds: int,
) -> JobStartOutcome:
    """Stage the run's bundle on the target, idempotently by run id."""
    try:
        response = await client.put(
            job_url(target, run_id),
            json={
                "bundle": bundle.to_payload(),
                "timeout_seconds": int(timeout_seconds),
            },
            headers=job_headers(target),
        )
    except JobAuthError as exc:
        return JobStartOutcome(error=str(exc))
    except httpx.HTTPError as exc:
        return JobStartOutcome(ambiguous=True, error=str(exc) or type(exc).__name__)

    if response.is_success:
        return JobStartOutcome(confirmed=True, status_code=response.status_code)
    if response.status_code in (408, 429) or response.status_code >= 500:
        return JobStartOutcome(
            ambiguous=True,
            error=f"Transient job start failure (HTTP {response.status_code})",
            status_code=response.status_code,
        )
    if response.status_code in (401, 403):
        return JobStartOutcome(
            error=f"Target refused the job start (HTTP {response.status_code})",
            status_code=response.status_code,
        )
    return JobStartOutcome(
        error=f"Job start failed (HTTP {response.status_code})",
        status_code=response.status_code,
    )


async def get_job(
    client: httpx.AsyncClient,
    target: AutomationTarget,
    run_id: object,
) -> JobObservation | None:
    """Read one job. None means a transient or malformed read, not a result."""
    try:
        response = await client.get(
            job_url(target, run_id),
            headers=job_headers(target),
            timeout=JOB_REQUEST_TIMEOUT_SECONDS,
        )
    except JobAuthError:
        return None
    except httpx.HTTPError:
        return None

    if response.status_code == 404:
        return JobObservation(state=JobState.RESULT_UNAVAILABLE, missing=True)
    if response.status_code in (401, 403):
        return JobObservation(
            state=JobState.PREPARATION_FAILED,
            detail=f"Target refused the job read (HTTP {response.status_code})",
        )
    if response.status_code == 410:
        return JobObservation(state=JobState.RESULT_UNAVAILABLE)
    if response.status_code in (408, 429) or response.status_code >= 500:
        return None
    if response.status_code != 200:
        return JobObservation(state=JobState.RESULT_UNAVAILABLE)
    try:
        body = response.json()
    except ValueError:
        return None
    return parse_job_observation(body)


async def delete_job(
    client: httpx.AsyncClient,
    target: AutomationTarget,
    run_id: object,
) -> bool:
    """Stop or clean one job. True when the target owns no live job after it.

    A 404 is success: the target already removed the job. The DELETE is the
    early-cancel tombstone too, so a start still in flight cannot run.
    """
    try:
        response = await client.delete(
            job_url(target, run_id),
            headers=job_headers(target),
            timeout=JOB_REQUEST_TIMEOUT_SECONDS,
        )
    except JobAuthError:
        return False
    except httpx.HTTPError:
        return False
    return response.status_code in (200, 204, 404)


def bounded_capture_tail(value: str | None, max_chars: int) -> tuple[str | None, bool]:
    if value is None:
        return None, False
    if max_chars <= 0:
        return None, bool(value)
    if len(value) <= max_chars:
        return value, False
    return value[-max_chars:], True


def output_artifact(
    observation: JobObservation,
    *,
    max_chars: int,
    stored_at: str,
) -> dict[str, Any]:
    """The durable, bounded form of one terminal job's output."""
    stdout, stdout_cut = bounded_capture_tail(observation.stdout, max_chars)
    stderr, stderr_cut = bounded_capture_tail(observation.stderr, max_chars)
    available = stdout is not None or stderr is not None
    return {
        "stdout": stdout,
        "stderr": stderr,
        "stdout_truncated": observation.stdout_truncated or stdout_cut,
        "stderr_truncated": observation.stderr_truncated or stderr_cut,
        "state": "available" if available else "unavailable",
        "job_state": observation.state.value,
        "exit_code": observation.exit_code,
        "stored_at": stored_at,
    }
