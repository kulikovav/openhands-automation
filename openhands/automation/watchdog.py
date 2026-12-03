"""Staleness watchdog for stuck RUNNING automation runs.

Periodically scans for runs stuck in RUNNING state past their pre-computed
``timeout_at`` deadline. Before marking as FAILED, attempts to verify the
actual run status by querying the execution environment. A verification
result that means "the bash command may still be executing" defers the
deadline (bounded by a hard cap) instead of terminalizing the run.

The ``timeout_at`` column is set to a provisioning-phase deadline when the
dispatcher transitions a run to RUNNING (see ``mark_run_status``), then
reset to bash-start + run budget + margin once the bash command starts
(see ``update_run_timeout_at``).

The watchdog is mode-agnostic — all mode-specific logic is encapsulated
in the ExecutionBackend (see automation/backends/).

The same loop prunes ``integration_events`` and local-mode run workspaces, and
deletes sandboxes whose deferred cleanup is due: it is the service's only
periodic janitor, and a second loop buys nothing for one bounded DELETE.
"""

import asyncio
import logging
import os
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Final
from uuid import UUID

import httpx
from sqlalchemy import delete, inspect, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from openhands.automation.backends import ExecutionBackend, get_backend
from openhands.automation.backends.governed import (
    GOVERNED_START_GRACE_SECONDS,
    ExecutionClaim,
    GovernedConversationBackend,
    TranscriptOutcome,
    finish_job_run,
    record_job_cleanup,
    release_conversation,
    transcript_status_detail,
)
from openhands.automation.backends.job import JobObservation, JobState, output_artifact
from openhands.automation.backends.local import local_runs_root
from openhands.automation.config import Settings, get_config
from openhands.automation.models import (
    Automation,
    AutomationRun,
    AutomationRunStatus,
    IntegrationEvent,
)
from openhands.automation.runtime_policy import RUN_TIMEOUT_METADATA_KEY
from openhands.automation.telemetry import capture_automation_event
from openhands.automation.utils import log_extra
from openhands.automation.utils.agent_server import (
    VerificationOutcome,
    VerificationResult,
)
from openhands.automation.utils.api_key import APIKeyError
from openhands.automation.utils.change_events import SYSTEM_ACTOR, set_audit_actor
from openhands.automation.utils.run import mark_run_terminal, record_first_run_outcome
from openhands.automation.utils.run_status_detail import (
    RunStatusDetailKind,
    RunStatusPhase,
    make_run_status_detail,
    run_status_detail_from_exception,
    run_status_detail_from_transient_error,
)
from openhands.automation.utils.sandbox import pause_sandbox
from openhands.automation.utils.time import ensure_utc, utcnow
from openhands.automation.utils.timeout import resolve_deployment_timeout_seconds
from openhands.automation.utils.transient import classify_httpx_transient_error
from openhands.automation.utils.unhealthy import (
    maybe_disable_unhealthy_automation_after_run,
)
from openhands.automation.utils.workspace import (
    DeleteOutcome,
    WorkspaceDeleteResult,
    delete_workspace as _delete_run_dir,
    is_link_or_junction as _is_link_or_junction,
)


logger = logging.getLogger("automation.watchdog")

# Most rows a single prune deletes. Caps how long one statement holds locks on
# a table the receive path writes to; the loop runs again a minute later, so a
# backlog drains rather than being dropped.
PRUNE_BATCH_SIZE = 5000
WORKSPACE_PURGE_BATCH_SIZE: Final[int] = 50
WORKSPACE_PURGE_CANDIDATE_WINDOW_FACTOR: Final[int] = 3
# Deferred sandbox deletions attempted per scan; each costs one API round trip.
SANDBOX_CLEANUP_BATCH_SIZE: Final[int] = 50

# Roots already reported as missing, so the warning does not repeat every scan.
_missing_root_warned: set[str] = set()


async def _get_automation_keep_alive(
    session: AsyncSession, run: AutomationRun
) -> bool | None:
    """Return parent automation keep_alive without extra SQL when preloaded."""
    if "automation" not in inspect(run).unloaded and run.automation is not None:
        return run.automation.keep_alive

    return await session.scalar(
        select(Automation.keep_alive).where(Automation.id == run.automation_id)
    )


async def _get_automation_retain_transcript(
    session: AsyncSession, run: AutomationRun
) -> bool:
    """Return parent automation retention without extra SQL when preloaded.

    An unreadable parent keeps the transcript: the deployment's retention
    reclaimer archives the stopped runtime after the retention window, while
    the conversation record remains, so deleting one is irreversible.
    """
    if "automation" not in inspect(run).unloaded and run.automation is not None:
        return run.automation.retain_transcript

    value = await session.scalar(
        select(Automation.retain_transcript).where(Automation.id == run.automation_id)
    )
    return True if value is None else value


async def _get_automation_timeout(
    session: AsyncSession, run: AutomationRun
) -> int | None:
    """Return parent automation timeout without extra SQL when preloaded."""
    if "automation" not in inspect(run).unloaded and run.automation is not None:
        return run.automation.timeout

    return await session.scalar(
        select(Automation.timeout).where(Automation.id == run.automation_id)
    )


async def _defer_still_running(
    session: AsyncSession,
    run: AutomationRun,
    settings: Settings,
    now: datetime,
) -> bool:
    """Push timeout_at forward while the bash command may still be running.

    The bash command's own timeout (enforced by the agent-server from bash
    start) governs how long the run may execute; a still-running verification
    result at the watchdog deadline means only that the two clocks are
    skewed, not that the run failed. Deferral is bounded by a hard cap so a
    broken bash service cannot defer forever.

    Returns True when the run should be left non-terminal this scan
    (deferred, or already terminal via a racing callback/cancel). Returns
    False when the hard cap is exhausted and the caller must proceed to the
    terminal path.
    """
    extra = log_extra(run_id=str(run.id), sandbox_id=run.sandbox_id)
    sandbox_cfg = get_config().sandbox
    effective_timeout = (run.run_metadata or {}).get(RUN_TIMEOUT_METADATA_KEY)
    if effective_timeout is None:
        # Older dispatchers and dispatchers with policy disabled kept the
        # deployment budget without stamping it. A policy learned later must
        # not retroactively change their watchdog grace period.
        effective_timeout = resolve_deployment_timeout_seconds(
            await _get_automation_timeout(session, run)
        )
    anchor = ensure_utc(run.started_at or run.created_at)
    hard_deadline = anchor + timedelta(
        seconds=sandbox_cfg.sandbox_ready_timeout
        + effective_timeout
        + sandbox_cfg.run_timeout_hard_grace
    )
    if now >= hard_deadline:
        return False

    new_timeout_at = min(
        now + timedelta(seconds=settings.watchdog_interval_seconds), hard_deadline
    )
    result: CursorResult = await session.execute(  # type: ignore[assignment]
        update(AutomationRun)
        .where(
            AutomationRun.id == run.id,
            AutomationRun.status == AutomationRunStatus.RUNNING,
        )
        .values(timeout_at=new_timeout_at, status_detail=None)
    )
    if result.rowcount > 0:
        logger.info(
            "Run still executing; deferring timeout_at to %s (hard cap %s)",
            new_timeout_at,
            hard_deadline,
            extra=extra,
        )
    # rowcount == 0 means a callback/cancel landed concurrently — also
    # non-terminal for the watchdog.
    return True


def _loaded_automation(run: AutomationRun) -> Automation | None:
    """Return the parent automation only when it is already loaded."""
    if "automation" in inspect(run).unloaded:
        return None
    return run.automation


def _should_cleanup_after_terminal(
    run: AutomationRun, keep_alive: bool | None, backend: ExecutionBackend
) -> bool:
    """Return whether watchdog should explicitly release this run's resources.

    A `continue_conversation` automation is forced keep_alive at creation, so
    the sandbox carrying a live conversation is already excluded here. A local
    run owns no sandbox but does own a run workspace on disk, so the backend
    decides rather than the presence of a sandbox id.
    """
    if keep_alive is True:
        return False
    return bool(run.sandbox_id) or backend.is_local_mode


def _defers_sandbox_cleanup(run: AutomationRun, settings: Settings) -> bool:
    """Whether the run's sandbox is paused now and deleted after the delay.

    Never one shared with other conversations: the backend stops the run's
    own work in it instead.
    """
    return bool(
        settings.sandbox_cleanup_delay_seconds > 0
        and run.sandbox_id
        and run.sandbox_shared is not True
    )


async def _defer_sandbox_cleanup(
    session: AsyncSession,
    run: AutomationRun,
    backend: ExecutionBackend,
    settings: Settings,
    now: datetime,
) -> None:
    """Stamp when the janitor should delete the sandbox, and pause it meanwhile.

    Runs in the same transaction as the terminal UPDATE (``mark_stale_runs``
    commits both), so the stamp cannot be lost once the run is terminal. The
    pause is best-effort: a sandbox that is gone or refuses to pause is still
    deleted by ``cleanup_due_sandboxes`` when the stamp is due.
    """
    sandbox_id = run.sandbox_id
    if not sandbox_id:
        return
    extra = log_extra(run_id=str(run.id), sandbox_id=sandbox_id)
    await session.execute(
        update(AutomationRun)
        .where(AutomationRun.id == run.id)
        .values(
            sandbox_cleanup_due_at=now
            + timedelta(seconds=settings.sandbox_cleanup_delay_seconds)
        )
    )
    try:
        await pause_sandbox(
            api_url=settings.openhands_api_base_url,
            api_key=await backend.get_api_key(),
            sandbox_id=sandbox_id,
            run_id=str(run.id),
        )
    except Exception as e:
        logger.warning("Pause after terminal verification failed: %s", e, extra=extra)


async def _verify_run(backend: ExecutionBackend, run_id: str) -> VerificationResult:
    """Verify a run, turning a transient error into a TRANSIENT_ERROR result.

    The cloud backend mints a fresh API key before it reads the sandbox, so
    one failed mint must not fail a run that may have finished.
    """
    try:
        return await backend.verify_run(run_id)
    except Exception as e:
        cause = e.__cause__ if isinstance(e, APIKeyError) else e
        if cause is None:
            raise
        source, operation = (
            ("openhands_api", "create_api_key")
            if isinstance(e, APIKeyError)
            else ("automation_service", "verify_run")
        )
        error_info = classify_httpx_transient_error(
            cause, source=source, operation=operation
        )
        if error_info is None:
            raise
        return VerificationResult(
            outcome=VerificationOutcome.TRANSIENT_ERROR,
            detail=error_info.detail,
            error_info=error_info,
        )


async def _verify_and_mark_run(
    session: AsyncSession,
    run: AutomationRun,
    settings: Settings,
) -> bool:
    """Verify run status via backend and mark accordingly.

    Mode-agnostic: all verification logic is encapsulated in the backend.

    Returns True if the run was marked with a terminal status.
    """
    run_id = str(run.id)
    sandbox_id = run.sandbox_id
    extra = log_extra(run_id=run_id, sandbox_id=sandbox_id)
    now = utcnow()

    # Get backend for this run (mode-specific logic encapsulated)
    backend = get_backend(run)

    # Verify run status via backend
    try:
        logger.info("Verifying run status via backend", extra=extra)
        verification = await _verify_run(backend, run_id)
    except Exception as e:
        logger.warning("Failed to verify run: %s", e, extra=extra)
        error_detail = f"Timed out: verification failed: {e}"
        stmt = (
            update(AutomationRun)
            .where(
                AutomationRun.id == run.id,
                AutomationRun.status == AutomationRunStatus.RUNNING,
            )
            .values(
                status=AutomationRunStatus.FAILED,
                completed_at=now,
                error_detail=error_detail,
                status_detail=run_status_detail_from_exception(
                    e,
                    phase=RunStatusPhase.VERIFICATION,
                    source="automation_service",
                    operation="verify_run",
                    previous=run.status_detail,
                ),
            )
        )
        result: CursorResult = await session.execute(stmt)  # type: ignore[assignment]
        if result.rowcount > 0:
            # The UPDATE above bypasses the ORM object; sync it so telemetry
            # derives run_status/failure_kind from the persisted values.
            run.status = AutomationRunStatus.FAILED
            run.error_detail = error_detail
            await capture_automation_event(
                "automation_run_failed",
                automation=_loaded_automation(run),
                run=run,
                session=session,
                properties={
                    "trigger_source": "watchdog",
                    "failure_kind": "verification_failed",
                },
            )
            await record_first_run_outcome(
                run, AutomationRunStatus.FAILED, "watchdog", session=session
            )
        return result.rowcount > 0

    if verification.outcome in (
        VerificationOutcome.COMPLETED,
        VerificationOutcome.FAILED,
    ):
        exit_code = verification.exit_code
        error_detail: str | None = None

        # Command completed successfully; the callback was missed.
        if verification.outcome == VerificationOutcome.COMPLETED:
            logger.info(
                "Verified run completed successfully (exit_code=%s), "
                "callback was missed",
                exit_code,
                extra=extra,
            )
            stmt = (
                update(AutomationRun)
                .where(
                    AutomationRun.id == run.id,
                    AutomationRun.status == AutomationRunStatus.RUNNING,
                )
                .values(
                    status=AutomationRunStatus.COMPLETED,
                    completed_at=now,
                    status_detail=None,
                )
            )

        # exit_code == -1 or None: Command was killed/timed out by bash service
        elif exit_code is None or exit_code == -1:
            error_msg = "command timed out or was killed"
            if verification.stderr:
                error_msg += f"\nstderr: {verification.stderr[-1000:]}"

            logger.warning(
                "Run timed out (exit_code=%s)",
                exit_code,
                extra=extra,
            )
            error_detail = f"Timed out: {error_msg}"
            stmt = (
                update(AutomationRun)
                .where(
                    AutomationRun.id == run.id,
                    AutomationRun.status == AutomationRunStatus.RUNNING,
                )
                .values(
                    status=AutomationRunStatus.FAILED,
                    completed_at=now,
                    error_detail=error_detail,
                    status_detail=make_run_status_detail(
                        phase=RunStatusPhase.EXECUTION,
                        kind=RunStatusDetailKind.TIMEOUT,
                        detail=error_msg,
                        transient=False,
                        source="agent_server",
                        operation="verify_run",
                        code=str(exit_code) if exit_code is not None else None,
                        previous=run.status_detail,
                        extra={"formatted_detail": error_detail},
                    ),
                )
            )

        # Any other exit code: Command failed with an actual error
        else:
            error_parts = [f"exit_code={exit_code}"]
            if verification.stderr:
                error_parts.append(f"stderr: {verification.stderr[-1000:]}")
            if verification.stdout:
                error_parts.append(f"stdout: {verification.stdout[-500:]}")
            error_detail = "\n".join(error_parts)

            logger.warning(
                "Verified run failed (exit_code=%s)",
                exit_code,
                extra=extra,
            )
            stmt = (
                update(AutomationRun)
                .where(
                    AutomationRun.id == run.id,
                    AutomationRun.status == AutomationRunStatus.RUNNING,
                )
                .values(
                    status=AutomationRunStatus.FAILED,
                    completed_at=now,
                    error_detail=error_detail,
                    status_detail=make_run_status_detail(
                        phase=RunStatusPhase.EXECUTION,
                        kind=RunStatusDetailKind.EXECUTION_ERROR,
                        detail=error_detail,
                        transient=False,
                        source="agent_server",
                        operation="verify_run",
                        code=str(exit_code),
                        previous=run.status_detail,
                    ),
                )
            )

        result = await session.execute(stmt)  # type: ignore[assignment]
        if result.rowcount > 0:
            run.status = (
                AutomationRunStatus.COMPLETED
                if exit_code == 0
                else AutomationRunStatus.FAILED
            )
            if exit_code != 0:
                run.error_detail = error_detail
            await capture_automation_event(
                "automation_run_completed"
                if exit_code == 0
                else "automation_run_failed",
                automation=_loaded_automation(run),
                run=run,
                session=session,
                properties={
                    "trigger_source": "watchdog",
                    "verification_exit_code": exit_code,
                },
            )
            await record_first_run_outcome(
                run,
                AutomationRunStatus.COMPLETED
                if exit_code == 0
                else AutomationRunStatus.FAILED,
                "watchdog",
                session=session,
            )
        if result.rowcount > 0:
            keep_alive = await _get_automation_keep_alive(session, run)
            if _should_cleanup_after_terminal(run, keep_alive, backend):
                if _defers_sandbox_cleanup(run, settings):
                    await _defer_sandbox_cleanup(session, run, backend, settings, now)
                else:
                    try:
                        await backend.cleanup_after_verification(run_id)
                    except Exception as e:
                        logger.warning(
                            "Cleanup after terminal verification failed: %s",
                            e,
                            extra=extra,
                        )
        return result.rowcount > 0

    # Verification failed - execution environment not available or command still running
    if verification.outcome == VerificationOutcome.TRANSIENT_ERROR:
        logger.warning(
            "Verification temporarily unavailable; leaving run RUNNING: %s",
            verification.detail,
            extra=extra,
        )
        if verification.error_info is not None:
            status_detail = run_status_detail_from_transient_error(
                verification.error_info,
                phase=RunStatusPhase.VERIFICATION,
                previous=run.status_detail,
            )
        else:
            status_detail = make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=RunStatusDetailKind.UNKNOWN,
                detail=verification.detail or "Verification temporarily unavailable",
                transient=True,
                source="automation_service",
                operation="verify_run",
                previous=run.status_detail,
            )
        await session.execute(
            update(AutomationRun)
            .where(
                AutomationRun.id == run.id,
                AutomationRun.status == AutomationRunStatus.RUNNING,
            )
            .values(status_detail=status_detail)
        )
        return False

    # A still-running bash command is not a failure: its own timeout
    # (enforced by the agent-server) has not fired yet, so defer instead of
    # destroying a live run. Must happen before any cleanup below.
    if verification.outcome == VerificationOutcome.STILL_RUNNING:
        if await _defer_still_running(session, run, settings, now):
            return False
        logger.warning(
            "Still-running grace exhausted, proceeding to terminal timeout",
            extra=extra,
        )

    # This likely means the sandbox crashed, was cleaned up, or verification
    # failed in a way that is not known to be transient.
    logger.warning(
        "Could not verify run status: %s, marking as timed out",
        verification.detail,
        extra=extra,
    )

    # Clean up resources via backend only when the automation owns explicit
    # cleanup. Otherwise, leave cleanup to the runtime TTL reaper.
    keep_alive = await _get_automation_keep_alive(session, run)
    # The still-running command may be using it; the retention purge reclaims it later.
    skip_local_cleanup = (
        backend.is_local_mode
        and verification.outcome == VerificationOutcome.STILL_RUNNING
    )
    if not skip_local_cleanup and _should_cleanup_after_terminal(
        run, keep_alive, backend
    ):
        if _defers_sandbox_cleanup(run, settings):
            await _defer_sandbox_cleanup(session, run, backend, settings, now)
        else:
            try:
                await backend.cleanup_after_verification(run_id)
            except Exception as e:
                logger.warning("Cleanup after verification failed: %s", e, extra=extra)

    error_msg = verification.detail or "no completion callback received"

    logger.warning(
        "Marking run as timed out: run_id=%s, sandbox_id=%s, timeout_at=%s, reason=%s",
        run_id,
        sandbox_id,
        run.timeout_at,
        error_msg,
        extra=extra,
    )

    stmt = (
        update(AutomationRun)
        .where(
            AutomationRun.id == run.id,
            AutomationRun.status == AutomationRunStatus.RUNNING,
        )
        .values(
            status=AutomationRunStatus.FAILED,
            completed_at=now,
            error_detail=f"Timed out: {error_msg}",
            status_detail=make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=(
                    RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE
                    if verification.outcome
                    == VerificationOutcome.ENVIRONMENT_UNAVAILABLE
                    else RunStatusDetailKind.TIMEOUT
                ),
                detail=error_msg,
                transient=False,
                source="automation_service",
                operation="verify_run",
                previous=run.status_detail,
                extra={
                    "verification_outcome": (
                        verification.outcome.value
                        if verification.outcome
                        else "unknown"
                    )
                },
            ),
        )
    )
    result = await session.execute(stmt)  # type: ignore[assignment]
    if result.rowcount > 0:
        run.status = AutomationRunStatus.FAILED
        run.error_detail = f"Timed out: {error_msg}"
        await capture_automation_event(
            "automation_run_failed",
            automation=_loaded_automation(run),
            run=run,
            session=session,
            properties={
                "trigger_source": "watchdog",
                "failure_kind": "timeout",
            },
        )
        await record_first_run_outcome(
            run, AutomationRunStatus.FAILED, "watchdog", session=session
        )
    return result.rowcount > 0


async def reconcile_governed_runs(
    session_factory: async_sessionmaker[AsyncSession],
    client: httpx.AsyncClient | None = None,
    limit: int = 50,
) -> int:
    """Reconcile RUNNING governed runs by their conversation state.

    ponytail: the conversation record is polled once per watchdog interval
    (default 60s), so a governed run completes up to one interval after its
    conversation does. The polling is control-plane-side on purpose: the
    governed sandbox must not need egress to this service. Upgrade path: a
    run-bound callback credential posting to /v1/runs/{id}/complete.
    """
    owns_client = client is None
    if client is None:
        client = httpx.AsyncClient(timeout=get_config().http.http_timeout)
    marked = 0
    try:
        async with session_factory() as session:
            runs = list(
                (
                    await session.execute(
                        select(AutomationRun)
                        .where(
                            AutomationRun.status == AutomationRunStatus.RUNNING,
                            AutomationRun.execution_claim.isnot(None),
                        )
                        .order_by(AutomationRun.created_at.asc())
                        .limit(limit)
                        .options(selectinload(AutomationRun.automation))
                    )
                )
                .scalars()
                .all()
            )
        for run in runs:
            try:
                if await _reconcile_governed_run(session_factory, run, client):
                    marked += 1
            except Exception:
                # One run's malformed response must not abort the pass for
                # the runs behind it: the batch is oldest-first, so the
                # aborting run would lead every pass until its timeout. It
                # stays RUNNING and is retried on the next pass.
                logger.exception(
                    "Governed reconcile failed for run %s; continuing the pass",
                    run.id,
                )
    finally:
        if owns_client:
            await client.aclose()
    return marked


async def _reconcile_governed_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    client: httpx.AsyncClient,
) -> bool:
    """Reconcile one claimed governed run. Returns True when it went terminal."""
    extra = log_extra(run_id=str(run.id))
    claim = ExecutionClaim.from_dict(run.execution_claim)
    if claim is None:
        return False
    backend = get_backend(run)
    if not isinstance(backend, GovernedConversationBackend) or backend.target is None:
        if claim.is_job:
            return await _fail_job_run(
                session_factory,
                run,
                detail=f"Execution target {run.target_id!r} is no longer configured",
                code="target_unavailable",
                kind=RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
                extra=extra,
                cleanup_pending=claim.job_id is not None,
            )
        await mark_run_terminal(
            session_factory,
            run,
            AutomationRunStatus.FAILED,
            f"Execution target {run.target_id!r} is no longer configured",
            status_detail=make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
                detail=f"Execution target {run.target_id!r} is not configured",
                transient=False,
                source="automation_service",
                operation="reconcile_governed_run",
                code="target_unavailable",
            ),
        )
        run.status = AutomationRunStatus.FAILED
        await capture_automation_event(
            "automation_run_failed",
            automation=_loaded_automation(run),
            run=run,
            session_factory=session_factory,
            properties={
                "trigger_source": "watchdog",
                "failure_kind": "target_unavailable",
            },
        )
        return True

    if claim.is_job:
        return await _reconcile_job_run(
            session_factory, run, client, backend, claim, extra
        )

    async with session_factory() as session:
        retain_transcript = await _get_automation_retain_transcript(session, run)

    conversation_id = claim.conversation_id
    if conversation_id is None:
        await mark_run_terminal(
            session_factory,
            run,
            AutomationRunStatus.FAILED,
            "The execution claim carries no conversation id",
            status_detail=make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=RunStatusDetailKind.UNKNOWN,
                detail="The execution claim carries no conversation id",
                transient=False,
                source="automation_service",
                operation="reconcile_governed_run",
                code="conversation_error",
            ),
        )
        return True

    # Timeout path: interrupt the conversation, then release it — the
    # governed mapping of stopping the run's bash command.
    now = utcnow()
    if run.timeout_at is not None and ensure_utc(run.timeout_at) <= now:
        try:
            await backend.interrupt(client, conversation_id)
        except Exception as e:
            logger.warning("Interrupt at timeout failed: %s", e, extra=extra)
        await release_conversation(
            client, backend, claim, retain_transcript=retain_transcript
        )
        error_msg = "no terminal conversation state received"
        await mark_run_terminal(
            session_factory,
            run,
            AutomationRunStatus.FAILED,
            f"Timed out: {error_msg}",
            status_detail=make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=RunStatusDetailKind.TIMEOUT,
                detail=error_msg,
                transient=False,
                source="automation_service",
                operation="reconcile_governed_run",
                previous=run.status_detail,
            ),
        )
        run.status = AutomationRunStatus.FAILED
        run.error_detail = f"Timed out: {error_msg}"
        await capture_automation_event(
            "automation_run_failed",
            automation=_loaded_automation(run),
            run=run,
            session_factory=session_factory,
            properties={"trigger_source": "watchdog", "failure_kind": "timeout"},
        )
        return True

    # A bundle run's work is its entrypoint, not an agent turn: its
    # conversation is the entrypoint's runtime and never starts one, so its
    # execution status stays non-terminal. The entrypoint's own terminal
    # outcome is the run's terminal state.
    if claim.entrypoint_command_id is not None:
        outcome = await backend.fetch_entrypoint_outcome(
            client, conversation_id, claim.entrypoint_command_id
        )
        if outcome is not None:
            if outcome.exit_code != 0:
                await _fail_governed_run(
                    session_factory,
                    run,
                    client,
                    backend,
                    claim,
                    retain_transcript=retain_transcript,
                    detail=(
                        f"Automation entrypoint exited with code "
                        f"{outcome.exit_code}"
                        + _entrypoint_tail(outcome.stderr, outcome.stdout)
                    ),
                    code="entrypoint_exit",
                    kind=RunStatusDetailKind.EXECUTION_ERROR,
                    extra=extra,
                )
                return True
            await _complete_governed_run(
                session_factory,
                run,
                client,
                backend,
                claim,
                retain_transcript=retain_transcript,
                extra=extra,
            )
            return True

    state = await backend.fetch_conversation_state(client, conversation_id)
    if state.kind == "running":
        return False

    if state.kind == "completed":
        # The conversation finished without a readable entrypoint outcome (or
        # carries none, because it is an agent run). The timeout and
        # unreachable-target branches above end the run before this gate by
        # design: a run out of time or without its target fails regardless of
        # its entrypoint.
        if claim.entrypoint_command_id is not None:
            # The entrypoint is not finished, or its outcome is not readable
            # yet: the conversation is finished but the run is not.
            logger.info(
                "Governed conversation finished; entrypoint %s still has no "
                "terminal outcome",
                claim.entrypoint_command_id,
                extra=extra,
            )
            return False
        if claim.entrypoint_expected:
            # The start carried a bundle and the target advertises the env
            # contract, so its ack should have reported a command id. The id
            # never reached the claim — a crash between the start and the
            # recording, or an ack that answered none. The entrypoint may
            # well have failed; a run that cannot be verified cannot go
            # green. Targets that predate the report carry no flag and keep
            # finishing on their conversation state alone.
            await _fail_governed_run(
                session_factory,
                run,
                client,
                backend,
                claim,
                retain_transcript=retain_transcript,
                detail=(
                    "The entrypoint command id was never recorded; the "
                    "entrypoint outcome cannot be verified"
                ),
                code="entrypoint_unverified",
                kind=RunStatusDetailKind.EXECUTION_ERROR,
                extra=extra,
            )
            return True
        await _complete_governed_run(
            session_factory,
            run,
            client,
            backend,
            claim,
            retain_transcript=retain_transcript,
            extra=extra,
        )
        return True

    kind_by_code = {
        "runtime_missing": RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
        "policy_denied": RunStatusDetailKind.AUTH,
        "target_unavailable": RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
    }
    await _fail_governed_run(
        session_factory,
        run,
        client,
        backend,
        claim,
        retain_transcript=retain_transcript,
        detail=state.detail or "Governed conversation failed",
        code=state.code or "conversation_error",
        kind=kind_by_code.get(state.code or "", RunStatusDetailKind.EXECUTION_ERROR),
        extra=extra,
    )
    return True


def _job_start_pending_within_grace(claim: ExecutionClaim) -> bool:
    """Whether a 404 may still mean the job start is provisioning."""
    try:
        claimed_at = ensure_utc(datetime.fromisoformat(claim.claimed_at))
    except ValueError:
        return False
    return (utcnow() - claimed_at).total_seconds() < GOVERNED_START_GRACE_SECONDS


async def _reconcile_job_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    client: httpx.AsyncClient,
    backend: GovernedConversationBackend,
    claim: ExecutionClaim,
    extra: dict[str, Any],
) -> bool:
    """Reconcile one job claim by the target's run-scoped job record.

    The target is the source of truth. A transient read leaves the run RUNNING
    and retries on the next pass; the stored deadline bounds the wait. A
    terminal observation stores the bounded output with the terminal status.
    Cleanup happens once, here, and a failure leaves the janitor's due stamp.
    """
    if claim.job_id is None:
        await _fail_job_run(
            session_factory,
            run,
            detail="The job claim carries no job id",
            code="job_result_unavailable",
            kind=RunStatusDetailKind.UNKNOWN,
            extra=extra,
        )
        return True

    now = utcnow()
    deadline_passed = run.timeout_at is not None and ensure_utc(run.timeout_at) <= now
    observation = await backend.fetch_job_state(client, claim.job_id)
    if observation is None:
        if deadline_passed:
            await _timeout_job_run(session_factory, run, client, backend, claim, extra)
            return True
        return False

    if observation.missing and _job_start_pending_within_grace(claim):
        if deadline_passed:
            await _timeout_job_run(session_factory, run, client, backend, claim, extra)
            return True
        return False
    if observation.missing:
        observation = JobObservation(state=JobState.RESULT_UNAVAILABLE)

    if not observation.state.terminal:
        if deadline_passed:
            await _timeout_job_run(session_factory, run, client, backend, claim, extra)
            return True
        return False

    artifact = output_artifact(
        observation,
        max_chars=get_config().sandbox.job_output_max_chars,
        stored_at=utcnow().isoformat(),
    )
    if observation.state is JobState.EXITED and observation.exit_code == 0:
        if not await finish_job_run(
            session_factory,
            run,
            AutomationRunStatus.COMPLETED,
            output=artifact,
            cleanup_pending=observation.cleanup_pending,
        ):
            return False
        await record_first_run_outcome(
            run, run.status, "watchdog", session_factory=session_factory
        )
        await capture_automation_event(
            "automation_run_completed",
            automation=_loaded_automation(run),
            run=run,
            session_factory=session_factory,
            properties={"trigger_source": "watchdog"},
        )
        logger.info("Governed job completed (exit 0)", extra=extra)
    elif observation.state is JobState.CANCELLED:
        if not await finish_job_run(
            session_factory,
            run,
            AutomationRunStatus.CANCELLED,
            output=artifact,
            cleanup_pending=observation.cleanup_pending,
            error_detail="Cancelled on its target",
            status_detail=make_run_status_detail(
                phase=RunStatusPhase.VERIFICATION,
                kind=RunStatusDetailKind.UNKNOWN,
                detail="Cancelled on its target",
                transient=False,
                source="agent_server",
                operation="reconcile_job_run",
                code="job_cancelled",
                previous=run.status_detail,
            ),
        ):
            return False
        await capture_automation_event(
            "automation_run_cancelled",
            automation=_loaded_automation(run),
            run=run,
            session_factory=session_factory,
            properties={"trigger_source": "watchdog"},
        )
        logger.info("Governed job was cancelled on its target", extra=extra)
    else:
        detail, code, kind = _job_failure(observation)
        if not await _fail_job_run(
            session_factory,
            run,
            detail=detail,
            code=code,
            kind=kind,
            extra=extra,
            output=artifact,
            cleanup_pending=observation.cleanup_pending,
        ):
            return False

    if observation.cleanup_pending:
        cleaned = await backend.cancel_job(client, claim.job_id)
        await record_job_cleanup(
            session_factory,
            run,
            pending=not cleaned,
            error=None if cleaned else "The target did not confirm job cleanup",
        )
    else:
        await record_job_cleanup(
            session_factory,
            run,
            pending=False,
        )
    return True


async def _timeout_job_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    client: httpx.AsyncClient,
    backend: GovernedConversationBackend,
    claim: ExecutionClaim,
    extra: dict[str, Any],
) -> None:
    """Stop a job past its deadline and record the timeout distinctly."""
    detail = "The job did not report a terminal result before its deadline"
    if not await finish_job_run(
        session_factory,
        run,
        AutomationRunStatus.FAILED,
        error_detail=f"Timed out: {detail}",
        cleanup_pending=claim.job_id is not None,
        status_detail=make_run_status_detail(
            phase=RunStatusPhase.VERIFICATION,
            kind=RunStatusDetailKind.TIMEOUT,
            detail=detail,
            transient=False,
            source="automation_service",
            operation="reconcile_job_run",
            code="job_timed_out",
            previous=run.status_detail,
        ),
    ):
        return
    cleaned = await backend.cancel_job(client, claim.job_id) if claim.job_id else True
    await record_first_run_outcome(
        run, run.status, "watchdog", session_factory=session_factory
    )
    await record_job_cleanup(
        session_factory,
        run,
        pending=not cleaned,
        error=None if cleaned else "The target did not confirm job cleanup",
    )
    await capture_automation_event(
        "automation_run_failed",
        automation=_loaded_automation(run),
        run=run,
        session_factory=session_factory,
        properties={"trigger_source": "watchdog", "failure_kind": "job_timed_out"},
    )
    logger.warning(
        "Governed job timed out; cleanup pending=%s", not cleaned, extra=extra
    )


def _job_failure(
    observation: JobObservation,
) -> tuple[str, str, RunStatusDetailKind]:
    """A job's failure detail, code and kind, with no log content."""
    if observation.state is JobState.EXITED:
        return (
            f"Automation entrypoint exited with code {observation.exit_code}",
            "job_exited",
            RunStatusDetailKind.EXECUTION_ERROR,
        )
    if observation.state is JobState.TIMED_OUT:
        return (
            "The job timed out on its target",
            "job_timed_out",
            RunStatusDetailKind.TIMEOUT,
        )
    if observation.state is JobState.PREPARATION_FAILED:
        return (
            observation.detail or "The target could not prepare the job",
            "job_preparation_failed",
            RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
        )
    return (
        observation.detail or "The target no longer holds the job result",
        "job_result_unavailable",
        RunStatusDetailKind.ENVIRONMENT_UNAVAILABLE,
    )


async def _fail_job_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    *,
    detail: str,
    code: str,
    kind: RunStatusDetailKind,
    extra: dict[str, Any],
    output: dict[str, Any] | None = None,
    cleanup_pending: bool = False,
) -> bool:
    """Mark a job run FAILED and report it. Cleanup is the caller's step."""
    if not await finish_job_run(
        session_factory,
        run,
        AutomationRunStatus.FAILED,
        output=output,
        cleanup_pending=cleanup_pending,
        error_detail=detail,
        status_detail=make_run_status_detail(
            phase=RunStatusPhase.VERIFICATION,
            kind=kind,
            detail=detail,
            transient=False,
            source="agent_server",
            operation="reconcile_job_run",
            code=code,
            previous=run.status_detail,
        ),
    ):
        return False
    await record_first_run_outcome(
        run, run.status, "watchdog", session_factory=session_factory
    )
    await capture_automation_event(
        "automation_run_failed",
        automation=_loaded_automation(run),
        run=run,
        session_factory=session_factory,
        properties={"trigger_source": "watchdog", "failure_kind": code},
    )
    logger.warning("Governed job failed (%s): %s", code, detail, extra=extra)
    return True


# The entrypoint's terminal output can be long; the failure detail carries
# only a bounded tail of it, which is persisted into the run's error and
# status detail.
_ENTRYPOINT_TAIL_CHARS: Final[int] = 500


def _entrypoint_tail(*streams: str) -> str:
    """The first bounded, non-empty tail among ``streams``, for the record."""
    for text in streams:
        tail = text.strip()[-_ENTRYPOINT_TAIL_CHARS:]
        if tail:
            return f": {tail}"
    return ""


async def _complete_governed_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    client: httpx.AsyncClient,
    backend: GovernedConversationBackend,
    claim: ExecutionClaim,
    *,
    retain_transcript: bool,
    extra: dict[str, Any],
) -> None:
    """Mark a governed run COMPLETED and release its conversation."""
    # Release first so the COMPLETED run records what the release kept.
    outcome = await release_conversation(
        client, backend, claim, retain_transcript=retain_transcript
    )
    await mark_run_terminal(
        session_factory,
        run,
        AutomationRunStatus.COMPLETED,
        status_detail=transcript_status_detail(outcome),
    )
    if outcome is TranscriptOutcome.RELEASE_FAILED:
        # Nothing else stops a governed sandbox: the janitor retries the
        # release on its next scan, because a failed one leaves it running.
        async with session_factory() as session:
            await session.execute(
                update(AutomationRun)
                .where(AutomationRun.id == run.id)
                .values(sandbox_cleanup_due_at=utcnow())
            )
            await session.commit()
    run.status = AutomationRunStatus.COMPLETED
    await capture_automation_event(
        "automation_run_completed",
        automation=_loaded_automation(run),
        run=run,
        session_factory=session_factory,
        properties={"trigger_source": "watchdog"},
    )
    logger.info(
        "Governed run completed (%s)",
        "entrypoint exited 0"
        if claim.entrypoint_command_id is not None
        else "conversation finished",
        extra=extra,
    )


async def _fail_governed_run(
    session_factory: async_sessionmaker[AsyncSession],
    run: AutomationRun,
    client: httpx.AsyncClient,
    backend: GovernedConversationBackend,
    claim: ExecutionClaim,
    *,
    retain_transcript: bool,
    detail: str,
    code: str | None,
    kind: RunStatusDetailKind,
    extra: dict[str, Any],
) -> None:
    """Mark a governed run FAILED, release its conversation, and report it."""
    await mark_run_terminal(
        session_factory,
        run,
        AutomationRunStatus.FAILED,
        detail,
        status_detail=make_run_status_detail(
            phase=RunStatusPhase.VERIFICATION,
            kind=kind,
            detail=detail,
            transient=False,
            source="agent_server",
            operation="reconcile_governed_run",
            code=code,
            previous=run.status_detail,
        ),
    )
    run.status = AutomationRunStatus.FAILED
    run.error_detail = detail
    await release_conversation(
        client, backend, claim, retain_transcript=retain_transcript
    )
    await capture_automation_event(
        "automation_run_failed",
        automation=_loaded_automation(run),
        run=run,
        session_factory=session_factory,
        properties={
            "trigger_source": "watchdog",
            "failure_kind": str(code or "conversation_error"),
        },
    )
    logger.warning("Governed run failed (%s): %s", code, detail, extra=extra)


async def mark_stale_runs(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> int:
    """Find and process stale RUNNING runs.

    A run is stale if ``timeout_at < now()``. Before marking as FAILED,
    attempts to verify the actual status by querying the sandbox. Uses
    optimistic locking so concurrent callbacks win.

    Each run is processed in its own session so that row locks are released
    immediately after commit rather than held for the duration of the batch.
    This prevents lock contention with concurrent callback UPDATEs.

    Returns the number of runs marked with terminal status.
    """
    now = utcnow()
    marked = 0

    async with session_factory() as session:
        set_audit_actor(session, SYSTEM_ACTOR)
        # Fetch stale run IDs only — close this session before doing any
        # per-run work so we don't hold locks across slow verify calls.
        result = await session.execute(
            select(AutomationRun.id).where(
                AutomationRun.status == AutomationRunStatus.RUNNING,
                AutomationRun.timeout_at.isnot(None),
                # Governed runs are reconciled by conversation state in
                # reconcile_governed_runs, not by bash verification here.
                AutomationRun.execution_claim.is_(None),
                AutomationRun.timeout_at < now,
            )
        )
        stale_run_ids = list(result.scalars().all())

    for run_id in stale_run_ids:
        async with session_factory() as session:
            set_audit_actor(session, SYSTEM_ACTOR)
            # Re-fetch with automation relationship inside a fresh session.
            result = await session.execute(
                select(AutomationRun)
                .options(selectinload(AutomationRun.automation))
                .where(AutomationRun.id == run_id)
            )
            run = result.scalars().first()
            if run is None:
                continue

            extra = log_extra(run_id=str(run_id), sandbox_id=run.sandbox_id)

            logger.info(
                "Processing stale run (timeout_at=%s, now=%s)",
                run.timeout_at,
                now,
                extra=extra,
            )

            try:
                # Commit unconditionally: a non-terminal outcome may still
                # have deferred timeout_at, and that UPDATE must persist.
                terminal = await _verify_and_mark_run(session, run, settings)
                await session.commit()
                if terminal:
                    marked += 1
                    # Watchdog-authored timeouts never reached the auto-disable
                    # before, so automations that only ever time out ran
                    # forever.
                    await maybe_disable_unhealthy_automation_after_run(
                        session_factory, run.automation_id
                    )
                else:
                    logger.info(
                        "Run not terminal (completed concurrently or deferred)",
                        extra=extra,
                    )
            except Exception:
                logger.exception("Error processing stale run", extra=extra)

    return marked


@dataclass(frozen=True, slots=True)
class PurgeResult:
    """Result of a workspace purge run."""

    candidates_found: int
    deleted: int
    missing: int
    refused: int
    errors: int
    bytes_freed: int


def _empty_result(candidates_found: int = 0) -> PurgeResult:
    return PurgeResult(candidates_found, 0, 0, 0, 0, 0)


def _workspace_root(workspace_base: str | os.PathLike[str] | None) -> Path:
    """Return the configured root that owns all automation run directories."""
    return local_runs_root(workspace_base)


def _scan_candidates(runs_root: Path) -> dict[UUID, float]:
    """Find direct, canonical UUID workspace directories under runs_root."""
    if _is_link_or_junction(runs_root):
        logger.warning("Refusing linked workspace root during scan: %s", runs_root)
        return {}

    try:
        if not runs_root.is_dir():
            if str(runs_root) not in _missing_root_warned:
                _missing_root_warned.add(str(runs_root))
                # Silence here reads as "nothing to purge". When the agent
                # server runs in its own container, workspace_base names a
                # path this process cannot see and the purge never acts.
                logger.warning(
                    "Workspace retention is enabled but the configured root "
                    "%s does not exist on this host; no workspace will be "
                    "purged.",
                    runs_root,
                )
            return {}
        _missing_root_warned.discard(str(runs_root))
        candidates: list[tuple[UUID, float]] = []
        with os.scandir(runs_root) as entries:
            for entry in entries:
                with suppress(OSError, ValueError):
                    # The name test costs no syscall, so it goes first: a root
                    # holding a backlog is walked in full on every sweep.
                    run_id = UUID(entry.name)
                    if str(run_id) != entry.name:
                        continue
                    if entry.is_symlink() or Path(entry.path).is_junction():
                        continue
                    if not entry.is_dir(follow_symlinks=False):
                        continue
                    # No resolve() here. A non-link direct child of the root
                    # always resolves back under it, and _delete_workspace
                    # re-checks containment anyway, which is what closes the
                    # scan-to-delete window.
                    mtime = entry.stat(follow_symlinks=False).st_mtime
                    candidates.append((run_id, mtime))
    except FileNotFoundError:
        return {}
    except OSError as exc:
        logger.warning("Failed to scan workspace root %s: %s", runs_root, exc)
        return {}

    candidates.sort(key=lambda item: (item[1], str(item[0])))
    return dict(candidates)


def _is_expired(timestamp: datetime | float, cutoff: datetime) -> bool:
    """Return whether a trusted timestamp is older than cutoff."""
    try:
        if isinstance(timestamp, datetime):
            return ensure_utc(timestamp) < cutoff
        return datetime.fromtimestamp(timestamp, tz=UTC) < cutoff
    except (OverflowError, OSError, ValueError):
        return False


def _is_terminal(status: AutomationRunStatus) -> bool:
    return status in {
        AutomationRunStatus.COMPLETED,
        AutomationRunStatus.FAILED,
        AutomationRunStatus.CANCELLED,
        AutomationRunStatus.SKIPPED,
    }


def _delete_workspace(
    workspace_base: str | os.PathLike[str] | None,
    run_id: UUID,
) -> WorkspaceDeleteResult:
    """Delete one verified run directory under the configured runs root."""
    return _delete_run_dir(_workspace_root(workspace_base), run_id)


async def purge_terminal_workspaces(
    session_factory: async_sessionmaker[AsyncSession],
    workspace_base: str | os.PathLike[str] | None,
    retention_seconds: int,
    batch_size: int = WORKSPACE_PURGE_BATCH_SIZE,
    shutdown_event: asyncio.Event | None = None,
    deferred_last_cycle: set[UUID] | None = None,
) -> PurgeResult:
    """Purge expired terminal and inactive orphan workspace directories.

    The module batch constant bounds both the successful deletions and the
    classification candidate set. Failed/refused attempts and candidates that
    are not actionable are remembered for the current sweep and moved behind
    fresh candidates until every stable candidate has been considered.
    """
    if retention_seconds < 0:
        raise ValueError("retention_seconds must be non-negative")
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if retention_seconds == 0 or (
        shutdown_event is not None and shutdown_event.is_set()
    ):
        return _empty_result()

    cutoff = utcnow() - timedelta(seconds=retention_seconds)
    candidates = await asyncio.to_thread(
        _scan_candidates, _workspace_root(workspace_base)
    )
    if shutdown_event is not None and shutdown_event.is_set():
        return _empty_result(len(candidates))

    candidate_window_size = batch_size * WORKSPACE_PURGE_CANDIDATE_WINDOW_FACTOR
    deferred_in_sweep = (
        deferred_last_cycle if deferred_last_cycle is not None else set()
    )
    ordered_candidates = sorted(
        candidates.items(),
        key=lambda item: (
            item[0] in deferred_in_sweep,
            item[1],
            str(item[0]),
        ),
    )[:candidate_window_size]

    by_id: dict[UUID, tuple[AutomationRunStatus, datetime | None]] = {}
    candidate_ids = [run_id for run_id, _root_mtime in ordered_candidates]
    if candidate_ids:
        # The single query is safe because the candidate list is bounded by
        # the classification window (150 entries with the default settings).
        async with session_factory() as session:
            set_audit_actor(session, SYSTEM_ACTOR)
            stmt = select(
                AutomationRun.id,
                AutomationRun.status,
                AutomationRun.completed_at,
            ).where(AutomationRun.id.in_(candidate_ids))
            rows = (await session.execute(stmt)).all()
            by_id.update(
                (run_id, (status, completed_at))
                for run_id, status, completed_at in rows
            )

    deleted = missing = refused = errors = bytes_freed = 0
    deferred_this_cycle: set[UUID] = set()
    failed_this_cycle: set[UUID] = set()
    for run_id, root_mtime in ordered_candidates:
        if deleted >= batch_size:
            break
        if shutdown_event is not None and shutdown_event.is_set():
            break

        row = by_id.get(run_id)
        if row is not None:
            status, completed_at = row
            if not _is_terminal(status):
                deferred_this_cycle.add(run_id)
                continue
        else:
            completed_at = None

        # Service-owned live runs retain an AutomationRun row. Orphans and
        # terminal rows without completed_at use the scandir-captured root mtime
        # as their inactivity guard.
        age = completed_at if completed_at is not None else root_mtime
        if not _is_expired(age, cutoff):
            deferred_this_cycle.add(run_id)
            continue
        if shutdown_event is not None and shutdown_event.is_set():
            break

        delete_result = await asyncio.to_thread(
            _delete_workspace, workspace_base, run_id
        )
        match delete_result.outcome:
            case DeleteOutcome.MISSING:
                missing += 1
            case DeleteOutcome.REFUSED:
                refused += 1
                deferred_this_cycle.add(run_id)
                failed_this_cycle.add(run_id)
            case DeleteOutcome.ERROR:
                errors += 1
                deferred_this_cycle.add(run_id)
                failed_this_cycle.add(run_id)
            case DeleteOutcome.DELETED:
                deleted += 1
                bytes_freed += delete_result.bytes_freed
                logger.info(
                    "Purged workspace for run %s (%d bytes freed)",
                    run_id,
                    delete_result.bytes_freed,
                )

    if deferred_last_cycle is not None:
        # Keep the sweep state across cycles so a large non-actionable prefix
        # cannot make the bounded candidate window oscillate forever. Entries
        # that vanished since the preceding scan are discarded, bounding this
        # in-memory state by the current candidate set.
        deferred_last_cycle.intersection_update(candidates)
        deferred_last_cycle.update(deferred_this_cycle)
        if len(deferred_last_cycle) == len(candidates):
            # A completed sweep restarts, but a workspace whose deletion just
            # failed stays behind the fresh candidates. Promoting it back to
            # the front would spend the next cycle re-attempting a directory
            # that is already known to be undeletable.
            deferred_last_cycle.clear()
            deferred_last_cycle.update(failed_this_cycle)

    result = PurgeResult(
        len(candidates), deleted, missing, refused, errors, bytes_freed
    )
    if result.deleted:
        logger.info(
            "Purge complete: %d deleted, %d missing, %d refused, %d errors, "
            "%d bytes freed (%d candidates scanned)",
            result.deleted,
            result.missing,
            result.refused,
            result.errors,
            result.bytes_freed,
            result.candidates_found,
        )
    else:
        logger.debug(
            "Purge no-op: %d missing, %d refused, %d errors (%d candidates scanned)",
            result.missing,
            result.refused,
            result.errors,
            result.candidates_found,
        )
    return result


async def prune_integration_events(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> int:
    """Delete accepted events past the retention window, one batch per scan."""
    cutoff = utcnow() - timedelta(days=settings.integration_event_retention_days)

    async with session_factory() as session:
        set_audit_actor(session, SYSTEM_ACTOR)
        result: CursorResult = await session.execute(  # type: ignore[assignment]
            delete(IntegrationEvent).where(
                IntegrationEvent.id.in_(
                    select(IntegrationEvent.id)
                    .where(IntegrationEvent.received_at < cutoff)
                    .limit(PRUNE_BATCH_SIZE)
                    # Overlapping prunes that wait on each other's rows deadlock.
                    .with_for_update(skip_locked=True)
                )
            )
        )
        await session.commit()

    return result.rowcount


JOB_OUTPUT_PRUNE_BATCH_SIZE: Final[int] = 200


async def prune_job_outputs(session_factory: async_sessionmaker[AsyncSession]) -> int:
    """Replace a job's stored output past retention with an expired marker.

    The logs route also enforces the same limit on read; this sweep is what
    releases the bytes. The marker keeps 'expired' distinguishable from a job
    that never produced output.
    """
    days = get_config().sandbox.job_output_retention_days
    if days <= 0:
        return 0
    cutoff = utcnow() - timedelta(days=days)
    async with session_factory() as session:
        set_audit_actor(session, SYSTEM_ACTOR)
        due_ids = list(
            (
                await session.execute(
                    select(AutomationRun.id)
                    .where(
                        AutomationRun.execution_output.isnot(None),
                        AutomationRun.completed_at.isnot(None),
                        AutomationRun.completed_at < cutoff,
                    )
                    .limit(JOB_OUTPUT_PRUNE_BATCH_SIZE)
                )
            )
            .scalars()
            .all()
        )
        if not due_ids:
            return 0
        await session.execute(
            update(AutomationRun)
            .where(AutomationRun.id.in_(due_ids))
            .values(execution_output={"state": "expired"})
        )
        await session.commit()
    return len(due_ids)


async def cleanup_due_sandboxes(
    session_factory: async_sessionmaker[AsyncSession],
) -> int:
    """Delete sandboxes whose deferred cleanup is due, one bounded batch per scan.

    Rows are stamped by ``complete_run``, ``_verify_and_mark_run`` and a failed
    governed release in the reconcile path. The stamp is cleared after one
    attempt whatever the outcome, except a governed release failure: nothing
    else stops that sandbox, so ``False`` or an exception from the backend
    keeps the stamp due and the next scan retries. A successful retry clears
    the stamp and leaves the initial ``release_failed`` detail in place.
    """
    now = utcnow()
    async with session_factory() as session:
        set_audit_actor(session, SYSTEM_ACTOR)
        result = await session.execute(
            select(AutomationRun.id)
            .where(
                AutomationRun.sandbox_cleanup_due_at.isnot(None),
                AutomationRun.sandbox_cleanup_due_at <= now,
            )
            .order_by(AutomationRun.sandbox_cleanup_due_at)
            .limit(SANDBOX_CLEANUP_BATCH_SIZE)
        )
        due_run_ids = list(result.scalars().all())

    cleaned = 0
    for run_id in due_run_ids:
        async with session_factory() as session:
            set_audit_actor(session, SYSTEM_ACTOR)
            # Re-fetch with the automation relationship so the backend can
            # mint the per-user API key it deletes with.
            result = await session.execute(
                select(AutomationRun)
                .options(selectinload(AutomationRun.automation))
                .where(AutomationRun.id == run_id)
            )
            run = result.scalars().first()
            if run is None:
                continue
            extra = log_extra(run_id=str(run_id), sandbox_id=run.sandbox_id)
            governed = bool(run.execution_claim) and not run.sandbox_id
            retry = False
            try:
                if run.sandbox_id or run.execution_claim:
                    retry = (
                        await get_backend(run).cleanup_after_verification(str(run_id))
                    ) is False
            except Exception as e:
                # A governed sandbox has no other reaper, so an unexpected
                # failure keeps the stamp; non-governed cleanup stays best-effort.
                retry = governed
                logger.warning("Deferred sandbox cleanup failed: %s", e, extra=extra)
            if retry:
                logger.warning(
                    "Deferred governed release failed; keeping the stamp for retry",
                    extra=extra,
                )
                continue
            try:
                claim = ExecutionClaim.from_dict(run.execution_claim)
                if claim is not None and claim.is_job:
                    await record_job_cleanup(session_factory, run, pending=False)
                    cleaned += 1
                    continue
                await session.execute(
                    update(AutomationRun)
                    .where(AutomationRun.id == run_id)
                    .values(sandbox_cleanup_due_at=None)
                )
                await session.commit()
                cleaned += 1
            except Exception:
                logger.exception("Error clearing sandbox cleanup stamp", extra=extra)
    return cleaned


async def watchdog_loop(
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
    shutdown_event: asyncio.Event | None = None,
) -> None:
    """Main watchdog loop — scans for stale runs periodically.

    Args:
        session_factory: Async session maker for database access.
        settings: Application settings.
        shutdown_event: Event to signal graceful shutdown.
    """
    interval = settings.watchdog_interval_seconds

    logger.info(
        "Watchdog started, scanning every %ds",
        interval,
    )
    deferred_workspace_ids: set[UUID] = set()

    while True:
        if shutdown_event is not None and shutdown_event.is_set():
            logger.info("Watchdog received shutdown signal, exiting")
            break

        try:
            reconciled = await reconcile_governed_runs(session_factory)
            if reconciled:
                logger.info("Reconciled %d governed run(s)", reconciled)
        except Exception:
            logger.exception("Error reconciling governed runs")

        try:
            marked = await mark_stale_runs(session_factory, settings)
            if marked:
                logger.info("Processed %d stale run(s)", marked)
        except Exception:
            logger.exception("Error in watchdog scan")

        try:
            pruned = await prune_integration_events(session_factory, settings)
            if pruned:
                logger.info("Pruned %d expired integration event(s)", pruned)
        except Exception:
            logger.exception("Error pruning integration events")

        try:
            pruned_outputs = await prune_job_outputs(session_factory)
            if pruned_outputs:
                logger.info("Expired %d job output artifact(s)", pruned_outputs)
        except Exception:
            logger.exception("Error expiring job output artifacts")

        if not settings.is_local_mode:
            try:
                cleaned = await cleanup_due_sandboxes(session_factory)
                if cleaned:
                    logger.info("Deleted %d deferred sandbox(es)", cleaned)
            except Exception:
                logger.exception("Error cleaning up deferred sandboxes")

        if settings.is_local_mode and settings.workspace_retention_seconds > 0:
            try:
                await purge_terminal_workspaces(
                    session_factory=session_factory,
                    workspace_base=settings.workspace_base,
                    retention_seconds=settings.workspace_retention_seconds,
                    shutdown_event=shutdown_event,
                    deferred_last_cycle=deferred_workspace_ids,
                )
            except Exception:
                logger.exception("Error purging workspace directories")

        if shutdown_event is not None:
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=interval)
                logger.info("Watchdog received shutdown signal, exiting")
                break
            except TimeoutError:
                pass
        else:
            await asyncio.sleep(interval)
