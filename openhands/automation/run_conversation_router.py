"""Conversation dispatch for a worker inside a governed automation sandbox.

A bundle worker can read and write its per-run KV state. Its sandbox cannot
reach the target's control plane, and the target releases the sandbox after
the entrypoint exits.

This router lets such a worker ask for a conversation *on the target* instead.
The request carries the run-scoped KV token, which names the automation and
run; the service resolves that run's target, profile, and secrets, starts the
conversation there (its own sandbox), and later answers its status and
follow-up turns. Only conversations tagged with the requesting automation are
reachable through it.
"""

from __future__ import annotations

import uuid
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from openhands.automation.auth import get_http_client
from openhands.automation.backends import get_backend
from openhands.automation.backends.base import ConversationStart
from openhands.automation.backends.governed import (
    GovernedConversationBackend,
    TargetCapabilityError,
    _governed_plugin_sources,
)
from openhands.automation.config import get_config
from openhands.automation.conversation_tags import AUTOMATION_ID_TAG
from openhands.automation.db import get_session
from openhands.automation.models import Automation, AutomationRun
from openhands.automation.plugin_specs import (
    AutomationPluginSource,
    PluginSpecError,
    parse_reviewed_plugin_sources,
    pin_plugin_refs,
    plugin_start_sources,
    validate_plugin_source_allowed,
)
from openhands.automation.targets import (
    AutomationTarget,
    plugin_preset_sources,
    resolve_target,
)
from openhands.automation.utils.kv import KVTokenError, verify_kv_token
from openhands.sdk.secret import SecretValue


router = APIRouter(prefix="/v1/conversations", tags=["Run conversations"])

_TURN = {"role": "user"}


class StartPluginSource(AutomationPluginSource):
    """A plugin a run asks its target's new conversation to load.

    The service pins the source from the automation's or the deployment's
    reviewed source, so a job cannot choose a branch, a different commit, or a
    local path. ``config`` is the install-time configuration a plugin-backed
    conversation may carry.
    """

    config: dict[str, Any] | None = None


class StartConversationBody(BaseModel):
    """A conversation the calling run wants started on its target."""

    conversation_id: uuid.UUID
    prompt: str = Field(min_length=1)
    title: str | None = None
    plugins: list[StartPluginSource] = Field(default_factory=list, max_length=8)


class SendTurnBody(BaseModel):
    """A further turn on an existing conversation."""

    prompt: str = Field(min_length=1)


@dataclass(frozen=True)
class RunScope:
    """What one run-scoped token may reach: its automation and its target."""

    automation: Automation
    run: AutomationRun
    target: AutomationTarget
    backend: GovernedConversationBackend


def _unauthorized(detail: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail=detail)


def _not_found(detail: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=detail)


def _upstream(detail: str) -> HTTPException:
    return HTTPException(status_code=status.HTTP_502_BAD_GATEWAY, detail=detail)


def _plugin_refused(code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
        detail={"code": code, "message": message},
    )


def _reviewed_source(
    requested: StartPluginSource,
    sources: list[AutomationPluginSource],
    *,
    exact_path: bool,
) -> AutomationPluginSource | None:
    """The first reviewed source that covers ``requested``, or None.

    A deployment-reviewed entry may name a ``repo_path``: it then reviews
    exactly that plugin. An entry without one reviews the source, so any plugin
    path inside it is allowed at the same pinned commit. An automation's own
    declaration reviews its source repository, because that automation already
    runs code from it.
    """
    for source in sources:
        if source.source != requested.source:
            continue
        if (
            exact_path
            and source.repo_path is not None
            and source.repo_path != requested.repo_path
        ):
            continue
        return source
    return None


async def _declared_plugin_sources(
    scope: RunScope, client: httpx.AsyncClient
) -> list[AutomationPluginSource]:
    """The plugin sources the calling automation itself declares.

    A plugin spec or a plugin preset is resolved the way dispatch resolves it,
    with the target's own secret store, and every ref is replaced by its commit
    SHA. A run with no plugin declaration has none, so a job it starts can load
    only a deployment-reviewed source.
    """
    automation = scope.automation
    if automation.plugin_spec is None and not plugin_preset_sources(
        automation.preset_metadata
    ):
        return []

    async def target_secrets(names: Collection[str]) -> Mapping[str, SecretValue]:
        if not names:
            return {}
        return (await scope.backend.plugin_source_secrets(client, names)).preflight

    try:
        payloads = await _governed_plugin_sources(automation, target_secrets)
        pinned = await pin_plugin_refs(
            payloads, allow_local_sources=False, secrets=target_secrets
        )
        declared: list[AutomationPluginSource] = []
        for item in pinned:
            source = StartPluginSource.model_validate(item)
            validate_plugin_source_allowed(source, allow_local_sources=False)
            declared.append(source)
    except (PluginSpecError, ValueError) as exc:
        raise _plugin_refused("plugin_spec_unresolved", str(exc)) from exc
    return declared


async def _start_plugins(
    scope: RunScope,
    client: httpx.AsyncClient,
    requested: list[StartPluginSource],
) -> list[dict[str, Any]]:
    """Resolve the plugins a start may load to their reviewed, pinned payloads.

    A job names a source, never a commit: the commit comes from the
    automation's own pinned declaration or from the deployment's reviewed list.
    A local path is refused even before the match, and a source in neither list
    is refused outright, so this route cannot load arbitrary code.
    """
    if not requested:
        return []
    try:
        reviewed = parse_reviewed_plugin_sources(get_config().service.plugin_sources)
    except PluginSpecError as exc:
        raise _plugin_refused("plugin_sources_invalid", str(exc)) from exc

    declared: list[AutomationPluginSource] | None = None
    plugins: list[dict[str, Any]] = []
    for item in requested:
        try:
            validate_plugin_source_allowed(item, allow_local_sources=False)
        except PluginSpecError as exc:
            raise _plugin_refused("plugin_source_refused", str(exc)) from exc
        source = _reviewed_source(item, reviewed, exact_path=True)
        if source is None:
            if declared is None:
                declared = await _declared_plugin_sources(scope, client)
            source = _reviewed_source(item, declared, exact_path=False)
        if source is None:
            raise _plugin_refused(
                "plugin_source_not_reviewed",
                (
                    f"Plugin source {item.source!r} is not declared by this "
                    "automation and is not one of the deployment's reviewed "
                    "plugin sources"
                ),
            )
        if item.ref is not None and item.ref != source.ref:
            raise _plugin_refused(
                "plugin_ref_not_reviewed",
                f"Plugin source {item.source!r} is pinned by the service; omit ref",
            )
        [resolved] = plugin_start_sources(source, source.ref)
        if item.repo_path is not None:
            resolved["repo_path"] = item.repo_path
        if item.config:
            resolved["config"] = item.config
        plugins.append(resolved)
    return plugins


async def get_run_scope(
    authorization: Annotated[str | None, Header()] = None,
    session: AsyncSession = Depends(get_session, scope="function"),
) -> RunScope:
    """Resolve the run a sandbox worker's KV token names.

    A user credential is refused: this route is the sandbox side of a run, and
    only the run's own token may act for it.
    """
    secret = get_config().kv.kv_secret
    if not secret:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=(
                "Conversation dispatch is not configured (missing AUTOMATION_KV_SECRET)"
            ),
        )
    if not authorization or not authorization.startswith("Bearer "):
        raise _unauthorized("A run-scoped token is required")
    token = authorization.removeprefix("Bearer ").strip()
    try:
        claims = verify_kv_token(secret, token)
    except KVTokenError as exc:
        raise _unauthorized("Invalid or expired KV token") from exc
    if claims.scope is not None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail=(
                f"KV token scope {claims.scope!r} does not permit conversation dispatch"
            ),
        )

    automation = (
        await session.execute(
            select(Automation).where(Automation.id == claims.automation_id)
        )
    ).scalar_one_or_none()
    if automation is None:
        raise _not_found("Automation not found")
    run = (
        await session.execute(
            select(AutomationRun).where(
                AutomationRun.id == claims.run_id,
                AutomationRun.automation_id == automation.id,
            )
        )
    ).scalar_one_or_none()
    if run is None:
        raise _not_found("Run not found")

    target = resolve_target(run.target_id)
    if target is None:
        raise _not_found("Execution target not found")
    backend = get_backend(run)
    if not isinstance(backend, GovernedConversationBackend):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="The run's target is not a governed agent server",
        )
    return RunScope(automation=automation, run=run, target=target, backend=backend)


def _headers(scope: RunScope) -> dict[str, str]:
    return scope.backend._headers()


async def _conversation(
    scope: RunScope, client: httpx.AsyncClient, conversation_id: uuid.UUID
) -> dict[str, Any]:
    """The target's record of a conversation this automation owns."""
    url = f"{scope.target.url}/api/conversations/{conversation_id}"
    try:
        response = await client.get(url, headers=_headers(scope))
    except httpx.HTTPError as exc:
        raise _upstream("The target did not answer the conversation read") from exc
    if response.status_code == status.HTTP_404_NOT_FOUND:
        raise _not_found("Conversation not found")
    if response.status_code >= 500:
        raise _upstream("The target failed the conversation read")
    if response.status_code != status.HTTP_200_OK:
        raise _upstream("The target refused the conversation read")
    record = response.json() or {}
    tags = record.get("tags") or {}
    if tags.get(AUTOMATION_ID_TAG) != str(scope.automation.id):
        # A conversation this automation did not start is invisible here.
        raise _not_found("Conversation not found")
    return record


def _state(record: dict[str, Any]) -> dict[str, Any]:
    return {
        "conversation_id": record.get("id"),
        "execution_status": record.get("execution_status"),
    }


async def _post_turn(
    scope: RunScope,
    client: httpx.AsyncClient,
    conversation_id: uuid.UUID,
    *,
    prompt: str | None,
    path: str,
) -> dict[str, Any]:
    url = f"{scope.target.url}/api/conversations/{conversation_id}/{path}"
    json = None
    if prompt is not None:
        json = {
            **_TURN,
            "content": [{"type": "text", "text": prompt}],
            "run": True,
        }
    try:
        response = await client.post(
            url,
            json=json,
            headers=_headers(scope),
            timeout=get_config().http.http_long_timeout,
        )
    except httpx.HTTPError as exc:
        raise _upstream("The target did not answer the turn") from exc
    if response.status_code == status.HTTP_409_CONFLICT:
        # A turn is already running; that is the state the caller dedupes on.
        pass
    elif response.status_code >= 500:
        raise _upstream("The target failed the turn")
    elif response.status_code >= 400:
        raise _upstream("The target refused the turn")
    return _state(await _conversation(scope, client, conversation_id))


@router.post("", status_code=status.HTTP_201_CREATED)
async def start_conversation(
    body: StartConversationBody,
    scope: RunScope = Depends(get_run_scope, scope="function"),
    client: httpx.AsyncClient = Depends(get_http_client),
) -> dict[str, Any]:
    """Start the calling run's conversation on its target, once per id.

    The target's create is idempotent by conversation id, so a retried start
    returns the existing record instead of starting a second conversation.
    """
    start = ConversationStart(
        agent_profile_id=(
            str(scope.automation.agent_profile_id)
            if scope.automation.agent_profile_id
            else None
        ),
        plugins=await _start_plugins(scope, client, body.plugins),
    )
    try:
        prepared = await scope.backend.prepare_start(client, scope.automation, start)
    except TargetCapabilityError as exc:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={"code": exc.code, "message": str(exc)},
        ) from exc

    profile = (
        str(scope.automation.agent_profile_id)
        if scope.automation.agent_profile_id
        else scope.target.agent_profile_id
    )
    payload: dict[str, Any] = {
        "conversation_id": str(body.conversation_id),
        "tags": {AUTOMATION_ID_TAG: str(scope.automation.id)},
        "initial_message": {
            **_TURN,
            "content": [{"type": "text", "text": body.prompt}],
            "run": True,
        },
    }
    if profile:
        payload["agent_profile_id"] = profile
    if body.title:
        payload["title"] = body.title
    # The same start inputs a dispatched conversation gets: the secrets by
    # reference, the repositories their provider tokens can clone, and the
    # preset's iteration budget.
    if prepared.secrets:
        payload["secrets"] = prepared.secrets
    if prepared.repositories:
        payload["repositories"] = prepared.repositories
    if start.plugins:
        payload["plugins"] = start.plugins
    max_iterations = (scope.automation.preset_metadata or {}).get("max_iterations")
    if max_iterations is not None:
        payload["max_iterations"] = max_iterations

    try:
        response = await client.post(
            f"{scope.target.url}/api/conversations",
            json=payload,
            headers=_headers(scope),
            timeout=get_config().http.http_long_timeout,
        )
    except httpx.HTTPError as exc:
        raise _upstream("The target did not answer the conversation start") from exc
    if response.status_code >= 500:
        raise _upstream("The target failed the conversation start")
    if response.status_code not in (
        status.HTTP_200_OK,
        status.HTTP_201_CREATED,
    ):
        raise _upstream("The target refused the conversation start")

    record = await _conversation(scope, client, body.conversation_id)
    return {
        **_state(record),
        "created": response.status_code == status.HTTP_201_CREATED,
    }


@router.get("/{conversation_id}")
async def conversation_state(
    conversation_id: uuid.UUID,
    scope: RunScope = Depends(get_run_scope, scope="function"),
    client: httpx.AsyncClient = Depends(get_http_client),
) -> dict[str, Any]:
    """The conversation's execution status, for the caller's dedupe."""
    return _state(await _conversation(scope, client, conversation_id))


@router.get("/{conversation_id}/final_response")
async def conversation_final_response(
    conversation_id: uuid.UUID,
    scope: RunScope = Depends(get_run_scope, scope="function"),
    client: httpx.AsyncClient = Depends(get_http_client),
) -> dict[str, Any]:
    """The agent's last answer, which a worker in the sandbox publishes.

    A review worker writes the agent's findings back to its own service, so the
    answer must come out of the conversation sandbox. The target returns an
    empty string before the agent has produced one.
    """
    await _conversation(scope, client, conversation_id)
    url = f"{scope.target.url}/api/conversations/{conversation_id}/agent_final_response"
    try:
        response = await client.get(url, headers=_headers(scope))
    except httpx.HTTPError as exc:
        raise _upstream("The target did not answer the final response read") from exc
    if response.status_code >= 500:
        raise _upstream("The target failed the final response read")
    if response.status_code >= 400:
        raise _upstream("The target refused the final response read")
    return {"response": (response.json() or {}).get("response", "")}


@router.post("/{conversation_id}/run")
async def run_conversation(
    conversation_id: uuid.UUID,
    scope: RunScope = Depends(get_run_scope, scope="function"),
    client: httpx.AsyncClient = Depends(get_http_client),
) -> dict[str, Any]:
    """Start the next turn of an idle conversation without a new message."""
    await _conversation(scope, client, conversation_id)
    return await _post_turn(scope, client, conversation_id, prompt=None, path="run")


@router.post("/{conversation_id}/send")
async def send_turn(
    conversation_id: uuid.UUID,
    body: SendTurnBody,
    scope: RunScope = Depends(get_run_scope, scope="function"),
    client: httpx.AsyncClient = Depends(get_http_client),
) -> dict[str, Any]:
    """Send a new turn to an existing conversation."""
    await _conversation(scope, client, conversation_id)
    return await _post_turn(
        scope, client, conversation_id, prompt=body.prompt, path="events"
    )
