"""Lookup for automations created from an extension catalog template.

Every creation path stores provenance under ``preset_metadata["template"]``, so
the lookup that makes creation idempotent belongs to none of them in particular.
"""

import uuid
from typing import Any, Protocol

from fastapi import HTTPException, status
from sqlalchemy import ColumnElement, func, literal, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from openhands.automation.auth import AuthenticatedUser
from openhands.automation.db import using_sqlite
from openhands.automation.models import (
    Automation,
    AutomationRunAsKind,
    AutomationState,
    AutomationVisibility,
)
from openhands.automation.schemas import AutomationResponse, TemplateProvenance
from openhands.automation.utils.visibility import visible_to


# Documents the 200 a creation path returns when the same install is already
# enabled, alongside its 201, in the OpenAPI schema.
TEMPLATE_EXISTS_RESPONSE: dict[int | str, dict[str, Any]] = {
    200: {
        "model": AutomationResponse,
        "description": (
            "The caller already enabled this template with this configuration; "
            "their existing automation is returned unchanged. Enabling it with "
            "a different configuration creates a new automation. Other members "
            "of the organization each get their own automation from it."
        ),
    },
}


def _runs_for(user: AuthenticatedUser) -> ColumnElement[bool]:
    """Filter for automations that still run on the caller's behalf: as the
    caller, or, for a caller who may manage service accounts' automations, as
    a service account. One a manager moved to run as themselves (``POST
    /v1/{id}/run-as``) is no longer the caller's install."""
    runs_as_caller = Automation.user_id == user.user_id
    if "manage_automations" not in user.permissions:
        return runs_as_caller
    return or_(runs_as_caller, Automation.run_as_kind == AutomationRunAsKind.SERVICE)


def _same_install(
    automation: Automation,
    template: TemplateProvenance,
    trigger: dict[str, Any] | None,
) -> bool:
    """Whether this row was created by the same enable request.

    The template id alone is not the install: one entry is commonly enabled
    once per repository, and those are separate automations. The submitted
    config names the install, and a supplied trigger separates two schedules
    over the same config. The version is provenance, not identity, so a catalog
    re-pin with the same answers still replays the member's automation.
    """
    stored = (automation.preset_metadata or {}).get("template")
    if not isinstance(stored, dict) or stored.get("id") != template.id:
        return False
    if (stored.get("config") or None) != (template.config or None):
        return False
    return trigger is None or automation.trigger == trigger


async def find_existing_template_automation(
    session: AsyncSession,
    user: AuthenticatedUser,
    template: TemplateProvenance,
    trigger: dict[str, Any] | None = None,
    target_id: str | None = None,
) -> Automation | None:
    """Find the caller's live automation created from the same template install.

    A row matches only when its stored template config equals the submitted one,
    and its trigger equals the one the caller supplied. So enabling an entry
    twice for two repositories is two automations, while a retry of one
    submission returns the row it already created.

    Scoped to the member who enabled it (``created_by_user_id``), not the org:
    an automation runs as its owner, so handing another member's install back
    would drop the caller's trigger and config and send its runs' output to
    someone else's account.

    For the same reason the install must still be one the caller can see
    (``visible_to``) and that still runs for them (``_runs_for``): after a
    manager takes it over, the caller gets a new install rather than a row they
    can neither read nor manage.

    Also scoped to the execution target. The same template enabled once on the
    default backend and once on a governed target is two installs: the target
    decides which kinds can run and where the conversation lives, so returning
    the other install would silently discard the caller's target selection. A
    repeated enable with the same answers on the same target stays one
    automation.

    DRAFT rows are hidden artifacts materialized by a draft test dispatch, not
    installs of the template, so they are skipped; an INACTIVE install still
    counts and is returned.

    JSON extraction mirrors ``get_event_automations``: ``json_extract`` on
    SQLite, ``->``/``->>`` on PostgreSQL. Rows without provenance yield NULL and
    are excluded on both.

    Two concurrent creates of the same install can both miss the existing row,
    since no cross-database unique index on a JSON path is available; the
    earliest-created row wins subsequent lookups.
    """
    if using_sqlite():
        template_filter = func.json_extract(
            Automation.preset_metadata, "$.template.id"
        ) == literal(template.id)
    else:
        template_filter = Automation.preset_metadata.op("->")("template").op("->>")(
            "id"
        ) == literal(template.id)
    target_filter = (
        Automation.target_id.is_(None)
        if target_id is None
        else Automation.target_id == target_id
    )

    result = await session.execute(
        select(Automation)
        .where(
            visible_to(user),
            Automation.created_by_user_id == user.user_id,
            _runs_for(user),
            Automation.deleted_at.is_(None),
            Automation.state != AutomationState.DRAFT,
            target_filter,
            template_filter,
        )
        .order_by(Automation.created_at.asc())
    )
    for automation in result.scalars():
        if _same_install(automation, template, trigger):
            return automation
    return None


class _InstallRequest(Protocol):
    """The fields every template-carrying create request shares."""

    run_as_user_id: uuid.UUID | None
    visibility: AutomationVisibility

    @property
    def model_fields_set(self) -> set[str]: ...


def reject_template_install_conflict(
    existing: Automation, user: AuthenticatedUser, body: _InstallRequest
) -> None:
    """Refuse a template re-enable that explicitly asks for a ``visibility`` or
    ``run_as_user_id`` the existing automation does not have, as
    ``reject_factory_conflict`` does for a factory.

    Only fields the request names are compared, so a client that omits them
    still gets its install back. An explicit ``run_as_user_id: null`` asks for
    the caller. The re-enable stays a lookup with no write; ``PATCH`` changes
    visibility and ``POST /v1/{id}/run-as`` who it runs as.
    """
    requested = body.model_fields_set
    if "visibility" in requested:
        if existing.visibility != body.visibility:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"This template is already enabled as automation "
                    f"{existing.id}, whose visibility is "
                    f"{existing.visibility.value}; change it with PATCH "
                    f"/v1/{existing.id}"
                ),
            )
    if "run_as_user_id" in requested:
        run_as_user_id = body.run_as_user_id or user.user_id
        if existing.user_id != run_as_user_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    f"This template is already enabled as automation "
                    f"{existing.id}, which runs as {existing.user_id}; change "
                    f"who it runs as with POST /v1/{existing.id}/run-as"
                ),
            )
