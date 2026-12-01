"""Lookup for automations created from an extension catalog template.

Every creation path stores provenance under ``preset_metadata["template"]``, so
the lookup that makes creation idempotent belongs to none of them in particular.
"""

import uuid
from typing import Any

from sqlalchemy import func, literal, select
from sqlalchemy.ext.asyncio import AsyncSession

from openhands.automation.db import using_sqlite
from openhands.automation.models import Automation, AutomationState
from openhands.automation.schemas import AutomationResponse


# Documents the 200 a creation path returns when the template is already
# enabled, alongside its 201, in the OpenAPI schema.
TEMPLATE_EXISTS_RESPONSE: dict[int | str, dict[str, Any]] = {
    200: {
        "model": AutomationResponse,
        "description": (
            "The caller already enabled this template; their existing "
            "automation is returned unchanged. Other members of the "
            "organization each get their own automation from it."
        ),
    },
}


async def find_existing_template_automation(
    session: AsyncSession,
    org_id: uuid.UUID,
    created_by_user_id: uuid.UUID,
    template_id: str,
    target_id: str | None = None,
) -> Automation | None:
    """Find the caller's live automation created from the given template.

    Scoped to the member who enabled it (``created_by_user_id``), not the org:
    an automation runs as its owner, so handing another member's install back
    would drop the caller's trigger and config and send its runs' output to
    someone else's account.

    Also scoped to the execution target. The same template enabled once on the
    default backend and once on a governed target is two installs: the target
    decides which kinds can run and where the conversation lives, so returning
    the other install would silently discard the caller's target selection. A
    repeated enable on the same target stays one automation.

    DRAFT rows are hidden artifacts materialized by a draft test dispatch, not
    installs of the template, so they are skipped; an INACTIVE install still
    counts and is returned.

    JSON extraction mirrors ``get_event_automations``: ``json_extract`` on
    SQLite, ``->``/``->>`` on PostgreSQL. Rows without provenance yield NULL and
    are excluded on both.

    Two concurrent creates can both miss the existing row, since no
    cross-database unique index on a JSON path is available; the earliest-created
    row wins subsequent lookups.
    """
    if using_sqlite():
        template_filter = func.json_extract(
            Automation.preset_metadata, "$.template.id"
        ) == literal(template_id)
    else:
        template_filter = Automation.preset_metadata.op("->")("template").op("->>")(
            "id"
        ) == literal(template_id)
    target_filter = (
        Automation.target_id.is_(None)
        if target_id is None
        else Automation.target_id == target_id
    )

    result = await session.execute(
        select(Automation)
        .where(
            Automation.org_id == org_id,
            Automation.created_by_user_id == created_by_user_id,
            Automation.deleted_at.is_(None),
            Automation.state != AutomationState.DRAFT,
            target_filter,
            template_filter,
        )
        .order_by(Automation.created_at.asc())
        .limit(1)
    )
    return result.scalars().first()
