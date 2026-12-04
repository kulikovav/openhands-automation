"""Declare job compatibility on stored bundle uploads.

Existing uploads that already completed a job run are marked compatible, so
the bundles the live targets run today keep their route. Everything else
stays false: an undeclared bundle runs only as a conversation.

Revision ID: 048
Revises: 047
Create Date: 2026-12-04
"""

import uuid
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op


revision: str = "048"
down_revision: str = "047"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


# Kept local so replaying this migration never depends on the current URL
# helper in the application code.
UPLOAD_PATH_PREFIX = "oh-internal://uploads/"


def _existing_columns(table: str) -> set[str]:
    return {column["name"] for column in sa.inspect(op.get_bind()).get_columns(table)}


def _upload_id_from_path(path: str | None) -> uuid.UUID | None:
    """The upload id an automation's stored tarball_path names, if any."""
    if not path or not path.startswith(UPLOAD_PATH_PREFIX):
        return None
    try:
        return uuid.UUID(path[len(UPLOAD_PATH_PREFIX) :])
    except ValueError:
        return None


def upgrade() -> None:
    if "job_compatible" not in _existing_columns("tarball_uploads"):
        op.add_column(
            "tarball_uploads",
            sa.Column(
                "job_compatible",
                sa.Boolean(),
                nullable=False,
                server_default=sa.false(),
            ),
        )

    bind = op.get_bind()
    # One row per automation whose job route already completed, joined to the
    # upload its tarball_path names. The run column is the source of truth; no
    # bundle identity is hardcoded here.
    rows = bind.execute(
        sa.text(
            "SELECT DISTINCT a.tarball_path "
            "FROM automations AS a "
            "JOIN automation_runs AS r ON r.automation_id = a.id "
            "WHERE r.execution_mode = 'job' AND r.status = 'COMPLETED'"
        )
    ).fetchall()
    upload_ids = [
        upload_id
        for upload_id in (_upload_id_from_path(row[0]) for row in rows)
        if upload_id is not None
    ]
    if not upload_ids:
        return

    uploads = sa.table(
        "tarball_uploads",
        sa.column("id", sa.Uuid()),
        sa.column("job_compatible", sa.Boolean()),
    )
    bind.execute(
        uploads.update()
        .where(uploads.c.id.in_(sorted(upload_ids, key=str)))
        .values(job_compatible=True)
    )


def downgrade() -> None:
    op.drop_column("tarball_uploads", "job_compatible")
