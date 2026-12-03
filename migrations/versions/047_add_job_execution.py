"""Add the job execution mode and the bounded job output artifact.

Revision ID: 047
Revises: 046
Create Date: 2026-12-03
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op


revision: str = "047"
down_revision: str = "046"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _existing_columns(table: str) -> set[str]:
    return {column["name"] for column in sa.inspect(op.get_bind()).get_columns(table)}


def upgrade() -> None:
    columns = _existing_columns("automation_runs")
    # NULL keeps every historical row on the conversation route.
    if "execution_mode" not in columns:
        op.add_column(
            "automation_runs",
            sa.Column("execution_mode", sa.String(length=16), nullable=True),
        )
    # The bounded stdout/stderr artifact. It is a separate column so run
    # summaries and status details never carry log content.
    if "execution_output" not in columns:
        op.add_column(
            "automation_runs",
            sa.Column("execution_output", sa.JSON(), nullable=True),
        )


def downgrade() -> None:
    op.drop_column("automation_runs", "execution_output")
    op.drop_column("automation_runs", "execution_mode")
