"""Repair the outcome effective-time columns the 1.36 fork's revision 044 shadowed.

The 1.36.0-bleenk fork stamped its database up to 048, and upstream 1.39.0 uses
revision 044 for its outcome effective-time migration. Alembic therefore treated
044 as applied and skipped it. Apply it once, only where its columns are
missing.

Revision ID: 050
Revises: 049
"""

import importlib.util
from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op


revision: str = "050"
down_revision: str = "049"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _revision_module(filename: str):
    path = Path(__file__).with_name(filename)
    spec = importlib.util.spec_from_file_location(f"repair_{filename[:-3]}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def upgrade() -> None:
    inspector = sa.inspect(op.get_bind())
    outcome_columns = {
        column["name"] for column in inspector.get_columns("automation_outcome_values")
    }
    if not {"effective_at", "dedupe_key", "dimensions"} <= outcome_columns:
        _revision_module("044_add_outcome_effective_time.py").upgrade()


def downgrade() -> None:
    # The repaired schema belongs to upstream revision 044, which a legacy
    # database still records as applied. Dropping it here would leave that
    # database inconsistent with its own version table.
    pass
