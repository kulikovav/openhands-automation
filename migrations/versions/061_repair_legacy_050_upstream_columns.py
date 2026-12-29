"""Repair the upstream columns a legacy fork head at 050 shadowed.

The 1.39.0-bleenk fork stamped its database up to 050 with its own target,
transcript, and job migrations. Upstream 2.4.0 uses revisions 045-050 for
other schema, so Alembic treated them as already applied and skipped them.
Apply each missing revision once, only where its columns are missing.

Revision ID: 061
Revises: 060
"""

import importlib.util
from collections.abc import Sequence
from pathlib import Path

import sqlalchemy as sa
from alembic import op


revision: str = "061"
down_revision: str = "060"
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
    git_sync_columns = {
        column["name"] for column in inspector.get_columns("automation_git_sync_state")
    }
    run_columns = {
        column["name"] for column in inspector.get_columns("automation_runs")
    }
    automation_columns = {
        column["name"] for column in inspector.get_columns("automations")
    }
    factory_columns = {column["name"] for column in inspector.get_columns("factories")}
    if "dirty_generation" not in git_sync_columns:
        _revision_module("045_add_git_sync_dirty_generation.py").upgrade()
    if "sandbox_shared" not in run_columns:
        _revision_module("046_add_run_sandbox_shared.py").upgrade()
    if "max_budget_per_run" not in automation_columns:
        _revision_module("047_add_max_budget_per_run.py").upgrade()
    if "spec_identifier" not in factory_columns:
        _revision_module("048_add_factory_spec_attribution.py").upgrade()
    if "description" not in factory_columns:
        _revision_module("049_add_factory_description.py").upgrade()
    if "outcome_stream_name" not in automation_columns:
        _revision_module("050_add_outcome_stream_names.py").upgrade()


def downgrade() -> None:
    # The repaired schema belongs to upstream revisions 045-050, which a
    # legacy database still records as applied. Dropping it here would leave
    # that database inconsistent with its own version table.
    pass
