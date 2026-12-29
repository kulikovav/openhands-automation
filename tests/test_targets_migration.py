"""Migration 055: automation targets and the run execution claim."""

import os
import sqlite3

from sqlalchemy import create_engine, inspect


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _alembic(db_url: str, *args: str) -> str:
    env = os.environ.copy()
    env["AUTOMATION_DB_URL"] = db_url
    import subprocess

    result = subprocess.run(
        ["uv", "run", "alembic", *args],
        env=env,
        capture_output=True,
        text=True,
        cwd=PROJECT_ROOT,
    )
    assert result.returncode == 0, f"alembic {args} failed: {result.stderr}"
    return result.stdout + result.stderr


def test_upgrade_adds_target_columns_on_an_empty_database(tmp_path):
    db_path = str(tmp_path / "targets.db")
    db_url = f"sqlite:///{db_path}"
    _alembic(db_url, "upgrade", "head")

    assert _alembic(db_url, "heads").count("(head)") == 1
    engine = create_engine(db_url)
    inspector = inspect(engine)
    automation_columns = {c["name"] for c in inspector.get_columns("automations")}
    run_columns = {c["name"] for c in inspector.get_columns("automation_runs")}
    engine.dispose()

    assert "target_id" in automation_columns
    assert {
        "target_id",
        "target_name",
        "execution_claim",
        "execution_mode",
        "execution_output",
    } <= run_columns

    # A pre-existing row keeps null targets: the deployment default.
    with sqlite3.connect(db_path) as con:
        con.execute(
            "INSERT INTO automations (id, user_id, created_by_user_id, org_id, name,"
            " trigger, tarball_path, entrypoint, enabled)"
            " VALUES (?,?,?,?,?,?,?,?,1)",
            (
                "a" * 32,
                "b" * 32,
                "c" * 32,
                "d" * 32,
                "legacy",
                "{}",
                "s3://bucket/code.tar.gz",
                "run",
            ),
        )
        row = con.execute(
            "SELECT target_id FROM automations WHERE name = 'legacy'"
        ).fetchone()
    assert row == (None,)


def test_upgrade_from_the_pre_136_fork_keeps_existing_columns(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'legacy-fork.db'}"
    _alembic(db_url, "upgrade", "head")
    _alembic(db_url, "downgrade", "043")

    # The pre-1.36 fork applied its own revision 043 with these columns. The
    # renamed revisions must recognise them instead of failing on the second
    # ADD COLUMN.
    with sqlite3.connect(tmp_path / "legacy-fork.db") as con:
        con.execute("ALTER TABLE automations ADD COLUMN target_id VARCHAR(64)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN target_id VARCHAR(64)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN target_name VARCHAR(255)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN execution_claim JSON")
        con.execute(
            "ALTER TABLE automations ADD COLUMN retain_transcript BOOLEAN"
            " NOT NULL DEFAULT 1"
        )

    _alembic(db_url, "upgrade", "head")

    engine = create_engine(db_url)
    inspector = inspect(engine)
    automation_columns = {c["name"] for c in inspector.get_columns("automations")}
    factory_columns = {c["name"] for c in inspector.get_columns("factories")}
    tables = set(inspector.get_table_names())
    engine.dispose()

    assert automation_columns >= {"target_id", "retain_transcript", "outcome_parsers"}
    assert "outcome_keys" in factory_columns
    assert "automation_outcome_values" in tables

    with sqlite3.connect(tmp_path / "legacy-fork.db") as con:
        version = con.execute("SELECT version_num FROM alembic_version").fetchone()
    assert version == ("061",)


def test_upgrade_from_the_136_bleenk_fork_repairs_outcome_effective_time(tmp_path):
    db_path = str(tmp_path / "bleenk-136.db")
    db_url = f"sqlite:///{db_path}"
    _alembic(db_url, "upgrade", "043")

    # The 1.36.0-bleenk.24 fork stamped revision 048 with its own columns, so
    # upstream 044 (outcome effective_at) is skipped as already applied and
    # repaired by revision 060.
    with sqlite3.connect(db_path) as con:
        con.execute("ALTER TABLE automations ADD COLUMN target_id VARCHAR(64)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN target_id VARCHAR(64)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN target_name VARCHAR(255)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN execution_claim JSON")
        con.execute(
            "ALTER TABLE automations ADD COLUMN retain_transcript BOOLEAN"
            " NOT NULL DEFAULT 1"
        )
        con.execute("ALTER TABLE automation_runs ADD COLUMN execution_mode VARCHAR(16)")
        con.execute("ALTER TABLE automation_runs ADD COLUMN execution_output JSON")
        con.execute(
            "ALTER TABLE tarball_uploads ADD COLUMN job_compatible BOOLEAN"
            " NOT NULL DEFAULT 0"
        )
        con.execute(
            "INSERT INTO automation_outcome_values (id, org_id, factory_id, source,"
            " key, value_type, numeric_value, created_at)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (
                "e" * 32,
                "f" * 32,
                "a" * 32,
                "agent",
                "score",
                "number",
                2.0,
                "2026-11-20 09:30:00.000000",
            ),
        )
        con.execute("UPDATE alembic_version SET version_num = '048'")

    _alembic(db_url, "upgrade", "head")

    engine = create_engine(db_url)
    inspector = inspect(engine)
    outcome_columns = {
        c["name"] for c in inspector.get_columns("automation_outcome_values")
    }
    outcome_indexes = {
        i["name"] for i in inspector.get_indexes("automation_outcome_values")
    }
    engine.dispose()

    assert {"effective_at", "dedupe_key", "dimensions"} <= outcome_columns
    assert {
        "ix_outcomes_factory_key_effective",
        "ux_outcomes_dedupe_key",
    } <= outcome_indexes

    with sqlite3.connect(db_path) as con:
        row = con.execute(
            "SELECT effective_at, version_num"
            " FROM automation_outcome_values, alembic_version"
        ).fetchone()
    assert row == ("2026-11-20 09:30:00.000000", "061")


def test_upgrade_from_the_139_bleenk_fork_repairs_shadowed_upstream_045_to_050(
    tmp_path,
):
    db_path = str(tmp_path / "bleenk-139.db")
    db_url = f"sqlite:///{db_path}"
    _alembic(db_url, "upgrade", "044")

    # The 1.39.0-bleenk fork stamped revision 050 with its own target, job,
    # and repair migrations, so upstream 045-050 were skipped as already
    # applied and repaired by revision 061.
    with sqlite3.connect(db_path) as con:
        con.execute("UPDATE alembic_version SET version_num = '050'")

    _alembic(db_url, "upgrade", "head")

    engine = create_engine(db_url)
    inspector = inspect(engine)
    automation_columns = {c["name"] for c in inspector.get_columns("automations")}
    run_columns = {c["name"] for c in inspector.get_columns("automation_runs")}
    git_sync_columns = {
        c["name"] for c in inspector.get_columns("automation_git_sync_state")
    }
    factory_columns = {c["name"] for c in inspector.get_columns("factories")}
    outcome_columns = {
        c["name"] for c in inspector.get_columns("automation_outcome_values")
    }
    factory_indexes = {i["name"] for i in inspector.get_indexes("factories")}
    automation_indexes = {
        i["name"] for i in inspector.get_indexes("automations")
    }
    outcome_indexes = {
        i["name"] for i in inspector.get_indexes("automation_outcome_values")
    }
    engine.dispose()

    assert {"max_budget_per_run", "outcome_stream_name"} <= automation_columns
    assert {
        "factory_spec_automation_key",
        "factory_spec_metadata",
    } <= automation_columns
    assert {"sandbox_shared", "max_budget_per_run"} <= run_columns
    assert "dirty_generation" in git_sync_columns
    assert {"spec_identifier", "spec_metadata", "description"} <= factory_columns
    assert "stream_name" in outcome_columns
    assert "ix_factories_spec_identifier" in factory_indexes
    assert "ix_automations_factory_spec_automation_key" in automation_indexes
    assert "ix_outcomes_factory_key_stream_created" in outcome_indexes

    with sqlite3.connect(db_path) as con:
        version = con.execute("SELECT version_num FROM alembic_version").fetchone()
    assert version == ("061",)


def test_downgrade_removes_target_columns(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'down.db'}"
    _alembic(db_url, "upgrade", "head")
    _alembic(db_url, "downgrade", "054")

    engine = create_engine(db_url)
    inspector = inspect(engine)
    automation_columns = {c["name"] for c in inspector.get_columns("automations")}
    run_columns = {c["name"] for c in inspector.get_columns("automation_runs")}
    engine.dispose()

    assert "target_id" not in automation_columns
    assert not {"target_id", "target_name", "execution_claim"} & run_columns
