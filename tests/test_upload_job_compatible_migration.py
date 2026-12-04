"""Migration 048: job compatibility on stored uploads is declared, not assumed.

An upload already used by a completed job run is backfilled as compatible, so
the live bundles keep working. Every other upload stays false.
"""

import os
import sqlite3
import subprocess
import uuid

from sqlalchemy import create_engine, inspect


PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _alembic(db_url: str, *args: str) -> str:
    env = os.environ.copy()
    env["AUTOMATION_DB_URL"] = db_url
    result = subprocess.run(
        ["uv", "run", "alembic", *args],
        env=env,
        capture_output=True,
        text=True,
        cwd=PROJECT_ROOT,
    )
    assert result.returncode == 0, f"alembic {args} failed: {result.stderr}"
    return result.stdout + result.stderr


def _insert_bundle(
    connection: sqlite3.Connection,
    *,
    execution_mode: str | None,
    run_status: str,
) -> str:
    """One automation over one upload, with one run on the given route."""
    upload_id = uuid.uuid4()
    automation_id = uuid.uuid4()
    connection.execute(
        "INSERT INTO tarball_uploads (id, user_id, org_id, name, status,"
        " storage_path) VALUES (?,?,?,?,?,?)",
        (
            upload_id.hex,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            "bundle",
            "COMPLETED",
            f"uploads/{upload_id}.tar.gz",
        ),
    )
    connection.execute(
        "INSERT INTO automations (id, user_id, created_by_user_id, org_id, name,"
        " trigger, tarball_path, entrypoint, enabled)"
        " VALUES (?,?,?,?,?,?,?,?,1)",
        (
            automation_id.hex,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            uuid.uuid4().hex,
            "job bundle",
            "{}",
            f"oh-internal://uploads/{upload_id}",
            "python main.py",
        ),
    )
    connection.execute(
        "INSERT INTO automation_runs (id, automation_id, status, trigger_source,"
        " execution_mode) VALUES (?,?,?,?,?)",
        (
            uuid.uuid4().hex,
            automation_id.hex,
            run_status,
            "manual",
            execution_mode,
        ),
    )
    return upload_id.hex


def test_completed_job_runs_backfill_their_upload_as_compatible(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'job-compatible.db'}"
    _alembic(db_url, "upgrade", "047")

    with sqlite3.connect(tmp_path / "job-compatible.db") as connection:
        completed_job = _insert_bundle(
            connection, execution_mode="job", run_status="COMPLETED"
        )
        conversation = _insert_bundle(
            connection, execution_mode=None, run_status="COMPLETED"
        )
        failed_job = _insert_bundle(
            connection, execution_mode="job", run_status="FAILED"
        )

    _alembic(db_url, "upgrade", "head")

    engine = create_engine(db_url)
    job_compatible = {
        column["name"]: column
        for column in inspect(engine).get_columns("tarball_uploads")
    }["job_compatible"]
    engine.dispose()
    assert job_compatible["nullable"] is False

    with sqlite3.connect(tmp_path / "job-compatible.db") as connection:
        flags = dict(
            connection.execute(
                "SELECT id, job_compatible FROM tarball_uploads"
            ).fetchall()
        )

    assert flags[completed_job] == 1
    assert flags[conversation] == 0
    assert flags[failed_job] == 0


def test_downgrade_removes_the_declaration(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'job-compatible-down.db'}"
    _alembic(db_url, "upgrade", "head")
    _alembic(db_url, "downgrade", "047")

    engine = create_engine(db_url)
    columns = {c["name"] for c in inspect(engine).get_columns("tarball_uploads")}
    engine.dispose()

    assert "job_compatible" not in columns
