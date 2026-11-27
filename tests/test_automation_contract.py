"""Tests for the shared automation contract and its cross-repo checks.

The canonical owner is ``openhands/automation/targets.py``. The checked-in
JSON is its serialized form, and ``scripts/check_automation_contract.py``
compares each consumer checkout with it. These tests keep the export fresh and
prove the consumer checks refuse drift, using copies of the real checkout files
rather than a mock.
"""

from __future__ import annotations

import importlib.util
import json
import shutil
import sys
from pathlib import Path

import pytest

from openhands.automation.targets import automation_contract


ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "scripts" / "check_automation_contract.py"
CANVAS = ROOT.parent / "OpenHands"
ANSIBLE = ROOT.parent / "ansible-openhands"


def _checker():
    spec = importlib.util.spec_from_file_location("check_automation_contract", CHECKER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # A dataclass resolves its own module through sys.modules while it builds.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _copy(source: Path, root: Path, relative: str) -> Path:
    if not source.is_file():
        pytest.skip(f"{source} is not checked out beside this repository")
    target = root / relative
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, target)
    return target


def _canvas_copy(tmp_path: Path) -> Path:
    path = _copy(
        CANVAS / "src" / "utils" / "automation-targets.ts",
        tmp_path,
        "src/utils/automation-targets.ts",
    )
    _copy(
        CANVAS / "src" / "manifests" / "types.ts",
        tmp_path,
        "src/manifests/types.ts",
    )
    return path


def _ansible_copy(tmp_path: Path) -> Path:
    for relative in ("site.yml", "verify.yml", "group_vars/all/agent_canvas.yml"):
        _copy(ANSIBLE / relative, tmp_path, relative)
    return tmp_path / "group_vars" / "all" / "agent_canvas.yml"


def test_the_checked_in_contract_matches_its_owner():
    """A vocabulary change without an export fails here, before any consumer."""
    recorded = json.loads(
        (ROOT / "contracts" / "automation-contract.json").read_text(encoding="utf-8")
    )

    assert recorded == automation_contract()


def test_the_real_checkouts_do_not_drift():
    """Every checkout present beside this one must agree with the contract."""
    assert _checker().main(["--skip-missing"]) == 0


def test_a_canvas_kind_the_contract_does_not_name_is_refused(tmp_path):
    """An added kind in the Canvas map is reported, not accepted."""
    target = _canvas_copy(tmp_path)
    target.write_text(
        target.read_text(encoding="utf-8").replace(
            'plugin: ["plugin"]', 'plugin: ["plguin"]'
        ),
        encoding="utf-8",
    )

    errors = _checker()._check_canvas(tmp_path, automation_contract())

    assert "Canvas uses unknown kind 'plguin'" in errors


def test_a_canvas_kind_the_contract_names_but_the_map_drops_is_refused(tmp_path):
    """A removed kind in the Canvas map is reported, not accepted."""
    target = _canvas_copy(tmp_path)
    target.write_text(
        target.read_text(encoding="utf-8").replace(
            'custom: ["custom_tarball"]', 'custom: ["script"]'
        ),
        encoding="utf-8",
    )

    errors = _checker()._check_canvas(tmp_path, automation_contract())

    assert "Canvas does not offer kind 'custom_tarball'" in errors


def test_an_ansible_target_key_the_contract_does_not_name_is_refused(tmp_path):
    """An added target-entry key in the g1 registry is reported."""
    target = _ansible_copy(tmp_path)
    target.write_text(
        target.read_text(encoding="utf-8").replace(
            "  policy_id:", "  unexpected_key: probe\n  policy_id:"
        ),
        encoding="utf-8",
    )

    errors = _checker()._check_ansible(tmp_path, automation_contract())

    assert "g1 carries unknown target key 'unexpected_key'" in errors


def test_an_ansible_required_target_key_that_is_dropped_is_refused(tmp_path):
    """A removed required target-entry key in the g1 registry is reported."""
    target = _ansible_copy(tmp_path)
    text = target.read_text(encoding="utf-8")
    target.write_text(
        text.replace('  api_key: "{{ vault_agent_canvas_api_key }}"\n', ""),
        encoding="utf-8",
    )

    errors = _checker()._check_ansible(tmp_path, automation_contract())

    assert "g1 is missing required target key 'api_key'" in errors
