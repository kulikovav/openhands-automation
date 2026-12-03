"""Tests for the shared automation contract and its cross-repo checks.

The owners are ``openhands/automation/targets.py`` for the kinds, the target
entry keys and the config-path variable, and
``openhands/automation/plugin_specs.py`` for the plugin-source keys. The
checked-in JSON is their serialized form, and
``scripts/check_automation_contract.py`` compares each consumer checkout with
it.

Each parser test uses the real consumer files when the sibling checkout is
present, and a minimal synthetic shape of the same file otherwise, so every
drift check runs in single-repository CI. The synthetic shapes carry only what
a check reads: they never restate a whole source file.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import sys
from pathlib import Path

from openhands.automation.targets import automation_contract


ROOT = Path(__file__).resolve().parents[1]
CHECKER = ROOT / "scripts" / "check_automation_contract.py"


def _sibling(name: str, variable: str) -> Path:
    """A consumer checkout beside this one, overridable to prove the shapes.

    Pointing the variable at an empty directory runs every parser test against
    its synthetic shape, without renaming a real checkout.
    """
    return Path(os.environ.get(variable) or ROOT.parent / name)


CANVAS = _sibling("OpenHands", "AUTOMATION_CONTRACT_CANVAS")
SDK = _sibling("software-agent-sdk", "AUTOMATION_CONTRACT_SDK")
ANSIBLE = _sibling("ansible-openhands", "AUTOMATION_CONTRACT_ANSIBLE")

CANVAS_TARGETS = "src/utils/automation-targets.ts"
CANVAS_TYPES = "src/manifests/types.ts"
SDK_PLUGIN_TYPES = "openhands-sdk/openhands/sdk/plugin/types.py"
SDK_TS_MODEL = "clients/typescript/src/models/conversation.ts"
SDK_CLIENT_TYPES = "clients/typescript/src/models/conversation.ts"
SDK_PLUGIN_CONFIG = "openhands-agent-server/openhands/agent_server/plugin_config.py"
ANSIBLE_SITE = "site.yml"
ANSIBLE_VERIFY = "verify.yml"
ANSIBLE_GROUP_VARS = "group_vars/all/agent_canvas.yml"

# Minimal stand-ins for a sibling checkout that is absent. Each carries only the
# lines a check reads, and the same mutation anchor the real file has.
CANVAS_SHAPES = {
    CANVAS_TARGETS: """\
const CREATION_PATH_KINDS: Record<string, readonly string[]> = {
  prompt: ["prompt"],
  plugin: ["plugin"],
  custom: ["custom_tarball"],
};

export function getAutomationTargetKinds(target: { kinds?: string[] }) {
  return target.kinds ?? ["prompt"];
}
""",
    CANVAS_TYPES: """\
export interface DeploymentCapabilities {
  ready: boolean;
  automationKinds?: string[];
  defaultKinds?: string[];
  bundleKinds?: string[];
  targetEntryKeys?: string[];
}
""",
}

SDK_SHAPES = {
    SDK_PLUGIN_TYPES: """\
from pydantic import BaseModel


class PluginSource(BaseModel):
    source: str = Field(description="Plugin source")
    ref: str | None = Field(default=None)
    repo_path: str | None = Field(default=None)
    config: dict | None = Field(default=None)
""",
    SDK_CLIENT_TYPES: """\
export interface PluginSource {
  source: string;
  ref?: string | null;
  repo_path?: string | null;
  config?: Record<string, unknown> | null;
}
""",
    SDK_PLUGIN_CONFIG: """\
from typing import Final

CONFIG_PATH_ENV: Final[str] = "AUTOMATION_CONFIG_PATH"
""",
}

ANSIBLE_SHAPES = {
    ANSIBLE_SITE: """\
- hosts: all
  pre_tasks:
    - name: Check the governed automation target kinds
      ansible.builtin.assert:
        that:
          - >-
            agent_canvas_automation_target_kinds
            | difference(['prompt', 'script', 'plugin', 'custom_tarball'])
            | length == 0
""",
    ANSIBLE_VERIFY: """\
- name: Check that the automation target registry names the governed pilot
  ansible.builtin.assert:
    that:
      - verify_automation_targets.entry_keys | default([]) ==
        ['agent_profile_id', 'api_key', 'capability', 'id', 'job_api_key',
        'job_automation_ids', 'job_bundle_default', 'kinds', 'name',
        'origin', 'policy_id', 'url']
      - >-
        ['script', 'custom_tarball']
        | intersect(agent_canvas_automation_target_kinds) | length == 0
""",
    ANSIBLE_GROUP_VARS: """\
agent_canvas_automation_target_g1:
  agent_profile_id: 5177bab4-98d8-40b2-8aff-741c760c0dc0
  api_key: "{{ vault_agent_canvas_api_key }}"
  capability: governed_conversation_runtime_v1
  id: g1
  name: g1 governed
  origin: "https://g1.example"
  policy_id: governed-sandbox
  url: "https://g1.example"
""",
}


def _checker():
    spec = importlib.util.spec_from_file_location("check_automation_contract", CHECKER)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    # A dataclass resolves its own module through sys.modules while it builds.
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def _materialize(
    root: Path,
    sources: dict[str, Path],
    shapes: dict[str, str],
    *,
    real: bool,
) -> Path:
    """Write a consumer into ``root``: the real files, or the stand-in shapes.

    A mixed root would compare one real file against one stand-in, so the whole
    consumer switches together when any of its files is absent.
    """
    usable = real and all(path.is_file() for path in sources.values())
    for relative, source in sources.items():
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        if usable:
            shutil.copyfile(source, target)
        else:
            target.write_text(shapes[relative], encoding="utf-8")
    return root


def _canvas_root(root: Path, *, real: bool = True) -> Path:
    return _materialize(
        root,
        {
            CANVAS_TARGETS: CANVAS / CANVAS_TARGETS,
            CANVAS_TYPES: CANVAS / CANVAS_TYPES,
        },
        CANVAS_SHAPES,
        real=real,
    )


def _sdk_root(root: Path, *, real: bool = True) -> Path:
    return _materialize(
        root,
        {
            SDK_PLUGIN_TYPES: SDK / SDK_PLUGIN_TYPES,
            SDK_CLIENT_TYPES: SDK / SDK_CLIENT_TYPES,
            SDK_PLUGIN_CONFIG: SDK / SDK_PLUGIN_CONFIG,
        },
        SDK_SHAPES,
        real=real,
    )


def _ansible_root(root: Path, *, real: bool = True) -> Path:
    return _materialize(
        root,
        {
            ANSIBLE_SITE: ANSIBLE / ANSIBLE_SITE,
            ANSIBLE_VERIFY: ANSIBLE / ANSIBLE_VERIFY,
            ANSIBLE_GROUP_VARS: ANSIBLE / ANSIBLE_GROUP_VARS,
        },
        ANSIBLE_SHAPES,
        real=real,
    )


def _replace(path: Path, old: str, new: str) -> None:
    """Replace ``old`` in ``path``, failing on the fixture rather than the check."""
    text = path.read_text(encoding="utf-8")
    assert old in text, f"the fixture text {old!r} is absent from {path}"
    updated = text.replace(old, new)
    assert updated != text, f"replacing {old!r} in {path} changed nothing"
    path.write_text(updated, encoding="utf-8")


def test_the_checked_in_contract_matches_its_owner():
    """A vocabulary change without an export fails here, before any consumer."""
    recorded = json.loads(
        (ROOT / "contracts" / "automation-contract.json").read_text(encoding="utf-8")
    )

    assert recorded == automation_contract()


def test_the_real_checkouts_do_not_drift():
    """Every checkout present beside this one must agree with the contract.

    This is the workstation integration run: with all four checkouts present it
    compares the real files. CI has one checkout, so it skips the absent
    consumers and the synthetic-shape tests below keep every parser check
    active.
    """
    assert _checker().main(["--skip-missing"]) == 0


def test_the_stand_in_shapes_agree_with_the_contract(tmp_path):
    """The shapes used when a sibling is absent pass the checks they stand in for."""
    checker = _checker()
    contract = automation_contract()

    errors = [
        *checker._check_canvas(_canvas_root(tmp_path / "canvas", real=False), contract),
        *checker._check_sdk(_sdk_root(tmp_path / "sdk", real=False), contract),
        *checker._check_config_path_env(
            _sdk_root(tmp_path / "server", real=False), contract
        ),
        *checker._check_ansible(
            _ansible_root(tmp_path / "ansible", real=False), contract
        ),
    ]

    assert errors == []


def test_a_canvas_kind_the_contract_does_not_name_is_refused(tmp_path):
    """An added kind in the Canvas map is reported, not accepted."""
    root = _canvas_root(tmp_path)
    _replace(root / CANVAS_TARGETS, 'plugin: ["plugin"]', 'plugin: ["plguin"]')

    errors = _checker()._check_canvas(root, automation_contract())

    assert "Canvas uses unknown kind 'plguin'" in errors


def test_a_canvas_kind_the_contract_names_but_the_map_drops_is_refused(tmp_path):
    """A removed kind in the Canvas map is reported, not accepted."""
    root = _canvas_root(tmp_path)
    _replace(root / CANVAS_TARGETS, 'custom: ["custom_tarball"]', 'custom: ["script"]')

    errors = _checker()._check_canvas(root, automation_contract())

    assert "Canvas does not offer kind 'custom_tarball'" in errors


def test_a_capability_field_the_contract_serves_but_canvas_drops_is_refused(tmp_path):
    """A removed capability field in the Canvas type is reported."""
    root = _canvas_root(tmp_path)
    _replace(root / CANVAS_TYPES, "  bundleKinds?: string[];\n", "")

    errors = _checker()._check_canvas(root, automation_contract())

    assert "DeploymentCapabilities does not type bundleKinds" in errors


def test_an_sdk_plugin_source_key_the_contract_does_not_name_is_refused(tmp_path):
    """An added field on the SDK's PluginSource model is reported."""
    root = _sdk_root(tmp_path)
    _replace(
        root / SDK_PLUGIN_TYPES,
        "    config: dict",
        '    extra: str = "probe"\n    config: dict',
    )

    errors = _checker()._check_sdk(root, automation_contract())

    assert "PluginSource models unknown key 'extra'" in errors


def test_an_sdk_plugin_source_key_the_contract_names_but_the_model_drops_is_refused(
    tmp_path,
):
    """A removed field on the SDK's TypeScript PluginSource model is reported."""
    root = _sdk_root(tmp_path)
    _replace(root / SDK_CLIENT_TYPES, "  repo_path?: string | null;\n", "")

    errors = _checker()._check_sdk(root, automation_contract())

    assert "the TS PluginSource does not model 'repo_path'" in errors


def test_an_sdk_config_path_name_that_drifts_is_refused(tmp_path):
    """A renamed config-path variable in the agent server is reported."""
    root = _sdk_root(tmp_path)
    _replace(
        root / SDK_PLUGIN_CONFIG,
        'CONFIG_PATH_ENV: Final[str] = "AUTOMATION_CONFIG_PATH"',
        'CONFIG_PATH_ENV: Final[str] = "AUTOMATION_CONFIG_FILE"',
    )

    errors = _checker()._check_config_path_env(root, automation_contract())

    assert errors == [
        "the agent server exports 'AUTOMATION_CONFIG_FILE', not "
        "'AUTOMATION_CONFIG_PATH'"
    ]


def test_an_ansible_target_key_the_contract_does_not_name_is_refused(tmp_path):
    """An added target-entry key in the g1 registry is reported."""
    root = _ansible_root(tmp_path, real=False)
    _replace(
        root / ANSIBLE_GROUP_VARS,
        "  policy_id:",
        "  unexpected_key: probe\n  policy_id:",
    )

    errors = _checker()._check_ansible(root, automation_contract())

    assert "g1 carries unknown target key 'unexpected_key'" in errors


def test_an_ansible_required_target_key_that_is_dropped_is_refused(tmp_path):
    """A removed required target-entry key in the g1 registry is reported."""
    root = _ansible_root(tmp_path, real=False)
    _replace(
        root / ANSIBLE_GROUP_VARS,
        '  api_key: "{{ vault_agent_canvas_api_key }}"\n',
        "",
    )

    errors = _checker()._check_ansible(root, automation_contract())

    assert "g1 is missing required target key 'api_key'" in errors


def test_an_ansible_verify_target_key_list_that_drifts_is_refused(tmp_path):
    """An added key in verify.yml's expected entry list is reported."""
    root = _ansible_root(tmp_path, real=False)
    _replace(
        root / ANSIBLE_VERIFY,
        "'origin', 'policy_id', 'url']",
        "'origin', 'policy_id', 'url', 'unexpected_key']",
    )

    errors = _checker()._check_ansible(root, automation_contract())

    assert len(errors) == 1
    assert errors[0].startswith("verify.yml expects target keys ")
    assert "'unexpected_key'" in errors[0]


def test_an_ansible_bundle_kind_list_that_drifts_is_refused(tmp_path):
    """A removed bundle kind in verify.yml's capability gate is reported."""
    root = _ansible_root(tmp_path)
    _replace(root / ANSIBLE_VERIFY, "['script', 'custom_tarball']", "['script']")

    errors = _checker()._check_ansible(root, automation_contract())

    assert len(errors) == 1
    assert errors[0].startswith("verify.yml calls ['script'] bundle kinds, not")


def test_a_canvas_map_without_its_marker_fails_without_a_traceback(tmp_path):
    """A renamed or dropped marker is a FAIL line, not an uncaught ValueError."""
    root = _canvas_root(tmp_path)
    _replace(
        root / CANVAS_TARGETS,
        "const CREATION_PATH_KINDS",
        "const CREATION_PATH_KIND_MAP",
    )
    _replace(
        root / CANVAS_TYPES,
        "export interface DeploymentCapabilities {",
        "export interface DeploymentCapabilitiesV2 {",
    )

    errors = _checker()._check_canvas(root, automation_contract())

    assert any("CREATION_PATH_KINDS" in error for error in errors)
    assert any("DeploymentCapabilities" in error for error in errors)


def test_an_sdk_typescript_model_without_its_marker_fails_cleanly(tmp_path):
    """A renamed TS PluginSource interface is reported, not raised."""
    root = _sdk_root(tmp_path)
    _replace(
        root / SDK_TS_MODEL,
        "export interface PluginSource {",
        "export interface PluginSourceV2 {",
    )

    errors = _checker()._check_sdk(root, automation_contract())

    assert any("has no PluginSource interface" in error for error in errors)


def test_skip_missing_accepts_a_consumer_with_no_files(tmp_path):
    """An absent checkout alone is the gap the flag exists for."""
    empty = tmp_path / "empty"
    empty.mkdir()

    exit_code = _checker().main(
        [
            "--skip-missing",
            "--canvas",
            str(empty),
            "--sdk",
            str(empty),
            "--ansible",
            str(empty),
        ]
    )

    assert exit_code == 0


def test_skip_missing_refuses_a_consumer_with_a_missing_file_and_drift(tmp_path):
    """A missing file must not hide a real drift in the same consumer."""
    root = _canvas_root(tmp_path)
    (root / CANVAS_TYPES).unlink()
    _replace(root / CANVAS_TARGETS, 'plugin: ["plugin"]', 'plugin: ["plguin"]')
    empty = tmp_path / "empty"
    empty.mkdir()

    exit_code = _checker().main(
        [
            "--skip-missing",
            "--canvas",
            str(root),
            "--sdk",
            str(empty),
            "--ansible",
            str(empty),
        ]
    )

    assert exit_code == 1
