#!/usr/bin/env python3
"""Fail when a consumer of the automation contract drifts from its owner.

The owners are ``openhands/automation/targets.py`` for the kinds, the default
kinds, the bundle kinds, the `AUTOMATION_TARGETS` entry keys and the config-path
variable, and ``openhands/automation/plugin_specs.py`` for the plugin-source
keys. They are exported together to ``contracts/automation-contract.json`` and
served by ``GET /api/automation/v1/capabilities``. Each consumer keeps the
values its runtime needs (a TypeScript setup map, a typed capability report, a
typed plugin model, a play gate), so this checker reads those files and compares
them with the owners.

Run beside the checkouts, from this repository:

    uv run python scripts/check_automation_contract.py

A missing checkout is an error: set ``--skip-missing`` to accept the gap. That
flag skips a consumer only when every error it reported is a missing file, so a
missing file plus a real drift still fails. A consumer that drops a shape a
check reads is reported as a plain FAIL line, like any other drift, rather than
raising a traceback out of the checker.
``tests/test_automation_contract.py`` runs the same checks on copies of the real
checkout files, or on minimal synthetic shapes when a checkout is absent. Three
checks prove both an added and a removed value refused: the Canvas kind map, the
SDK plugin-source model and the Ansible target-entry keys. The rest prove the
single drift each targets.
"""

from __future__ import annotations

import argparse
import ast
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path

from openhands.automation.targets import automation_contract


REPO = Path(__file__).resolve().parents[1]
CONTRACT_PATH = REPO / "contracts" / "automation-contract.json"

# The setup UI has no creation path for a script automation. Every other kind
# must appear in the Canvas map.
KINDS_NOT_CREATED_BY_SETUP = frozenset({"script"})


@dataclass
class Check:
    name: str
    errors: list[str]


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def _quoted(text: str) -> set[str]:
    return set(re.findall(r'"([^"]+)"', text))


def _block_after(text: str, marker: str, terminator: str) -> str | None:
    """The text from ``marker`` to the next ``terminator``, or None.

    A consumer can drop or rename the shape a check reads. Returning None lets
    the caller report that as a plain failure; ``str.index`` would raise a
    traceback out of a checker whose contract is a readable FAIL line.
    """
    start = text.find(marker)
    if start < 0:
        return None
    end = text.find(terminator, start)
    return None if end < 0 else text[start:end]


def _snake_to_camel(key: str) -> str:
    head, *tail = key.split("_")
    return head + "".join(part.title() for part in tail)


def _check_canvas(root: Path, contract: dict) -> list[str]:
    """Canvas maps its creation paths to kinds and types the capability report."""
    path = root / "src" / "utils" / "automation-targets.ts"
    if not path.is_file():
        return [f"missing {path}"]
    text = _read(path)
    errors: list[str] = []
    used: set[str] = set()
    block = _block_after(text, "const CREATION_PATH_KINDS", "};")
    if block is None:
        errors.append(f"{path} has no CREATION_PATH_KINDS block")
    else:
        used = _quoted(block)
        errors.extend(
            f"Canvas uses unknown kind {kind!r}"
            for kind in sorted(used - set(contract["kinds"]))
        )
        missing = set(contract["kinds"]) - used - KINDS_NOT_CREATED_BY_SETUP
        errors.extend(
            f"Canvas does not offer kind {kind!r}" for kind in sorted(missing)
        )

    fallback = re.search(r"target\.kinds \?\? \[([^\]]*)\]", text)
    if fallback is None:
        errors.append("Canvas has no default-kind fallback")
    else:
        default = sorted(_quoted(fallback.group(1)))
        if default != sorted(contract["default_kinds"]):
            errors.append(
                f"Canvas defaults to {default}, not {sorted(contract['default_kinds'])}"
            )

    types = root / "src" / "manifests" / "types.ts"
    if not types.is_file():
        errors.append(f"missing {types}")
        return errors
    interface = _read(types)
    block = _block_after(interface, "export interface DeploymentCapabilities {", "\n}")
    if block is None:
        errors.append(f"{types} has no DeploymentCapabilities interface")
        return errors
    served = (
        "automation_kinds",
        "default_kinds",
        "bundle_kinds",
        "target_entry_keys",
    )
    errors.extend(
        f"DeploymentCapabilities does not type {_snake_to_camel(key)}"
        for key in served
        if not re.search(rf"^  {_snake_to_camel(key)}\??:", block, re.MULTILINE)
    )
    return errors


def _check_config_path_env(root: Path, contract: dict) -> list[str]:
    """The agent server names the locator the contract publishes.

    The server exports this variable only for a governed start whose plugin
    config is non-empty: it writes one per-conversation copy and names that
    copy. The name itself is what the contract pins.
    """
    path = (
        root
        / "openhands-agent-server"
        / "openhands"
        / "agent_server"
        / "plugin_config.py"
    )
    if not path.is_file():
        return [f"missing {path}"]
    match = re.search(
        r'^CONFIG_PATH_ENV: Final\[str\] = "([^"]+)"', _read(path), re.MULTILINE
    )
    if match is None:
        return [f"{path} has no CONFIG_PATH_ENV constant"]
    if match.group(1) != contract["config_path_env"]:
        return [
            f"the agent server exports {match.group(1)!r}, not "
            f"{contract['config_path_env']!r}"
        ]
    return []


def _check_sdk(root: Path, contract: dict) -> list[str]:
    """The SDK owns the plugin-source model, in Python and in its TS client."""
    errors: list[str] = []
    expected = set(contract["plugin_source_keys"])

    python_model = root / "openhands-sdk" / "openhands" / "sdk" / "plugin" / "types.py"
    if not python_model.is_file():
        errors.append(f"missing {python_model}")
    else:
        try:
            tree = ast.parse(_read(python_model))
        except SyntaxError as exc:
            return [*errors, f"{python_model} is not valid Python: {exc.msg}"]
        fields = set()
        for node in tree.body:
            if not (isinstance(node, ast.ClassDef) and node.name == "PluginSource"):
                continue
            fields = {
                child.target.id
                for child in node.body
                if isinstance(child, ast.AnnAssign)
                and isinstance(child.target, ast.Name)
            }
            break
        if not fields:
            errors.append(f"{python_model} has no PluginSource model")
        errors.extend(
            f"PluginSource models unknown key {key!r}"
            for key in sorted(fields - expected)
        )
        errors.extend(
            f"PluginSource does not model {key!r}" for key in sorted(expected - fields)
        )

    typescript_model = (
        root / "clients" / "typescript" / "src" / "models" / "conversation.ts"
    )
    if not typescript_model.is_file():
        errors.append(f"missing {typescript_model}")
    else:
        text = _read(typescript_model)
        block = _block_after(text, "export interface PluginSource {", "}")
        if block is None:
            errors.append(f"{typescript_model} has no PluginSource interface")
        else:
            keys = set(re.findall(r"^  ([a-z_]+)\??:", block, re.MULTILINE))
            errors.extend(
                f"the TS PluginSource models unknown key {key!r}"
                for key in sorted(keys - expected)
            )
            errors.extend(
                f"the TS PluginSource does not model {key!r}"
                for key in sorted(expected - keys)
            )
    return errors


def _check_ansible(root: Path, contract: dict) -> list[str]:
    """The play gates the operator list and renders one registry entry."""
    errors: list[str] = []
    site = root / "site.yml"
    if not site.is_file():
        return [f"missing {site}"]
    match = re.search(r"difference\(\[([^\]]*)\]\)", _read(site))
    if match is None:
        errors.append("site.yml has no kinds gate")
    else:
        gate = sorted(re.findall(r"'([^']+)'", match.group(1)))
        if gate != sorted(contract["kinds"]):
            errors.append(f"site.yml allows {gate}, not {sorted(contract['kinds'])}")

    group_vars = root / "group_vars" / "all" / "agent_canvas.yml"
    if not group_vars.is_file():
        errors.append(f"missing {group_vars}")
    else:
        text = _read(group_vars)
        blocks = re.findall(
            r"^agent_canvas_automation_target_(\w+):\n((?:  .*\n)+)", text, re.MULTILINE
        )
        if not blocks:
            errors.append("group_vars has no governed target entry")
        for name, block in blocks:
            keys = set(re.findall(r"^  ([a-z_]+):", block, re.MULTILINE))
            errors.extend(
                f"{name} carries unknown target key {key!r}"
                for key in sorted(keys - set(contract["target_entry_keys"]))
            )
            errors.extend(
                f"{name} is missing required target key {key!r}"
                for key in contract["required_target_entry_keys"]
                if key not in keys
            )

    verify = root / "verify.yml"
    if not verify.is_file():
        errors.append(f"missing {verify}")
    else:
        text = _read(verify)
        keys_match = re.search(r"entry_keys \| default\(\[\]\) ==\s*\[([^\]]*)\]", text)
        registry_keys_checked = (
            "(agent_canvas_automation_targets[0].keys() | sort)" in text
        )
        if keys_match is None and not registry_keys_checked:
            errors.append("verify.yml has no target-entry key list")
        elif keys_match is not None:
            expected = sorted(re.findall(r"'([a-z_]+)'", keys_match.group(1)))
            if expected != sorted(contract["target_entry_keys"]):
                errors.append(
                    "verify.yml expects target keys "
                    f"{expected}, not {sorted(contract['target_entry_keys'])}"
                )

        bundle_match = re.search(
            r"\[([^\]]*)\]\s*\n\s*\| intersect\(agent_canvas_automation_target_kinds\)",
            text,
        )
        if bundle_match is None:
            errors.append("verify.yml has no bundle-kind capability gate")
        else:
            bundle = sorted(re.findall(r"'([^']+)'", bundle_match.group(1)))
            if bundle != sorted(contract["bundle_kinds"]):
                errors.append(
                    f"verify.yml calls {bundle} bundle kinds, not "
                    f"{sorted(contract['bundle_kinds'])}"
                )
    return errors


def _check_contract_file(contract: dict) -> list[str]:
    if not CONTRACT_PATH.is_file():
        return [f"missing {CONTRACT_PATH}; run scripts/export_automation_contract.py"]
    try:
        recorded = json.loads(_read(CONTRACT_PATH))
    except json.JSONDecodeError as exc:
        return [f"{CONTRACT_PATH} is not valid JSON: {exc.msg}"]
    if recorded != contract:
        return [f"{CONTRACT_PATH} is stale; run scripts/export_automation_contract.py"]
    return []


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPO.parent)
    parser.add_argument("--canvas", type=Path)
    parser.add_argument("--sdk", type=Path)
    parser.add_argument("--ansible", type=Path)
    parser.add_argument("--skip-missing", action="store_true")
    args = parser.parse_args(argv)

    contract = automation_contract()
    canvas = args.canvas or args.root / "OpenHands"
    sdk = args.sdk or args.root / "software-agent-sdk"
    ansible = args.ansible or args.root / "ansible-openhands"
    checks = [
        Check("contract file", _check_contract_file(contract)),
        Check("canvas", _check_canvas(canvas, contract)),
        Check("sdk", _check_sdk(sdk, contract)),
        Check("ansible", _check_ansible(ansible, contract)),
        Check("server", _check_config_path_env(sdk, contract)),
    ]

    failed = False
    for check in checks:
        errors = check.errors
        # A skip is accepted only when the check found nothing but absent
        # files. A missing file plus a real drift must still fail.
        if (
            errors
            and args.skip_missing
            and all(error.startswith("missing ") for error in errors)
        ):
            print(f"skip {check.name}: {errors[0]}")
            continue
        if errors:
            failed = True
            print(f"FAIL {check.name}")
            for error in errors:
                print(f"  {error}")
        else:
            print(f"ok   {check.name}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
