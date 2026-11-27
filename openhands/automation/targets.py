"""Registry of configured execution targets (``AUTOMATION_TARGETS``).

A target names one governed Agent Server an automation can run on: the run is
dispatched as a single Agent Server conversation there instead of the bash
entrypoint. The registry parses and validates the JSON array and resolves
targets for validation, dispatch and capability reporting. It never logs or
returns ``api_key``.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Final, Literal, get_args
from urllib.parse import urlparse

from fastapi import HTTPException, status

from openhands.automation.utils.tarball_validation import parse_internal_upload_id


# The kinds the registry gates on. One union names a kind, and
# ``classify_automation`` is the only place that decides one.
AutomationKind = Literal["prompt", "script", "plugin", "custom_tarball"]
AUTOMATION_KINDS: Final[tuple[AutomationKind, ...]] = get_args(AutomationKind)

# The contract revision, bumped when the vocabulary or the target-entry keys
# change. The checker compares the whole exported record, so a stale export
# fails even when the version is unchanged.
CONTRACT_VERSION: Final[int] = 1

# The kinds a conversation start runs from a preset. The rest ride one bundle,
# which the service builds from a stored upload: a custom tarball with an
# external URL is refused at dispatch.
STOCK_PRESET_KINDS: Final[tuple[AutomationKind, ...]] = ("prompt", "plugin")
BUNDLE_KINDS: Final[tuple[AutomationKind, ...]] = ("script", "custom_tarball")
# What a target entry without ``kinds`` runs.
DEFAULT_KINDS: Final[tuple[AutomationKind, ...]] = ("prompt",)

# Exactly these keys are allowed on an entry; anything else is a startup error.
TARGET_ENTRY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "id",
        "name",
        "url",
        "api_key",
        "origin",
        "capability",
        "policy_id",
        "agent_profile_id",
        "kinds",
    }
)
_REQUIRED_ENTRY_KEYS: Final[frozenset[str]] = frozenset(
    {"id", "name", "url", "api_key", "agent_profile_id"}
)
REQUIRED_TARGET_ENTRY_KEYS: Final[frozenset[str]] = _REQUIRED_ENTRY_KEYS

TARGET_FIELD: Final[str] = "target_id"
# The variable a script runner reads its automation config path from. The stock
# runner exports it, and the agent server exports the same name for a governed
# start, so one script works on either path.
CONFIG_PATH_ENV: Final[str] = "AUTOMATION_CONFIG_PATH"
CODE_TARGET_UNAVAILABLE: Final[str] = "target_unavailable"
CODE_TARGET_KIND_UNSUPPORTED: Final[str] = "target_kind_unsupported"
# A shape the target's kind gate admits but a run can never execute.
CODE_PLUGIN_VARIANTS_UNSUPPORTED: Final[str] = "plugin_variants_unsupported"
CODE_BUNDLE_SOURCE_UNSUPPORTED: Final[str] = "bundle_source_unsupported"


class TargetConfigError(ValueError):
    """``AUTOMATION_TARGETS`` is malformed; the service must not start on it."""


@dataclass(frozen=True)
class AutomationTarget:
    """One configured execution target. ``api_key`` must never be exposed."""

    id: str
    name: str
    url: str
    api_key: str
    origin: str
    capability: str | None = None
    policy_id: str | None = None
    agent_profile_id: str | None = None
    # The kinds this target runs. None means the entry omitted ``kinds`` or set
    # it to null, and runs prompts only. An empty tuple runs none.
    kinds: tuple[AutomationKind, ...] | None = None

    @property
    def allowed_kinds(self) -> tuple[AutomationKind, ...]:
        return self.kinds if self.kinds is not None else DEFAULT_KINDS


def _origin_of(url: str) -> str:
    parsed = urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}"


def parse_targets(raw: str) -> dict[str, AutomationTarget]:
    """Parse the ``AUTOMATION_TARGETS`` JSON array into targets by id.

    Unset or empty means no targets and legacy behavior is unchanged. Raises
    ``TargetConfigError`` on any malformed entry, naming the entry and key.
    """
    if not raw or not raw.strip():
        return {}
    try:
        entries = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise TargetConfigError(f"AUTOMATION_TARGETS is not valid JSON: {exc}") from exc
    if not isinstance(entries, list):
        raise TargetConfigError("AUTOMATION_TARGETS must be a JSON array")

    targets: dict[str, AutomationTarget] = {}
    for index, entry in enumerate(entries):
        where = f"AUTOMATION_TARGETS entry {index}"
        if not isinstance(entry, dict):
            raise TargetConfigError(f"{where} must be an object")
        unknown = set(entry) - TARGET_ENTRY_KEYS
        if unknown:
            raise TargetConfigError(
                f"{where}: unknown key(s) {sorted(unknown)}; "
                f"allowed keys: {sorted(TARGET_ENTRY_KEYS)}"
            )
        missing = _REQUIRED_ENTRY_KEYS - set(entry)
        if missing:
            raise TargetConfigError(f"{where}: missing key(s) {sorted(missing)}")
        for key in _REQUIRED_ENTRY_KEYS:
            if not isinstance(entry[key], str) or not entry[key].strip():
                raise TargetConfigError(f"{where}: {key} must be a non-empty string")
        try:
            agent_profile_id = (
                str(uuid.UUID(str(entry["agent_profile_id"])))
                if entry.get("agent_profile_id")
                else None
            )
        except ValueError as exc:
            raise TargetConfigError(
                f"{where}: agent_profile_id must be a UUID"
            ) from exc
        url = entry["url"].strip()
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise TargetConfigError(f"{where}: url must be an http(s) URL")
        target_id = entry["id"].strip()
        if target_id in targets:
            raise TargetConfigError(f"{where}: duplicate target id {target_id!r}")
        capability = entry.get("capability")
        if capability is not None and not isinstance(capability, str):
            raise TargetConfigError(f"{where}: capability must be a string")
        kinds = entry.get("kinds")
        if kinds is not None:
            rejected = (
                [
                    kind
                    for kind in kinds
                    if not isinstance(kind, str) or kind not in AUTOMATION_KINDS
                ]
                if isinstance(kinds, list)
                else []
            )
            if not isinstance(kinds, list) or rejected:
                raise TargetConfigError(
                    f"{where}: kinds must be a list of {list(AUTOMATION_KINDS)}; "
                    f"got {kinds!r}"
                )
            kinds = tuple(dict.fromkeys(kinds))
        targets[target_id] = AutomationTarget(
            id=target_id,
            name=entry["name"].strip(),
            url=url.rstrip("/"),
            api_key=entry["api_key"],
            origin=(entry.get("origin") or _origin_of(url)).strip(),
            capability=capability,
            policy_id=entry.get("policy_id"),
            agent_profile_id=agent_profile_id,
            kinds=kinds,
        )
    return targets


@lru_cache(maxsize=4)
def _parse_cached(raw: str) -> dict[str, AutomationTarget]:
    return parse_targets(raw)


def get_targets() -> dict[str, AutomationTarget]:
    """The configured targets, parsed from the current settings."""
    from openhands.automation.config import get_config

    return _parse_cached(get_config().service.targets)


def resolve_target(target_id: str | None) -> AutomationTarget | None:
    """The configured target named by ``target_id``, or None when unset/removed."""
    if not target_id:
        return None
    return get_targets().get(target_id)


def target_name_of(target_id: str | None) -> str | None:
    """The configured display name of a target id (never a secret)."""
    target = resolve_target(target_id)
    return target.name if target else None


def classify_automation(
    *,
    preset_metadata: dict[str, Any] | None,
    plugin_spec: dict[str, Any] | None,
    tarball_path: str | None,
    entrypoint: str | None,
) -> AutomationKind:
    """The automation's kind, decided here and nowhere else.

    ``prompt`` and ``plugin`` presets record ``preset_type``; a plugin-backed
    automation carries ``plugin_spec``. A ``script`` has template provenance: a
    tarball, an entrypoint and the ``template`` it was created with. Every other
    row falls through to ``custom_tarball``, including an upload with no
    template, a row with no tarball, and an external URL.
    """
    preset = preset_metadata or {}
    preset_type = preset.get("preset_type")
    if plugin_spec is not None or preset_type in ("plugin", "plugin_spec"):
        return "plugin"
    if preset_type == "prompt":
        return "prompt"
    if tarball_path and entrypoint and preset.get("template"):
        return "script"
    return "custom_tarball"


def plugin_preset_sources(
    preset_metadata: dict[str, Any] | None,
) -> list[dict[str, Any]]:
    """The plugin sources a plugin preset stores.

    A plugin A/B experiment stores none: only the stock runner can pick a
    variant, so an empty list means an experiment, not a plugin-less preset.
    """
    return list((preset_metadata or {}).get("plugins") or [])


def is_plugin_experiment(preset_metadata: dict[str, Any] | None) -> bool:
    """Whether a plugin preset stores no sources, so only the stock runner runs it."""
    return not plugin_preset_sources(preset_metadata)


def target_field_error(field: str, code: str, message: str) -> HTTPException:
    """The 422 field error shape every target refusal uses."""
    return HTTPException(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
        detail=[{"loc": ["body", field], "msg": message, "type": code}],
    )


def target_kind_error(target: AutomationTarget, kind: AutomationKind) -> str | None:
    """Why ``target`` does not run ``kind`` automations, or None when it does."""
    allowed = target.allowed_kinds
    if kind in allowed:
        return None
    runs = ", ".join(allowed) if allowed else "none"
    return f"Target {target.name!r} does not run {kind!r} automations; it runs {runs}."


def validate_target_selection(
    target_id: str | None,
    *,
    kind: AutomationKind,
    field: str = TARGET_FIELD,
) -> AutomationTarget | None:
    """Validate one target selection at create, update and run dispatch.

    A null target selects the deployment default and is always valid. A
    configured target must exist and allow the automation's kind, as
    ``classify_automation`` decided it. Dispatch repeats the kind check: a
    target whose ``kinds`` shrank after the automation was stored refuses its
    triggered runs too, not only a manual dispatch. There is no fallback to the
    default backend.
    """
    if not target_id:
        return None
    target = resolve_target(target_id)
    if target is None:
        raise target_field_error(
            field,
            CODE_TARGET_UNAVAILABLE,
            f"No execution target named {target_id!r} is configured.",
        )
    message = target_kind_error(target, kind)
    if message is not None:
        raise target_field_error(field, CODE_TARGET_KIND_UNSUPPORTED, message)
    return target


def automation_contract() -> dict[str, Any]:
    """The canonical automation vocabulary and target-entry keys.

    This module is the one owner. The contract is checked in as
    ``contracts/automation-contract.json`` and served by
    ``GET /v1/capabilities``, so Canvas, the SDK and the deployment compare
    against the same values instead of keeping unchecked copies.

    ``default_kinds`` is what a target without a ``kinds`` key runs, and
    ``bundle_kinds`` is the subset whose start carries a bundle. Both are
    derived here so a consumer never repeats the rule.
    """
    # Imported here: plugin_specs imports the SDK, and targets loads with the
    # service configuration before those packages need to be ready.
    from openhands.automation.plugin_specs import PLUGIN_SOURCE_KEYS

    return {
        "version": CONTRACT_VERSION,
        "kinds": list(AUTOMATION_KINDS),
        "default_kinds": list(DEFAULT_KINDS),
        "bundle_kinds": list(BUNDLE_KINDS),
        "target_entry_keys": sorted(TARGET_ENTRY_KEYS),
        "required_target_entry_keys": sorted(REQUIRED_TARGET_ENTRY_KEYS),
        "plugin_source_keys": sorted(PLUGIN_SOURCE_KEYS),
        "config_path_env": CONFIG_PATH_ENV,
    }


def validate_run_shape(
    target: AutomationTarget | None,
    *,
    kind: AutomationKind,
    plugin_spec: dict[str, Any] | None,
    preset_metadata: dict[str, Any] | None,
    tarball_path: str | None,
    field: str = TARGET_FIELD,
) -> None:
    """Refuse a shape the selected target admits by kind but can never run.

    Called at create and update, after ``validate_target_selection``. A
    governed target runs a plugin preset's stored sources and a script from a
    stored upload: an A/B experiment stores no sources, and a URL is not an
    upload. Both would otherwise fail every run with a run-time refusal, and a
    null target (the default backend) is never checked here. Dispatch keeps its
    own run-time refusals as the backstop for a row stored before this check.
    """
    if target is None:
        return
    if (
        kind == "plugin"
        and plugin_spec is None
        and is_plugin_experiment(preset_metadata)
    ):
        raise target_field_error(
            field,
            CODE_PLUGIN_VARIANTS_UNSUPPORTED,
            "A plugin A/B preset runs only on the stock runner; a governed "
            "target cannot pick a variant.",
        )
    if kind == "script" and parse_internal_upload_id(tarball_path or "") is None:
        raise target_field_error(
            field,
            CODE_BUNDLE_SOURCE_UNSUPPORTED,
            "A script automation on a governed target must carry a stored "
            "upload; this tarball is a URL the target cannot fetch.",
        )
