"""Execution targets: registry parsing, validation, capabilities, run snapshot."""

import json
import uuid

import pytest
from httpx import AsyncClient

from openhands.automation.config import clear_config_cache
from openhands.automation.models import TarballUpload, UploadStatus
from openhands.automation.targets import (
    TargetConfigError,
    classify_automation,
    parse_targets,
)
from openhands.automation.utils.tarball_validation import build_internal_url


pytestmark = pytest.mark.usefixtures("local_file_store")

BASE = "/api/automation/v1"
TARGET_ID = "governed-1"
TARGET_NAME = "Governed Sandbox"
TARGET_SECRET = "sk-target-secret-do-not-leak"
TEST_USER_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
TEST_ORG_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")
TARGET_ENTRY = {
    "id": TARGET_ID,
    "name": TARGET_NAME,
    "url": "https://governed.example:8443",
    "api_key": TARGET_SECRET,
    "agent_profile_id": "0a1b2c3d-0000-4000-8000-000000000042",
}


@pytest.fixture(autouse=True)
def reset_config_cache():
    """Configuration is cached, so each test reads it fresh and leaves it clean."""
    clear_config_cache()
    yield
    clear_config_cache()


@pytest.fixture
def targets_env(monkeypatch):
    """One configured target, and nothing else, for the test."""
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([{**TARGET_ENTRY}]))
    clear_config_cache()
    yield
    clear_config_cache()


@pytest.fixture
def ready_deployment(monkeypatch):
    """A deployment that can accept work, so capabilities report targets."""
    monkeypatch.setenv("AUTOMATION_SERVICE_KEY", "service-key")
    clear_config_cache()


def _raw_body(name: str, **extra) -> dict:
    return {
        "name": name,
        "entrypoint": "python main.py",
        "tarball_path": "https://example.com/automation.tar.gz",
        "trigger": {"type": "cron", "schedule": "0 9 * * 1", "timezone": "UTC"},
        **extra,
    }


def _prompt_body(name: str, **extra) -> dict:
    return {
        "name": name,
        "prompt": "Review open pull requests.",
        "trigger": {"type": "cron", "schedule": "0 9 * * 1", "timezone": "UTC"},
        **extra,
    }


def _ab_variant_body(name: str, **extra) -> dict:
    """A plugin A/B preset: two variants and no stored sources of its own."""
    return {
        **_prompt_body(name, **extra),
        "experiment_id": "ab-test",
        "variants": [
            {
                "name": "control",
                "weight": 50,
                "plugins": [{"source": "github:owner/repo", "ref": "v1"}],
            },
            {
                "name": "treatment",
                "weight": 50,
                "plugins": [{"source": "github:owner/repo", "ref": "v2"}],
            },
        ],
    }


async def _store_upload(session_factory) -> str:
    """Record one completed internal upload the test caller owns."""
    upload_id = uuid.uuid4()
    async with session_factory() as session:
        session.add(
            TarballUpload(
                id=upload_id,
                user_id=TEST_USER_ID,
                org_id=TEST_ORG_ID,
                name="bundle",
                status=UploadStatus.COMPLETED,
                storage_path=f"uploads/{upload_id}.tar.gz",
            )
        )
        await session.commit()
    return build_internal_url(upload_id)


def _error_codes(response) -> list[tuple[str | None, str]]:
    detail = response.json()["detail"]
    return [(item["loc"][-1], item["type"]) for item in detail]


def _configure_kinds(monkeypatch, kinds: list[str] | None) -> None:
    """Point AUTOMATION_TARGETS at one target with these kinds."""
    entry = {**TARGET_ENTRY}
    if kinds is not None:
        entry["kinds"] = kinds
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([entry]))
    clear_config_cache()


# --- Kind classification ---


def test_classify_prompt_preset():
    assert (
        classify_automation(
            preset_metadata={"preset_type": "prompt"},
            plugin_spec=None,
            tarball_path=None,
            entrypoint=None,
        )
        == "prompt"
    )


def test_classify_plugin_preset_and_plugin_spec():
    assert (
        classify_automation(
            preset_metadata={"preset_type": "plugin"},
            plugin_spec=None,
            tarball_path=None,
            entrypoint=None,
        )
        == "plugin"
    )
    assert (
        classify_automation(
            preset_metadata={"preset_type": "plugin_spec"},
            plugin_spec={"plugin": {}},
            tarball_path="plugin-spec://runtime",
            entrypoint=None,
        )
        == "plugin"
    )


def test_classify_script_bundle_from_template_provenance():
    preset = {"template": {"id": "github-pr-reviewer", "version": "1.0.0"}}
    assert (
        classify_automation(
            preset_metadata=preset,
            plugin_spec=None,
            tarball_path="oh-internal://uploads/x",
            entrypoint="python3 main.py",
        )
        == "script"
    )


def test_classify_external_url_is_a_custom_tarball():
    assert (
        classify_automation(
            preset_metadata=None,
            plugin_spec=None,
            tarball_path="https://example.com/bundle.tar.gz",
            entrypoint="bash run.sh",
        )
        == "custom_tarball"
    )


# --- Registry parsing ---


def test_unset_or_empty_targets_means_no_targets():
    assert parse_targets("") == {}
    assert parse_targets("   ") == {}
    assert parse_targets("[]") == {}


def test_origin_defaults_to_the_url_origin():
    [target] = parse_targets(json.dumps([TARGET_ENTRY])).values()
    assert target.origin == "https://governed.example:8443"


def test_explicit_origin_is_kept():
    entry = {**TARGET_ENTRY, "origin": "https://public.example", "capability": "c1"}
    [target] = parse_targets(json.dumps([entry])).values()
    assert target.origin == "https://public.example"
    assert target.capability == "c1"


def test_absent_kinds_defaults_to_prompt():
    [target] = parse_targets(json.dumps([TARGET_ENTRY])).values()
    assert target.kinds is None
    assert target.allowed_kinds == ("prompt",)


def test_explicit_kinds_are_kept():
    entry = {**TARGET_ENTRY, "kinds": ["plugin", "prompt", "plugin"]}
    [target] = parse_targets(json.dumps([entry])).values()
    assert target.allowed_kinds == ("plugin", "prompt")


def test_empty_kinds_runs_no_automation():
    [target] = parse_targets(json.dumps([{**TARGET_ENTRY, "kinds": []}])).values()
    assert target.allowed_kinds == ()


def test_unknown_kind_is_rejected_by_name():
    with pytest.raises(TargetConfigError, match="kinds must be a list.*host_bash"):
        parse_targets(json.dumps([{**TARGET_ENTRY, "kinds": ["prompt", "host_bash"]}]))


def test_kinds_must_be_a_list():
    with pytest.raises(TargetConfigError, match="kinds must be a list"):
        parse_targets(json.dumps([{**TARGET_ENTRY, "kinds": "prompt"}]))


def test_unknown_entry_key_is_rejected_by_name():
    with pytest.raises(TargetConfigError, match="unknown key.*'bogus'"):
        parse_targets(json.dumps([{**TARGET_ENTRY, "bogus": 1}]))


def test_unknown_entry_key_fails_startup(monkeypatch):
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([{**TARGET_ENTRY, "bogus": 1}]))
    clear_config_cache()
    from openhands.automation.config import get_config

    with pytest.raises(ValueError, match="unknown key"):
        get_config().service


def test_missing_required_key_is_rejected():
    with pytest.raises(TargetConfigError, match="missing key"):
        parse_targets(json.dumps([{"id": "x", "name": "x"}]))


def test_agent_profile_id_is_optional():
    entry = {
        key: value for key, value in TARGET_ENTRY.items() if key != "agent_profile_id"
    }

    target = parse_targets(json.dumps([entry]))[TARGET_ID]

    assert target.agent_profile_id is None


def test_job_mode_entry_keeps_its_separate_key_and_ids():
    automation_id = str(uuid.uuid4())
    target = parse_targets(
        json.dumps(
            [
                {
                    **TARGET_ENTRY,
                    "job_api_key": "sk-job-secret",
                    "job_automation_ids": [automation_id, automation_id.upper()],
                }
            ]
        )
    )[TARGET_ID]
    assert target.job_api_key == "sk-job-secret"
    assert target.job_automation_ids == frozenset({automation_id})
    assert target.is_job_automation(automation_id)


def test_job_mode_requires_a_key_for_a_non_empty_opt_in():
    with pytest.raises(TargetConfigError, match="job_api_key is required"):
        parse_targets(
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "job_automation_ids": [str(uuid.uuid4())],
                    }
                ]
            )
        )


def test_job_mode_never_reuses_the_session_key():
    with pytest.raises(TargetConfigError, match="must differ from api_key"):
        parse_targets(
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "job_api_key": TARGET_SECRET,
                        "job_automation_ids": [str(uuid.uuid4())],
                    }
                ]
            )
        )


def test_drain_keeps_the_job_key_with_no_opted_in_ids():
    target = parse_targets(
        json.dumps(
            [{**TARGET_ENTRY, "job_api_key": "sk-job-secret", "job_automation_ids": []}]
        )
    )[TARGET_ID]
    assert target.job_automation_ids == frozenset()
    assert target.job_api_key == "sk-job-secret"


def test_an_unrendered_empty_job_key_is_absent():
    """The deployment always renders job_api_key, defaulting to an empty string."""
    target = parse_targets(
        json.dumps([{**TARGET_ENTRY, "job_api_key": "", "job_automation_ids": []}])
    )[TARGET_ID]
    assert target.job_api_key is None
    assert target.job_automation_ids == frozenset()


def test_an_empty_job_key_is_refused_when_ids_are_opted_in():
    with pytest.raises(TargetConfigError, match="job_api_key is required"):
        parse_targets(
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "job_api_key": "",
                        "job_automation_ids": [str(uuid.uuid4())],
                    }
                ]
            )
        )


def test_job_automation_ids_must_be_uuids():
    with pytest.raises(TargetConfigError, match="must be UUIDs"):
        parse_targets(
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "job_api_key": "sk-job-secret",
                        "job_automation_ids": ["not-a-uuid"],
                    }
                ]
            )
        )


# --- Capabilities ---


class TestCapabilities:
    async def test_targets_list_and_feature_without_secrets(
        self, async_client, ready_deployment, targets_env
    ):
        response = await async_client.get(f"{BASE}/capabilities")
        assert response.status_code == 200
        body = response.json()
        assert body["targets"] == [
            {
                "id": TARGET_ID,
                "name": TARGET_NAME,
                "origin": "https://governed.example:8443",
                "kinds": ["prompt"],
            }
        ]
        assert "governedTargets" in body["features"]
        assert TARGET_SECRET not in response.text

    async def test_capabilities_reports_the_configured_kinds(
        self, async_client, ready_deployment, targets_env, monkeypatch
    ):
        _configure_kinds(monkeypatch, ["prompt", "script", "custom_tarball"])
        response = await async_client.get(f"{BASE}/capabilities")
        [target] = response.json()["targets"]
        assert target["kinds"] == ["prompt", "script", "custom_tarball"]

    async def test_no_targets_means_no_feature(
        self, async_client, ready_deployment, monkeypatch
    ):
        monkeypatch.delenv("AUTOMATION_TARGETS", raising=False)
        clear_config_cache()
        response = await async_client.get(f"{BASE}/capabilities")
        body = response.json()
        assert body["targets"] == []
        assert "governedTargets" not in body["features"]


# --- Create and update validation ---


class TestCreateValidation:
    async def test_null_target_create_keeps_default_behavior(
        self, async_client, targets_env
    ):
        response = await async_client.post(f"{BASE}", json=_raw_body("Legacy"))
        assert response.status_code == 201
        body = response.json()
        assert body["target_id"] is None
        assert body["target_name"] is None

    async def test_custom_tarball_automation_on_target_refused_at_create(
        self, async_client, targets_env
    ):
        response = await async_client.post(
            f"{BASE}", json=_raw_body("Upload", target_id=TARGET_ID)
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]
        message = response.json()["detail"][0]["msg"]
        assert "'custom_tarball'" in message
        assert "prompt" in message

    async def test_script_automation_on_target_refused_at_create(
        self, async_client, targets_env
    ):
        response = await async_client.post(
            f"{BASE}",
            json=_raw_body(
                "Script",
                target_id=TARGET_ID,
                template={"id": "bundle", "version": "1.0.0"},
            ),
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]
        assert "'script'" in response.json()["detail"][0]["msg"]

    async def test_unknown_target_refused_at_create(self, async_client, targets_env):
        response = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id="nope")
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_unavailable")]

    async def test_plugin_automation_on_target_refused_at_create(
        self, async_client, targets_env
    ):
        response = await async_client.post(
            f"{BASE}/preset/plugin",
            json={
                **_prompt_body("Plugin", target_id=TARGET_ID),
                "plugins": [{"source": "github:owner/repo"}],
            },
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]
        assert "'plugin'" in response.json()["detail"][0]["msg"]

    async def test_a_target_runs_each_kind_it_lists(
        self, async_client, async_session_factory, targets_env, monkeypatch
    ):
        _configure_kinds(monkeypatch, ["script", "custom_tarball", "plugin"])
        script = await async_client.post(
            f"{BASE}",
            json=_raw_body(
                "Script",
                target_id=TARGET_ID,
                template={"id": "bundle", "version": "1.0.0"},
                tarball_path=await _store_upload(async_session_factory),
            ),
        )
        assert script.status_code == 201, script.text
        upload = await async_client.post(
            f"{BASE}", json=_raw_body("Upload", target_id=TARGET_ID)
        )
        assert upload.status_code == 201, upload.text
        plugin = await async_client.post(
            f"{BASE}/preset/plugin",
            json={
                **_prompt_body("Plugin", target_id=TARGET_ID),
                "plugins": [{"source": "github:owner/repo"}],
            },
        )
        assert plugin.status_code == 201, plugin.text

    async def test_an_incompatible_upload_keeps_the_conversation_route(
        self, async_client, async_session_factory, targets_env, monkeypatch
    ):
        """The group default does not override the upload's declaration."""
        monkeypatch.setenv(
            "AUTOMATION_TARGETS",
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "kinds": ["script"],
                        "job_api_key": "sk-job-secret",
                        "job_bundle_default": True,
                    }
                ]
            ),
        )
        clear_config_cache()
        response = await async_client.post(
            f"{BASE}",
            json=_raw_body(
                "Script",
                target_id=TARGET_ID,
                template={"id": "bundle", "version": "1.0.0"},
                tarball_path=await _store_upload(async_session_factory),
            ),
        )
        assert response.status_code == 201, response.text
        assert response.json()["target_id"] == TARGET_ID

    async def test_an_explicitly_enrolled_incompatible_upload_is_refused_at_update(
        self, async_client, async_session_factory, targets_env, monkeypatch
    ):
        """An explicit opt-in that cannot run fails at setup, not at run time."""
        created = await async_client.post(
            f"{BASE}",
            json=_raw_body(
                "Script",
                template={"id": "bundle", "version": "1.0.0"},
                tarball_path=await _store_upload(async_session_factory),
            ),
        )
        assert created.status_code == 201, created.text
        automation = created.json()

        monkeypatch.setenv(
            "AUTOMATION_TARGETS",
            json.dumps(
                [
                    {
                        **TARGET_ENTRY,
                        "kinds": ["script"],
                        "job_api_key": "sk-job-secret",
                        "job_automation_ids": [automation["id"]],
                    }
                ]
            ),
        )
        clear_config_cache()
        response = await async_client.patch(
            f"{BASE}/{automation['id']}", json={"target_id": TARGET_ID}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "bundle_job_incompatible")]

    async def test_prompt_refused_when_the_target_lists_only_plugin(
        self, async_client, targets_env, monkeypatch
    ):
        _configure_kinds(monkeypatch, ["plugin"])
        response = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]

    async def test_empty_kinds_refuses_every_kind_at_create(
        self, async_client, targets_env, monkeypatch
    ):
        _configure_kinds(monkeypatch, [])
        response = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]
        message = response.json()["detail"][0]["msg"]
        assert TARGET_NAME in message
        assert "'prompt'" in message

    async def test_prompt_preset_on_target_accepted_at_create(
        self, async_client, targets_env
    ):
        response = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        assert response.status_code == 201, response.text
        body = response.json()
        assert body["target_id"] == TARGET_ID
        assert body["target_name"] == TARGET_NAME
        assert TARGET_SECRET not in response.text

    async def test_the_same_template_on_another_target_is_a_second_install(
        self, async_client, targets_env
    ):
        """One template, two targets, is two automations.

        The target decides the available kinds and where a conversation lives,
        so returning the default backend's install would discard the caller's
        choice. A repeat enable on the same target is still one automation.
        """
        template = {"id": "gitlab-mr-reviewer", "version": "1.2.0"}
        local = await async_client.post(
            f"{BASE}/preset/prompt",
            json=_prompt_body("Local reviewer", template=template),
        )
        assert local.status_code == 201, local.text

        governed = await async_client.post(
            f"{BASE}/preset/prompt",
            json=_prompt_body(
                "Governed reviewer", template=template, target_id=TARGET_ID
            ),
        )
        assert governed.status_code == 201, governed.text
        assert governed.json()["id"] != local.json()["id"]
        assert governed.json()["target_id"] == TARGET_ID

        repeat = await async_client.post(
            f"{BASE}/preset/prompt",
            json=_prompt_body(
                "Governed reviewer", template=template, target_id=TARGET_ID
            ),
        )
        assert repeat.status_code == 200
        assert repeat.json()["id"] == governed.json()["id"]

    async def test_a_plugin_ab_preset_on_a_target_is_refused_at_create(
        self, async_client, targets_env, monkeypatch
    ):
        """The A/B row stores no plugin sources, so a governed run can never
        pick a variant; it is refused here instead of failing every run."""
        _configure_kinds(monkeypatch, ["plugin"])
        response = await async_client.post(
            f"{BASE}/preset/plugin",
            json=_ab_variant_body("A/B plugin", target_id=TARGET_ID),
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "plugin_variants_unsupported")]

    async def test_an_external_url_template_script_on_a_target_is_refused_at_create(
        self, async_client, targets_env, monkeypatch
    ):
        """A script bundle must be a stored upload; a URL is never fetched by a
        governed target, so the row would fail every run."""
        _configure_kinds(monkeypatch, ["script"])
        response = await async_client.post(
            f"{BASE}",
            json=_raw_body(
                "Script",
                target_id=TARGET_ID,
                template={"id": "bundle", "version": "1.0.0"},
            ),
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "bundle_source_unsupported")]


class TestUpdateValidation:
    async def _create_raw(self, client: AsyncClient, name: str = "Script") -> dict:
        response = await client.post(f"{BASE}", json=_raw_body(name))
        assert response.status_code == 201, response.text
        return response.json()

    async def test_target_on_custom_tarball_automation_refused_at_update(
        self, async_client, targets_env
    ):
        auto = await self._create_raw(async_client)
        response = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": TARGET_ID}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_kind_unsupported")]

    async def test_custom_tarball_accepted_when_the_target_lists_it(
        self, async_client, targets_env, monkeypatch
    ):
        auto = await self._create_raw(async_client)
        _configure_kinds(monkeypatch, ["custom_tarball"])
        response = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": TARGET_ID}
        )
        assert response.status_code == 200, response.text
        assert response.json()["target_id"] == TARGET_ID

    async def test_a_plugin_ab_preset_refused_when_an_update_adds_a_target(
        self, async_client, targets_env, monkeypatch
    ):
        """An A/B preset created on the default backend cannot move to a target."""
        created = await async_client.post(
            f"{BASE}/preset/plugin", json=_ab_variant_body("A/B plugin")
        )
        assert created.status_code == 201, created.text
        _configure_kinds(monkeypatch, ["plugin"])
        response = await async_client.patch(
            f"{BASE}/{created.json()['id']}", json={"target_id": TARGET_ID}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "plugin_variants_unsupported")]

    async def test_an_external_url_template_script_refused_when_an_update_adds_a_target(
        self, async_client, targets_env, monkeypatch
    ):
        """A template script with a URL tarball cannot move to a target."""
        created = await async_client.post(
            f"{BASE}",
            json=_raw_body("Script", template={"id": "bundle", "version": "1.0.0"}),
        )
        assert created.status_code == 201, created.text
        _configure_kinds(monkeypatch, ["script"])
        response = await async_client.patch(
            f"{BASE}/{created.json()['id']}", json={"target_id": TARGET_ID}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "bundle_source_unsupported")]

    async def test_unknown_target_refused_at_update(self, async_client, targets_env):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        response = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": "gone"}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_unavailable")]

    async def test_live_run_target_change_refused(
        self, async_client, targets_env, monkeypatch
    ):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        dispatched = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        assert dispatched.status_code == 201, dispatched.text

        monkeypatch.setenv(
            "AUTOMATION_TARGETS",
            json.dumps([{**TARGET_ENTRY, "id": "governed-2", "name": "Second"}]),
        )
        clear_config_cache()
        refused = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": "governed-2"}
        )
        assert refused.status_code == 409

        run_id = dispatched.json()["id"]
        cancelled = await async_client.post(f"{BASE}/runs/{run_id}/cancel")
        assert cancelled.status_code == 200
        changed = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": "governed-2"}
        )
        assert changed.status_code == 200, changed.text

    async def test_run_keeps_its_target_snapshot(
        self, async_client, targets_env, monkeypatch
    ):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        dispatched = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        run = dispatched.json()
        assert run["target_id"] == TARGET_ID
        assert run["target_name"] == TARGET_NAME

        # End the run, then move the automation to another target: the run
        # keeps the snapshot it was created with.
        await async_client.post(f"{BASE}/runs/{run['id']}/cancel")
        monkeypatch.setenv(
            "AUTOMATION_TARGETS",
            json.dumps([{**TARGET_ENTRY, "id": "governed-2", "name": "Second"}]),
        )
        clear_config_cache()
        changed = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"target_id": "governed-2"}
        )
        assert changed.status_code == 200, changed.text
        listing = await async_client.get(f"{BASE}/{auto['id']}/runs")
        [stored] = listing.json()["runs"]
        assert stored["target_id"] == TARGET_ID
        assert stored["target_name"] == TARGET_NAME

    async def test_enable_with_removed_target_refused(
        self, async_client, targets_env, monkeypatch
    ):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        monkeypatch.setenv("AUTOMATION_TARGETS", "[]")
        clear_config_cache()
        response = await async_client.patch(
            f"{BASE}/{auto['id']}", json={"state": "ACTIVE"}
        )
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_unavailable")]


class TestDispatchValidation:
    async def test_removed_target_fails_at_manual_dispatch(
        self, async_client, targets_env, monkeypatch
    ):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        monkeypatch.setenv("AUTOMATION_TARGETS", "[]")
        clear_config_cache()
        response = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        assert response.status_code == 422
        assert _error_codes(response) == [("target_id", "target_unavailable")]

    async def test_one_in_flight_manual_run_per_target(self, async_client, targets_env):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        first = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        assert first.status_code == 201, first.text
        second = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        assert second.status_code == 409

    async def test_no_secret_in_the_run_record(self, async_client, targets_env):
        created = await async_client.post(
            f"{BASE}/preset/prompt", json=_prompt_body("Prompt", target_id=TARGET_ID)
        )
        auto = created.json()
        dispatched = await async_client.post(f"{BASE}/{auto['id']}/dispatch")
        assert dispatched.status_code == 201, dispatched.text
        listing = await async_client.get(f"{BASE}/{auto['id']}/runs")
        assert listing.status_code == 200
        assert TARGET_SECRET not in listing.text
