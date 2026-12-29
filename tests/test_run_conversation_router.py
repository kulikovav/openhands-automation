"""Run conversations: a sandbox worker starts its conversations on the target.

A governed run's worker cannot start a conversation in its own sandbox, because
that sandbox is released with the run. It asks the service instead, with the
run-scoped KV token from its bundle env. These tests hold the contract: the
token alone authorizes, the start carries the run's profile and prompt, and a
conversation belonging to another automation stays invisible.
"""

import json
import uuid

import httpx
import pytest

from openhands.automation.app import app
from openhands.automation.auth import get_http_client
from openhands.automation.config import clear_config_cache
from openhands.automation.conversation_tags import AUTOMATION_ID_TAG
from openhands.automation.db import get_session
from openhands.automation.models import (
    Automation,
    AutomationRun,
    AutomationRunStatus,
)
from openhands.automation.utils.kv import create_kv_token
from openhands.automation.utils.time import utcnow


TEST_USER_ID = uuid.UUID("12345678-1234-5678-1234-567812345678")
TEST_ORG_ID = uuid.UUID("87654321-4321-8765-4321-876543218765")
TARGET_ID = "governed-1"
TARGET_URL = "https://governed.example:8443"
TARGET_SECRET = "sk-target-secret-do-not-leak"
PROFILE_ID = "0a1b2c3d-0000-4000-8000-000000000042"
KV_SECRET = "test-kv-secret-key-for-testing-only"
PLUGIN_SOURCE = "github:acme/extensions"
PLUGIN_REF = "a" * 40
PLUGIN_REPO_PATH = "skills/comment-cleanup"
TARGET_ENTRY = {
    "id": TARGET_ID,
    "name": "Governed Sandbox",
    "url": TARGET_URL,
    "api_key": TARGET_SECRET,
    "agent_profile_id": PROFILE_ID,
    "kinds": ["prompt", "script"],
}

CONVERSATIONS_URL = "/api/automation/v1/conversations"


class _Target:
    """The governed target's answers, and every request it was sent."""

    def __init__(self, conversation_id: uuid.UUID, tags: dict[str, str]):
        self.conversation_id = conversation_id
        self.tags = tags
        self.capabilities = ["conversation_plugins_v1"]
        self.requests: list[httpx.Request] = []

    def handler(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if request.url.path == "/api/settings/secrets":
            return httpx.Response(200, json={"secrets": []})
        if request.url.path == "/server_info":
            return httpx.Response(200, json={"capabilities": self.capabilities})
        if request.url.path == "/api/conversations" and request.method == "POST":
            return httpx.Response(201, json={"id": str(self.conversation_id)})
        if (
            request.url.path == f"/api/conversations/{self.conversation_id}/events"
            and request.method == "POST"
        ):
            return httpx.Response(200)
        if (
            request.url.path
            == f"/api/conversations/{self.conversation_id}/agent_final_response"
        ):
            return httpx.Response(200, json={"response": "## Review\nLooks good."})
        if request.url.path == f"/api/conversations/{self.conversation_id}":
            return httpx.Response(
                200,
                json={
                    "id": str(self.conversation_id),
                    "tags": self.tags,
                    "execution_status": "running",
                },
            )
        return httpx.Response(404, json={"detail": "not found"})

    def posts(self) -> list[dict]:
        return [
            json.loads(request.content)
            for request in self.requests
            if request.url.path == "/api/conversations" and request.method == "POST"
        ]


@pytest.fixture(autouse=True)
def target_config(monkeypatch):
    """One governed target, and the secret the run-scoped tokens are signed with."""
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([TARGET_ENTRY]))
    monkeypatch.setenv("AUTOMATION_KV_SECRET", KV_SECRET)
    monkeypatch.setenv(
        "AUTOMATION_PLUGIN_SOURCES",
        json.dumps(
            [
                {
                    "source": PLUGIN_SOURCE,
                    "ref": PLUGIN_REF,
                    "repo_path": PLUGIN_REPO_PATH,
                }
            ]
        ),
    )
    clear_config_cache()
    yield
    clear_config_cache()


@pytest.fixture
async def client(async_session, async_session_factory, async_engine, target):
    """The app with the target's transport in place of the shared HTTP client."""

    async def override_get_session():
        yield async_session

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(target.handler)
    ) as target_client:
        app.dependency_overrides[get_session] = override_get_session
        app.dependency_overrides[get_http_client] = lambda: target_client
        app.state.engine = async_engine
        app.state.session_factory = async_session_factory
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test"
        ) as http:
            yield http
    app.dependency_overrides.clear()


@pytest.fixture
async def run_with_token(async_session, target):
    """An automation and a governed run of it, plus that run's KV token."""
    automation = Automation(
        user_id=TEST_USER_ID,
        org_id=TEST_ORG_ID,
        name="PR reviewer",
        trigger={"type": "cron", "schedule": "0 9 * * *", "timezone": "UTC"},
        tarball_path="s3://bucket/code.tar.gz",
        entrypoint="uv run worker.py",
    )
    async_session.add(automation)
    await async_session.flush()
    run = AutomationRun(
        automation=automation,
        status=AutomationRunStatus.RUNNING,
        started_at=utcnow(),
        target_id=TARGET_ID,
        target_name="Governed Sandbox",
    )
    async_session.add(run)
    await async_session.commit()
    token = create_kv_token(KV_SECRET, automation_id=automation.id, run_id=run.id)
    target.tags = {AUTOMATION_ID_TAG: str(automation.id)}
    return automation, run, {"Authorization": f"Bearer {token}"}


@pytest.fixture
def target() -> _Target:
    """The governed target's answers; the run's token names its automation."""
    return _Target(uuid.uuid4(), {})


async def test_a_run_starts_its_conversation_with_its_profile_and_prompt(
    client, target, run_with_token
):
    # Arrange
    automation, _, headers = run_with_token

    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=headers,
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Review PR #286",
        },
    )

    # Assert
    assert response.status_code == 201
    assert response.json() == {
        "conversation_id": str(target.conversation_id),
        "execution_status": "running",
        "created": True,
    }
    [payload] = target.posts()
    assert payload["conversation_id"] == str(target.conversation_id)
    assert payload["tags"] == {AUTOMATION_ID_TAG: str(automation.id)}
    assert payload["agent_profile_id"] == PROFILE_ID
    assert payload["initial_message"]["content"] == [
        {"type": "text", "text": "Review PR #286"}
    ]
    assert payload["initial_message"]["run"] is True
    [request] = [request for request in target.requests if request.method == "POST"]
    assert request.extensions["timeout"]["read"] == 60.0


async def test_a_user_credential_cannot_start_a_conversation(client, target):
    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Review PR #286",
        },
    )

    # Assert
    assert response.status_code == 401
    assert target.posts() == []


async def test_a_later_run_sends_a_turn_to_its_conversation(
    client, target, run_with_token
):
    response = await client.post(
        f"{CONVERSATIONS_URL}/{target.conversation_id}/send",
        headers=run_with_token[2],
        json={"prompt": "Review the revised change"},
    )

    assert response.status_code == 200
    [request] = [request for request in target.requests if request.method == "POST"]
    assert request.url.path == f"/api/conversations/{target.conversation_id}/events"
    assert json.loads(request.content) == {
        "role": "user",
        "content": [{"type": "text", "text": "Review the revised change"}],
        "run": True,
    }


async def test_another_automations_conversation_is_not_found(
    client, target, run_with_token
):
    # Arrange
    target.tags = {AUTOMATION_ID_TAG: str(uuid.uuid4())}
    _, _, headers = run_with_token

    # Act
    response = await client.get(
        f"{CONVERSATIONS_URL}/{target.conversation_id}", headers=headers
    )

    # Assert
    assert response.status_code == 404


async def test_a_run_reads_the_answers_its_conversation_finished_with(
    client, target, run_with_token
):
    # Act
    response = await client.get(
        f"{CONVERSATIONS_URL}/{target.conversation_id}/final_response",
        headers=run_with_token[2],
    )

    # Assert
    assert response.status_code == 200
    assert response.json() == {"response": "## Review\nLooks good."}


async def test_a_user_credential_cannot_read_a_final_response(
    client, target, run_with_token
):
    # Act
    response = await client.get(
        f"{CONVERSATIONS_URL}/{target.conversation_id}/final_response"
    )

    # Assert
    assert response.status_code == 401
    assert all(
        request.method != "GET"
        or not request.url.path.endswith("/agent_final_response")
        for request in target.requests
    )


async def test_a_run_starts_a_conversation_with_a_reviewed_pinned_plugin(
    client, target, run_with_token
):
    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=run_with_token[2],
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments in src/msg.py",
            "plugins": [
                {
                    "source": PLUGIN_SOURCE,
                    "repo_path": PLUGIN_REPO_PATH,
                    "config": {"level": 2},
                }
            ],
        },
    )

    # Assert
    assert response.status_code == 201
    [payload] = target.posts()
    assert payload["plugins"] == [
        {
            "source": PLUGIN_SOURCE,
            "ref": PLUGIN_REF,
            "repo_path": PLUGIN_REPO_PATH,
            "config": {"level": 2},
        }
    ]


async def test_a_run_starts_a_conversation_with_a_source_its_automation_declares(
    client, target, run_with_token, async_session, monkeypatch
):
    # Arrange: no deployment-wide source, only the automation's own plugin.
    monkeypatch.setenv("AUTOMATION_PLUGIN_SOURCES", "[]")
    clear_config_cache()
    automation, _, headers = run_with_token
    automation.preset_metadata = {
        "preset_type": "plugin",
        "plugins": [
            {
                "source": PLUGIN_SOURCE,
                "ref": PLUGIN_REF,
                "repo_path": "plugins/other",
            }
        ],
    }
    await async_session.flush()

    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=headers,
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments",
            "plugins": [{"source": PLUGIN_SOURCE, "repo_path": PLUGIN_REPO_PATH}],
        },
    )

    # Assert
    assert response.status_code == 201
    [payload] = target.posts()
    assert payload["plugins"] == [
        {
            "source": PLUGIN_SOURCE,
            "ref": PLUGIN_REF,
            "repo_path": PLUGIN_REPO_PATH,
        }
    ]


async def test_a_local_plugin_source_is_refused(client, target, run_with_token):
    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=run_with_token[2],
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments",
            "plugins": [{"source": "/tmp/local-plugin"}],
        },
    )

    # Assert
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "plugin_source_refused"
    assert target.posts() == []


async def test_a_plugin_source_the_automation_did_not_declare_is_refused(
    client, target, run_with_token
):
    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=run_with_token[2],
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments",
            "plugins": [{"source": "github:evil/plugin", "ref": PLUGIN_REF}],
        },
    )

    # Assert
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "plugin_source_not_reviewed"
    assert target.posts() == []


async def test_a_run_cannot_choose_the_plugin_commit(client, target, run_with_token):
    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=run_with_token[2],
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments",
            "plugins": [
                {
                    "source": PLUGIN_SOURCE,
                    "repo_path": PLUGIN_REPO_PATH,
                    "ref": "b" * 40,
                }
            ],
        },
    )

    # Assert
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "plugin_ref_not_reviewed"
    assert target.posts() == []


async def test_a_target_without_the_plugin_capability_refuses_the_start(
    client, target, run_with_token
):
    # Arrange
    target.capabilities = []

    # Act
    response = await client.post(
        CONVERSATIONS_URL,
        headers=run_with_token[2],
        json={
            "conversation_id": str(target.conversation_id),
            "prompt": "Clean the comments",
            "plugins": [{"source": PLUGIN_SOURCE, "repo_path": PLUGIN_REPO_PATH}],
        },
    )

    # Assert
    assert response.status_code == 422
    assert response.json()["detail"]["code"] == "plugins_unsupported"
    assert target.posts() == []
