import json
import uuid
from types import SimpleNamespace

import httpx
import pytest
from fastapi import HTTPException
from starlette.requests import Request

from openhands.automation.auth import AuthenticatedUser, AuthMethod
from openhands.automation.utils.model_profiles import (
    ensure_agent_profile_exists,
    validate_agent_profile_allowlists,
)


def _request(client: httpx.AsyncClient, *, session_key: str | None = None) -> Request:
    headers = (
        [(b"x-session-api-key", session_key.encode())]
        if session_key is not None
        else [(b"authorization", b"Bearer caller-key")]
    )
    return Request(
        {
            "type": "http",
            "headers": headers,
            "app": SimpleNamespace(state=SimpleNamespace(http_client=client)),
        }
    )


def _profile_detail(profile_id: str, name: str = "hello-world", **profile):
    payload = {
        "id": profile_id,
        "name": name,
        "llm_profile_ref": "default",
    }
    payload.update(profile)
    return {"profile": payload}


@pytest.fixture(autouse=True)
def cloud_mode_by_default(monkeypatch):
    """Pin cloud mode unless a test opts into local mode.

    The config cache survives between test files, so a local-mode test in
    another file otherwise leaks a cached local config into these
    cloud-shaped tests.
    """
    from openhands.automation.config import clear_config_cache

    monkeypatch.delenv("AUTOMATION_AGENT_SERVER_URL", raising=False)
    clear_config_cache()
    yield clear_config_cache


@pytest.fixture
def user() -> AuthenticatedUser:
    return AuthenticatedUser(
        user_id=uuid.UUID("12345678-1234-5678-1234-567812345678"),
        org_id=uuid.UUID("87654321-4321-8765-4321-876543218765"),
        email="test@example.com",
        role="owner",
        permissions=["manage_automations"],
        auth_method=AuthMethod.API_KEY,
        api_key="caller-key",
    )


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_extra_tool(user):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000001"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(
                200,
                json=_profile_detail(
                    profile_id,
                    tools=[
                        {"name": "terminal", "params": {}},
                        {"name": "browser_tool_set", "params": {}},
                    ],
                ),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                uuid.UUID(profile_id),
                None,
                ["terminal"],
                _request(client),
                user,
            )

    assert exc.value.status_code == 422
    assert "browser_tool_set" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_accepts_exact_required_tools(user):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000002"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(
                200,
                json=_profile_detail(
                    profile_id, tools=[{"name": "terminal", "params": {}}]
                ),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        resolved_id = await validate_agent_profile_allowlists(
            None,
            "hello-world",
            ["terminal"],
            _request(client),
            user,
        )

    assert resolved_id == uuid.UUID(profile_id)


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_accepts_acp_summary_without_detail(
    user,
):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000012"
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={
                    "profiles": [
                        {
                            "id": profile_id,
                            "name": "codex",
                            "agent_kind": "acp",
                            "revision": 3,
                            "llm_profile_ref": None,
                            "mcp_server_refs": ["github"],
                        }
                    ]
                },
            )
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        resolved_id = await validate_agent_profile_allowlists(
            None,
            "codex",
            None,
            _request(client),
            user,
        )

    assert resolved_id == uuid.UUID(profile_id)
    assert [request.url.path for request in requests] == ["/api/agent-profiles"]


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_missing_allowed_tool(user):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000006"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(200, json=_profile_detail(profile_id, tools=[]))
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "hello-world",
                ["terminal"],
                _request(client),
                user,
            )

    assert exc.value.status_code == 422
    assert "does not enable every tool allowed" in exc.value.detail
    assert "terminal" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_implicit_default_tools(
    user,
):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000007"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(200, json=_profile_detail(profile_id, tools=None))
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "hello-world",
                ["terminal"],
                _request(client),
                user,
            )

    assert exc.value.status_code == 422
    assert "must explicitly enable the tools allowed" in exc.value.detail
    assert "terminal" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_mcp_ref_outside_allowlist(
    user,
):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000008"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(
                200,
                json=_profile_detail(profile_id, mcp_server_refs=["github", "slack"]),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "hello-world",
                None,
                _request(client),
                user,
                allowed_mcp_server_refs=["github"],
            )

    assert exc.value.status_code == 422
    assert "MCP server ref not allowed" in exc.value.detail
    assert "slack" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_missing_secret_ref(user):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000009"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(
                200,
                json=_profile_detail(profile_id, secret_refs=["GITHUB_TOKEN"]),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "hello-world",
                None,
                _request(client),
                user,
                allowed_secret_refs=["GITHUB_TOKEN", "SLACK_BOT_TOKEN"],
            )

    assert exc.value.status_code == 422
    assert "does not enable every secret ref allowed" in exc.value.detail
    assert "SLACK_BOT_TOKEN" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_accepts_mcp_and_secret_allowlists(
    user,
):
    profile_id = "0a1b2c3d-0000-4000-8000-000000000010"

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world":
            return httpx.Response(
                200,
                json=_profile_detail(
                    profile_id,
                    mcp_server_refs=["github"],
                    secret_refs=["GITHUB_TOKEN"],
                ),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        resolved_id = await validate_agent_profile_allowlists(
            None,
            "hello-world",
            None,
            _request(client),
            user,
            allowed_mcp_server_refs=["github"],
            allowed_secret_refs=["GITHUB_TOKEN"],
        )

    assert resolved_id == uuid.UUID(profile_id)


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_checks_local_profiles(
    monkeypatch, user
):
    from openhands.automation.config import clear_config_cache

    monkeypatch.setenv("AUTOMATION_AGENT_SERVER_URL", "http://local-agent")
    clear_config_cache()
    requests: list[httpx.Request] = []

    profile_id = "0a1b2c3d-0000-4000-8000-000000000003"

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={"profiles": [{"id": profile_id, "name": "hello-world-agent"}]},
            )
        if request.url.path == "/api/agent-profiles/hello-world-agent":
            return httpx.Response(
                200,
                json=_profile_detail(
                    profile_id,
                    name="hello-world-agent",
                    tools=[
                        {"name": "terminal", "params": {}},
                        {"name": "file_editor", "params": {}},
                    ],
                ),
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "hello-world-agent",
                ["terminal"],
                _request(client, session_key="local-key"),
                user,
            )

    clear_config_cache()
    assert exc.value.status_code == 422
    assert "file_editor" in exc.value.detail
    assert all(
        request.headers.get("X-Session-API-Key") == "local-key" for request in requests
    )


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_missing_local_profile(
    monkeypatch, user
):
    from openhands.automation.config import clear_config_cache

    monkeypatch.setenv("AUTOMATION_AGENT_SERVER_URL", "http://local-agent")
    clear_config_cache()

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(200, json={"profiles": []})
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "missing-profile",
                ["terminal"],
                _request(client, session_key="local-key"),
                user,
            )

    clear_config_cache()
    assert exc.value.status_code == 422
    assert "missing-profile" in exc.value.detail


@pytest.mark.asyncio
async def test_validate_agent_profile_allowlists_rejects_duplicate_names(user):
    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/api/agent-profiles":
            return httpx.Response(
                200,
                json={
                    "profiles": [
                        {
                            "id": "0a1b2c3d-0000-4000-8000-000000000004",
                            "name": "dupe",
                        },
                        {
                            "id": "0a1b2c3d-0000-4000-8000-000000000005",
                            "name": "dupe",
                        },
                    ]
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await validate_agent_profile_allowlists(
                None,
                "dupe",
                ["terminal"],
                _request(client),
                user,
            )

    assert exc.value.status_code == 422


_TARGET_PROFILE_ID = "0a1b2c3d-0000-4000-8000-000000000043"
_TARGET_ENTRY = {
    "id": "g1",
    "name": "Governed Sandbox",
    "url": "https://governed.example:8443",
    "api_key": "target-key",
    "agent_profile_id": "0a1b2c3d-0000-4000-8000-000000000099",
}


@pytest.fixture
def local_mode_with_target(monkeypatch):
    from openhands.automation.config import clear_config_cache

    monkeypatch.setenv("AUTOMATION_AGENT_SERVER_URL", "http://local-agent")
    monkeypatch.setenv("AUTOMATION_TARGETS", json.dumps([dict(_TARGET_ENTRY)]))
    clear_config_cache()
    yield
    clear_config_cache()


@pytest.mark.asyncio
async def test_ensure_agent_profile_exists_checks_the_target_server(
    local_mode_with_target, user
):
    """A profile picked for a named target is checked on that target's server,
    with the target's own key — never on the default agent server, whose
    profile store a governed target does not share."""
    requests: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if request.url.host == "governed.example":
            return httpx.Response(
                200,
                json={"profiles": [{"id": _TARGET_PROFILE_ID, "name": "review"}]},
            )
        # The default agent server must not be asked.
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        await ensure_agent_profile_exists(
            uuid.UUID(_TARGET_PROFILE_ID),
            _request(client, session_key="local-key"),
            user,
            target_id="g1",
        )

    assert [request.url.host for request in requests] == ["governed.example"]
    assert all(
        request.headers.get("X-Session-API-Key") == "target-key" for request in requests
    )


@pytest.mark.asyncio
async def test_ensure_agent_profile_exists_rejects_profile_missing_on_target(
    local_mode_with_target, user
):
    """A profile the target's server does not list is refused, naming the
    target, so the caller sees which backend was asked."""

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.host == "governed.example":
            return httpx.Response(200, json={"profiles": []})
        return httpx.Response(500)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(HTTPException) as exc:
            await ensure_agent_profile_exists(
                uuid.UUID(_TARGET_PROFILE_ID),
                _request(client, session_key="local-key"),
                user,
                target_id="g1",
            )

    assert exc.value.status_code == 422
    assert "execution target `g1`" in str(exc.value.detail)
