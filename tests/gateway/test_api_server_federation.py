"""Behavior tests for the central logical-agent federation API."""

import asyncio
import concurrent.futures
import json
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from gateway.config import PlatformConfig
from gateway.federation import (
    FederationConfigError,
    FederationRegistry,
    FederationRunStore,
    Node,
)
from gateway.platforms.api_server import APIServerAdapter
from gateway.platforms.api_server import _api_request_profile


async def _client_for(extra):
    adapter = APIServerAdapter(PlatformConfig(enabled=True, extra=extra))
    app = web.Application(middlewares=[adapter._make_profile_prefix_middleware()])
    app["api_server_adapter"] = adapter
    for method, path, handler in adapter._http_route_table():
        app.router.add_route(method, path, handler)
    client = TestClient(TestServer(app))
    await client.start_server()
    return adapter, client


@pytest.mark.asyncio
async def test_federation_is_opt_in_and_advertises_central_run_contract():
    adapter, client = await _client_for({"key": "central-secret"})
    try:
        headers = {"Authorization": "Bearer central-secret"}
        response = await client.get("/v1/capabilities", headers=headers)
        assert response.status == 200
        capabilities = await response.json()
        assert capabilities["features"]["agent_federation"] is False
        assert "agent_runs" not in capabilities["endpoints"]

        run_response = await client.post(
            "/v1/agent-runs",
            headers={**headers, "X-Hermes-Caller-Id": "olympus"},
            json={
                "agentId": "backend-java-sr",
                "commandId": "command-1",
                "input": "Review the backend change",
            },
        )
        assert run_response.status == 403
        assert (await run_response.json())["error"]["code"] == "agent_federation_disabled"
    finally:
        await client.close()

    adapter, client = await _client_for(
        {
            "key": "central-secret",
            "federation": {"enabled": True, "local_node_id": "contabo"},
        }
    )
    try:
        response = await client.get(
            "/v1/capabilities",
            headers={"Authorization": "Bearer central-secret"},
        )
        assert response.status == 200
        capabilities = await response.json()
        assert capabilities["features"]["agent_federation"] is True
        assert capabilities["features"]["agent_run_idempotency"] == "caller+command"
        assert capabilities["features"]["agent_run_no_fallback"] is True
        assert capabilities["endpoints"]["agent_runs"] == {
            "method": "POST",
            "path": "/v1/agent-runs",
        }
        assert capabilities["endpoints"]["agent_run_status"]["path"] == (
            "/v1/agent-runs/{run_id}"
        )
        assert capabilities["endpoints"]["agent_run_events"]["path"] == (
            "/v1/agent-runs/{run_id}/events"
        )
        assert capabilities["endpoints"]["agent_run_stop"]["path"] == (
            "/v1/agent-runs/{run_id}/stop"
        )
    finally:
        await client.close()


@pytest.fixture
def federation_home(monkeypatch, tmp_path):
    home = tmp_path / ".hermes"
    profiles = home / "profiles"
    profiles.mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(home))
    monkeypatch.setattr("hermes_cli.config.get_hermes_home", lambda: home)
    monkeypatch.setattr("hermes_cli.profiles._get_default_hermes_home", lambda: home)
    monkeypatch.setattr("hermes_cli.profiles._get_profiles_root", lambda: profiles)
    return home


@pytest_asyncio.fixture
async def peer_server(monkeypatch):
    calls: dict[str, Any] = {"create": [], "status": 0, "events": 0, "stop": 0}

    async def create(request):
        assert request.headers["Authorization"] == "Bearer peer-secret"
        calls["create"].append(await request.json())
        return web.json_response({"run_id": "run_remote_1", "status": "started"}, status=202)

    async def status(request):
        calls["status"] += 1
        return web.json_response(
            {
                "object": "hermes.run",
                "run_id": request.match_info["run_id"],
                "status": "completed",
                "output": "validated",
                "usage": {"total_tokens": 7},
            }
        )

    async def events(request):
        calls["events"] += 1
        response = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await response.prepare(request)
        await response.write(
            b'data: {"event":"run.completed","run_id":"run_remote_1","output":"validated"}\n\n'
        )
        await response.write_eof()
        return response

    async def stop(request):
        calls["stop"] += 1
        return web.json_response(
            {"run_id": request.match_info["run_id"], "status": "stopping"}
        )

    app = web.Application()
    app.router.add_post("/p/frontend-validator/v1/runs", create)
    app.router.add_get("/p/frontend-validator/v1/runs/{run_id}", status)
    app.router.add_get("/p/frontend-validator/v1/runs/{run_id}/events", events)
    app.router.add_post("/p/frontend-validator/v1/runs/{run_id}/stop", stop)
    server = TestServer(app)
    await server.start_server()
    monkeypatch.setenv("HERMES_TEST_MAC_NODE_TOKEN", "peer-secret")
    try:
        yield str(server.make_url("/")).rstrip("/"), calls
    finally:
        await server.close()


def _federation_extra(peer_url=None):
    federation: dict[str, Any] = {"enabled": True, "local_node_id": "contabo"}
    if peer_url:
        federation["nodes"] = {
            "mac-node": {
                "kind": "peer",
                "base_url": peer_url,
                "token_env": "HERMES_TEST_MAC_NODE_TOKEN",
            }
        }
    return {"key": "central-secret", "federation": federation}


def _headers(caller="olympus"):
    return {
        "Authorization": "Bearer central-secret",
        "X-Hermes-Caller-Id": caller,
    }


@pytest.mark.asyncio
async def test_remote_run_lifecycle_persists_mapping_and_replays_idempotently(
    federation_home, peer_server
):
    peer_url, calls = peer_server
    adapter, client = await _client_for(_federation_extra(peer_url))
    request_body = {
        "agentId": "communication-validator",
        "commandId": "command-remote-1",
        "input": "Review the communication",
        "metadata": {"tenantId": "tenant-a"},
    }
    try:
        created = await client.post("/v1/agent-runs", headers=_headers(), json=request_body)
        assert created.status == 202
        run = await created.json()
        assert run == {
            "object": "hermes.agent_run",
            "runId": run["runId"],
            "agentId": "communication-validator",
            "commandId": "command-remote-1",
            "nodeId": "mac-node",
            "profileId": "frontend-validator",
            "remoteRunId": "run_remote_1",
            "presetId": "communication",
            "status": "queued",
            "createdAt": run["createdAt"],
            "updatedAt": run["updatedAt"],
            "idempotent": False,
        }
        assert run["runId"].startswith("arun_")
        assert len(calls["create"]) == 1
        assert calls["create"][0]["input"] == "Review the communication"
        assert "communication" in calls["create"][0]["instructions"].lower()

        repeated = await client.post(
            "/v1/agent-runs", headers=_headers(), json=request_body
        )
        assert repeated.status == 200
        replay = await repeated.json()
        assert replay["runId"] == run["runId"]
        assert replay["remoteRunId"] == "run_remote_1"
        assert replay["idempotent"] is True
        assert len(calls["create"]) == 1

        conflict = await client.post(
            "/v1/agent-runs",
            headers=_headers(),
            json={**request_body, "input": "Different command payload"},
        )
        assert conflict.status == 409
        assert (await conflict.json())["error"]["code"] == "idempotency_conflict"

        status = await client.get(
            f"/v1/agent-runs/{run['runId']}", headers=_headers()
        )
        assert status.status == 200
        status_body = await status.json()
        assert status_body["status"] == "completed"
        assert status_body["output"] == "validated"
        assert status_body["usage"] == {"total_tokens": 7}
        assert status_body["nodeId"] == "mac-node"
        assert status_body["profileId"] == "frontend-validator"
        assert status_body["remoteRunId"] == "run_remote_1"

        events = await client.get(
            f"/v1/agent-runs/{run['runId']}/events", headers=_headers()
        )
        assert events.status == 200
        event_text = await events.text()
        event_data = json.loads(
            next(line[6:] for line in event_text.splitlines() if line.startswith("data: "))
        )
        assert event_data["runId"] == run["runId"]
        assert event_data["remoteRunId"] == "run_remote_1"
        assert event_data["nodeId"] == "mac-node"
        assert event_data["profileId"] == "frontend-validator"
        assert "run_id" not in event_data

        stopped = await client.post(
            f"/v1/agent-runs/{run['runId']}/stop", headers=_headers()
        )
        assert stopped.status == 200
        stop_body = await stopped.json()
        assert stop_body["status"] == "stopping"
        assert stop_body["runId"] == run["runId"]
        assert stop_body["remoteRunId"] == "run_remote_1"
        assert calls["stop"] == 1

        forbidden = await client.get(
            f"/v1/agent-runs/{run['runId']}", headers=_headers("other-caller")
        )
        assert forbidden.status == 404
    finally:
        await client.close()

    # Replay is based on the durable mapping, not current placement or node
    # availability. Simulate a restart whose peer node is temporarily absent
    # and whose logical placement has changed.
    changed = _federation_extra()
    changed["federation"]["agents"] = {
        "communication-validator": {
            "node_id": "contabo",
            "profile_id": "backend-java-sr",
        }
    }
    adapter, client = await _client_for(changed)
    try:
        replayed_after_restart = await client.post(
            "/v1/agent-runs", headers=_headers(), json=request_body
        )
        assert replayed_after_restart.status == 200
        replay = await replayed_after_restart.json()
        assert replay["runId"] == run["runId"]
        assert replay["remoteRunId"] == "run_remote_1"
        assert replay["idempotent"] is True
        assert replay["status"] == "stopping"
        assert replay["output"] == "validated"
        assert replay["usage"] == {"total_tokens": 7}
        persisted_status = await client.get(
            f"/v1/agent-runs/{run['runId']}", headers=_headers()
        )
        assert persisted_status.status == 200
        persisted = await persisted_status.json()
        assert persisted["output"] == "validated"
        assert persisted["usage"] == {"total_tokens": 7}
        assert len(calls["create"]) == 1
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_assigned_peer_unavailable_fails_without_local_fallback(federation_home):
    adapter, client = await _client_for(_federation_extra())
    try:
        with patch.object(adapter, "_create_agent") as create_agent:
            response = await client.post(
                "/v1/agent-runs",
                headers=_headers(),
                json={
                    "agentId": "frontend-sr",
                    "commandId": "command-no-peer",
                    "input": "Build UI",
                },
            )
        assert response.status == 503
        body = await response.json()
        assert body["error"]["code"] == "assigned_node_unavailable"
        assert body["evidence"] == {
            "agentId": "frontend-sr",
            "nodeId": "mac-node",
            "profileId": "frontend-sr",
        }
        create_agent.assert_not_called()
    finally:
        await client.close()


@pytest.mark.asyncio
async def test_local_run_uses_assigned_profile_and_returns_exact_evidence(federation_home):
    profile = federation_home / "profiles" / "backend-java-sr"
    profile.mkdir()
    adapter, client = await _client_for(_federation_extra())
    observed = {}

    def create_agent(**kwargs):
        from hermes_constants import get_hermes_home

        observed["home"] = get_hermes_home()
        agent = MagicMock()
        agent.run_conversation.return_value = {"final_response": "backend done"}
        agent.session_prompt_tokens = 1
        agent.session_completion_tokens = 2
        agent.session_total_tokens = 3
        return agent

    try:
        with patch.object(adapter, "_create_agent", side_effect=create_agent):
            response = await client.post(
                "/v1/agent-runs",
                headers=_headers(),
                json={
                    "agentId": "backend-java-sr",
                    "commandId": "command-local",
                    "input": "Review Java",
                },
            )
            assert response.status == 202
            run = await response.json()
            assert run["nodeId"] == "contabo"
            assert run["profileId"] == "backend-java-sr"
            assert run["remoteRunId"].startswith("run_")
            assert run["runId"].startswith("arun_")

            for _ in range(40):
                status_response = await client.get(
                    f"/v1/agent-runs/{run['runId']}", headers=_headers()
                )
                status = await status_response.json()
                if status.get("status") == "completed":
                    break
                await asyncio.sleep(0.05)

        assert status["status"] == "completed"
        assert status["output"] == "backend done"
        assert status["remoteRunId"] == run["remoteRunId"]
        assert observed["home"] == profile
    finally:
        await client.close()


def test_registry_has_approved_defaults_and_rejects_inline_peer_secrets():
    registry = FederationRegistry({"enabled": True, "local_node_id": "contabo"})
    backend = registry.resolve("backend-java-sr")
    developer = registry.resolve("hermes-developer")
    frontend = registry.resolve("frontend-validator")
    communication = registry.resolve("communication-validator")
    assert backend is not None and backend.node_id == "contabo"
    assert developer is not None and developer.profile_id == "hermes-developer"
    assert frontend is not None and frontend.node_id == "mac-node"
    assert communication is not None
    assert communication.node_id == "mac-node"
    assert communication.profile_id == "frontend-validator"
    assert communication.preset_id == "communication"

    with pytest.raises(FederationConfigError, match="embeds a secret"):
        FederationRegistry(
            {
                "enabled": True,
                "nodes": {
                    "mac-node": {
                        "kind": "peer",
                        "base_url": "https://mac.example.test",
                        "token": "must-not-live-in-config",
                    }
                },
            }
        )

    with pytest.raises(FederationConfigError, match="token_env"):
        FederationRegistry(
            {
                "enabled": True,
                "nodes": {
                    "mac-node": {
                        "kind": "peer",
                        "base_url": "https://mac.example.test",
                    }
                },
            }
        )

    with pytest.raises(FederationConfigError, match="only local node"):
        FederationRegistry(
            {
                "enabled": True,
                "local_node_id": "contabo",
                "nodes": {"mac-node": {"kind": "local"}},
            }
        )

    with pytest.raises(FederationConfigError, match="must remain local"):
        FederationRegistry(
            {
                "enabled": True,
                "local_node_id": "contabo",
                "nodes": {
                    "contabo": {
                        "kind": "peer",
                        "base_url": "https://other.example.test",
                        "token_env": "OTHER_TOKEN",
                    }
                },
            }
        )


def test_run_store_claim_is_atomic_for_concurrent_same_command(tmp_path):
    registry = FederationRegistry({"enabled": True})
    placement = registry.resolve("backend-java-sr")
    assert placement is not None
    store = FederationRunStore(tmp_path / "state" / "federated_agent_runs.db")

    def claim():
        return store.claim(
            caller_id="olympus",
            command_id="same-command",
            request_digest="same-digest",
            placement=placement,
        )

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(lambda _: claim(), range(16)))
        assert sum(claimed for _record, claimed in results) == 1
        assert len({record["run_id"] for record, _claimed in results}) == 1
    finally:
        store.close()


@pytest.mark.asyncio
async def test_retry_does_not_report_success_when_dispatch_outcome_is_unknown(
    federation_home
):
    adapter, client = await _client_for(_federation_extra())
    placement = adapter._federation_registry.resolve("backend-java-sr")
    assert placement is not None
    request_body = {
        "agentId": "backend-java-sr",
        "commandId": "crash-window-command",
        "input": "Do not duplicate this command",
    }
    from gateway.federation import request_digest

    adapter._federation_store.claim(
        caller_id="olympus",
        command_id="crash-window-command",
        request_digest=request_digest(request_body, placement),
        placement=placement,
    )
    try:
        response = await client.post(
            "/v1/agent-runs", headers=_headers(), json=request_body
        )
        assert response.status == 503
        body = await response.json()
        assert body["error"]["code"] == "dispatch_outcome_unknown"
        assert body["evidence"]["nodeId"] == "contabo"
        assert body["evidence"]["profileId"] == "backend-java-sr"
        assert body["evidence"]["runId"].startswith("arun_")
    finally:
        await client.close()


def test_peer_event_timeout_stays_beyond_native_sse_keepalive():
    node = Node(
        "mac-node",
        "peer",
        "https://mac.example.test",
        "HERMES_MAC_TOKEN",
        timeout_seconds=30,
    )
    assert node.event_read_timeout_seconds >= 65


def test_central_federation_rejects_profile_prefixed_access():
    adapter = APIServerAdapter(
        PlatformConfig(enabled=True, extra=_federation_extra())
    )
    request = MagicMock()
    token = _api_request_profile.set("backend-java-sr")
    try:
        with patch.object(adapter, "_check_auth", return_value=None):
            response = adapter._agent_federation_gate(request)
        assert response is not None
        assert response.status == 404
    finally:
        _api_request_profile.reset(token)
