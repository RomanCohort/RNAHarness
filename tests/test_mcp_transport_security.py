from __future__ import annotations

import importlib
import json

import pytest
from starlette.testclient import TestClient


GATEWAY_HOST = "defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com"
MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}


@pytest.fixture
def server_module(monkeypatch):
    monkeypatch.delenv("RNAHARNESS_ALLOWED_HOSTS", raising=False)
    server = importlib.import_module("deploy.server")
    return importlib.reload(server)


def _rpc_result(response):
    assert response.status_code == 200
    data_line = next(
        line.removeprefix("data: ")
        for line in response.text.splitlines()
        if line.startswith("data: ")
    )
    return json.loads(data_line)["result"]


@pytest.mark.parametrize("host", [GATEWAY_HOST, f"{GATEWAY_HOST}:443"])
def test_gateway_host_can_list_mcp_tools(server_module, host):
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}

    with TestClient(server_module.app) as client:
        response = client.post(
            "/mcp",
            json=request,
            headers={**MCP_HEADERS, "Host": host},
        )

    result = _rpc_result(response)
    assert {"lab_run", "lab_status", "lab_files"} <= {
        tool["name"] for tool in result["tools"]
    }


def test_mcp_transport_accepts_gateway_rewritten_host(server_module):
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}

    with TestClient(server_module.app) as client:
        response = client.post(
            "/mcp",
            json=request,
            headers={**MCP_HEADERS, "Host": "attacker.example"},
        )

    result = _rpc_result(response)
    assert {"lab_run", "lab_status", "lab_files"} <= {
        tool["name"] for tool in result["tools"]
    }
    assert server_module._UNIFIED.settings.transport_security.enable_dns_rebinding_protection is False


def test_agentarts_routes_remain_available(server_module):
    headers = {"Host": "attacker.example"}

    with TestClient(server_module.app) as client:
        ping = client.get("/ping", headers=headers)
        invocation = client.post("/invocations", json={}, headers=headers)

    assert ping.status_code == 200
    assert ping.json()["status"] == "Healthy"
    assert invocation.status_code == 200
    assert invocation.json()["ok"] is True
    assert invocation.json()["data"]["tools"]


def test_environment_allowlist_is_still_parsed(monkeypatch):
    monkeypatch.setenv(
        "RNAHARNESS_ALLOWED_HOSTS",
        "mcp-validation.example,127.0.0.1:*",
    )
    server = importlib.reload(importlib.import_module("deploy.server"))
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}

    with TestClient(server.app) as client:
        allowed = client.post(
            "/mcp",
            json=request,
            headers={**MCP_HEADERS, "Host": "mcp-validation.example"},
        )
        gateway = client.post(
            "/mcp",
            json=request,
            headers={**MCP_HEADERS, "Host": GATEWAY_HOST},
        )

    assert allowed.status_code == 200
    assert gateway.status_code == 200
    assert server._UNIFIED.settings.transport_security.allowed_hosts == [
        "mcp-validation.example",
        "127.0.0.1:*",
    ]


def test_runtime_hostname_is_allowed_with_forwarded_port(monkeypatch):
    monkeypatch.delenv("RNAHARNESS_ALLOWED_HOSTS", raising=False)
    monkeypatch.setenv("HOSTNAME", "runtime-node-1")
    server = importlib.reload(importlib.import_module("deploy.server"))
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}

    with TestClient(server.app) as client:
        response = client.post(
            "/mcp",
            json=request,
            headers={**MCP_HEADERS, "Host": "runtime-node-1:8080"},
        )

    assert response.status_code == 200


@pytest.mark.parametrize(
    "raw",
    ["", "  ", "*", "example.com,,other.example", "https://example.com"],
)
def test_empty_or_malformed_allowlist_is_rejected(raw):
    import deploy.server as server

    with pytest.raises(ValueError, match="RNAHARNESS_ALLOWED_HOSTS"):
        server._parse_allowed_hosts(raw)
