from __future__ import annotations

import importlib
import json

import pytest
from starlette.testclient import TestClient

import rnaharness.servers.medical_mcp as medical


MCP_HEADERS = {
    "Content-Type": "application/json",
    "Accept": "application/json, text/event-stream",
}


def _rpc_result(response):
    assert response.status_code == 200
    data_line = next(
        line.removeprefix("data: ")
        for line in response.text.splitlines()
        if line.startswith("data: ")
    )
    return json.loads(data_line)["result"]


class _FakeResponse:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code
        self.text = json.dumps(payload)

    def json(self):
        return self._payload


def test_medical_tools_have_descriptions(monkeypatch):
    monkeypatch.delenv("RNAHARNESS_ALLOWED_HOSTS", raising=False)
    server = importlib.reload(importlib.import_module("deploy.server"))
    request = {"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}

    with TestClient(server.app) as client:
        response = client.post("/mcp", json=request, headers=MCP_HEADERS)

    tools = {tool["name"]: tool for tool in _rpc_result(response)["tools"]}
    expected = {
        "medline_search",
        "clinical_trials_search",
        "fda_drug_label",
        "fda_drug_event_signal",
    }
    assert expected <= set(tools)
    for name in expected:
        assert tools[name]["description"].strip()


@pytest.mark.parametrize(
    ("status_code", "payload", "code"),
    [
        (429, {"error": {"message": "rate limited"}}, "quota_exhausted"),
        (500, {"error": {"message": "server error"}}, "backend_unavailable"),
    ],
)
def test_http_errors_are_structured(monkeypatch, status_code, payload, code):
    monkeypatch.setattr(
        medical._SESSION,
        "get",
        lambda *args, **kwargs: _FakeResponse(payload, status_code),
    )
    result = medical.medline_search("TP53", retmax=1)
    assert result["ok"] is False
    assert result["error"]["code"] == code
    assert result["provenance"]["source"] == "pubmed"


def test_timeout_is_structured(monkeypatch):
    def raise_timeout(*args, **kwargs):
        raise medical.requests.Timeout("timed out")

    monkeypatch.setattr(medical._SESSION, "get", raise_timeout)
    result = medical.fda_drug_label("aspirin")
    assert result["ok"] is False
    assert result["error"]["code"] == "timeout"
    assert result["error"]["retryable"] is True


def test_medical_tools_do_not_send_cloud_credentials(monkeypatch):
    seen = {}

    def fake_get(url, **kwargs):
        seen["url"] = url
        seen["headers"] = dict(medical._SESSION.headers)
        seen["params"] = kwargs.get("params", {})
        return _FakeResponse({"esearchresult": {"count": "0", "idlist": []}})

    monkeypatch.setattr(medical._SESSION, "get", fake_get)
    result = medical.medline_search("TP53", retmax=1)
    assert result["ok"] is True
    serialized = json.dumps(seen, ensure_ascii=False)
    for forbidden in ("HUAWEICLOUD_SDK_AK", "HUAWEICLOUD_SDK_SK", "api_key", "Authorization"):
        assert forbidden not in serialized


@pytest.mark.live
@pytest.mark.parametrize(
    ("fn", "kwargs", "key"),
    [
        (medical.medline_search, {"term": "TP53 miRNA", "retmax": 2}, "records"),
        (medical.clinical_trials_search, {"condition": "breast cancer", "page_size": 2}, "studies"),
        (medical.fda_drug_label, {"drug": "aspirin", "limit": 1}, "labels"),
        (medical.fda_drug_event_signal, {"drug": "aspirin", "limit": 3}, "signals"),
    ],
)
def test_live_public_apis(fn, kwargs, key):
    result = fn(**kwargs)
    assert result["ok"] is True, result["error"]
    assert result["data"][key]
