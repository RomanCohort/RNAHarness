# -*- coding: utf-8 -*-
"""Agent tool: call RNAHarness tools on the Huawei Cloud AgentArts runtime.

The model decides when to use this. It signs each request with V11-HMAC-SHA256
via the official Huawei apig_sdk; the mandatory x-hw-agentarts-session-id
header must be present BEFORE signing (otherwise the gateway returns 401).

Installed on the dev machine at:
  C:\\Users\\dev\\WeChat-Oracle\\src\\wechat_oracle\\agent\\tools_rna_cloud.py
"""
from __future__ import annotations

import base64
import json
import os
import uuid
from dataclasses import dataclass
from typing import Any

import httpx

from .tools import Tool, ToolError, ToolSpec, truncate_for_llm

API_URL = os.environ.get(
    "WO_RNA_CLOUD_URL",
    "https://defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com"
    "/runtimes/rnaharness/invocations",
)
REGION = os.environ.get("WO_RNA_CLOUD_REGION", "cn-southwest-2")
TIMEOUT = 120
RESULT_CHARS = 2500

# 19 tools available on the cloud runtime, grouped for the model.
TOOL_NAMES = (
    "lab_run, lab_status, lab_files, vienna, rhofold, ncbp, gatsite, gemorna, "
    "rnadvisor, rna_identify, rna_fetch, mirna_resolve, gene_resolve, id_map, "
    "taxonomy_resolve, rfam_scan, tool_literature_search, tool_evidence_lookup, "
    "tool_citation_verify"
)

_SPEC = ToolSpec(
    name="rna_cloud",
    description=(
        "Call a cloud-hosted RNA research tool (RNAHarness on Huawei Cloud). "
        "Use when you need: RNA sequence/accession identification (rna_identify, "
        "rna_fetch), miRNA/gene/taxon resolution and ID mapping (mirna_resolve, "
        "gene_resolve, id_map, taxonomy_resolve), RNA secondary/tertiary structure "
        "prediction and binding-site tools (vienna, rhofold, ncbp, gatsite, "
        "gemorna, rnadvisor; use lab_run/lab_status/lab_files for long jobs), "
        "Rfam family scan (rfam_scan), or literature/evidence lookup "
        "(tool_literature_search, tool_evidence_lookup, tool_citation_verify). "
        "Available tools: " + TOOL_NAMES + ". "
        "Pass the exact tool name and a params object matching that tool's schema. "
        "Long jobs: lab_run returns a run_id immediately; poll with lab_status; "
        "fetch outputs with lab_files. An empty result includes coverage and is "
        "not evidence of absence. Never invent tool output."
    ),
    parameters={
        "type": "object",
        "properties": {
            "tool": {"type": "string", "description": "Exact tool name from the list above."},
            "params": {
                "type": "object",
                "description": "Arguments for that tool. Use 'symbol' for gene_resolve, "
                               "'sequence' for rna_identify/rhofold/rfam_scan, "
                               "'name' for mirna_resolve/taxonomy_resolve, "
                               "'mirna'+'gene' for literature tools.",
            },
        },
        "required": ["tool", "params"],
    },
)


def _creds() -> tuple[str, str]:
    ak = os.environ.get("HUAWEICLOUD_SDK_AK", "").strip()
    sk = os.environ.get("HUAWEICLOUD_SDK_SK", "").strip()
    if ak and sk:
        return ak, sk
    # The dev-machine service runs under the `dev` user; read its user env.
    import subprocess
    out = subprocess.run(
        ["powershell", "-NoProfile", "-Command",
         "$a=[Environment]::GetEnvironmentVariable('HUAWEICLOUD_SDK_AK','User');"
         "$s=[Environment]::GetEnvironmentVariable('HUAWEICLOUD_SDK_SK','User');"
         "Write-Output ($a+'|'+$s)"],
        capture_output=True, text=True, timeout=20,
    ).stdout.strip()
    if "|" not in out:
        raise ToolError("Huawei Cloud AK/SK not configured")
    ak, sk = out.split("|", 1)
    if not ak or not sk:
        raise ToolError("Huawei Cloud AK/SK empty")
    return ak, sk


def _signed_call(payload: dict) -> str:
    ak, sk = _creds()
    try:
        from apig_sdk import signer
    except ImportError:
        raise ToolError("apig_sdk not installed in the agent environment")

    sig = signer.Signer(algorithm="V11-HMAC-SHA256", region_id=REGION)
    sig.Key, sig.Secret = ak, sk
    body = json.dumps(payload, ensure_ascii=False)
    headers = {
        "Content-Type": "application/json",
        "X-Sdk-Content-Sha256": "UNSIGNED-PAYLOAD",
        # MUST participate in the signature, otherwise the gateway returns 401.
        "x-hw-agentarts-session-id": str(uuid.uuid4()),
    }
    req = signer.HttpRequest("POST", API_URL, headers, body)
    sig.Sign(req)

    with httpx.Client(trust_env=False, timeout=TIMEOUT, follow_redirects=False) as client:
        resp = client.request(
            req.method, f"{req.scheme}://{req.host}{req.uri}",
            headers=req.headers, content=req.body,
        )
    if resp.status_code != 200:
        raise ToolError(f"cloud runtime HTTP {resp.status_code}: {resp.text[:200]}")
    try:
        data = resp.json()
    except Exception:
        raise ToolError(f"cloud runtime returned non-JSON: {resp.text[:200]}")

    inner = data.get("data")
    if isinstance(inner, dict) and "ok" in inner:
        if not inner.get("ok"):
            err = inner.get("error") or {}
            raise ToolError(
                f"tool error {err.get('code', '?')}: {str(err.get('message', ''))[:200]}"
            )
        data = inner.get("data")
    return json.dumps(data, ensure_ascii=False, default=str)


@dataclass
class RNACloudTool(Tool):
    spec = _SPEC

    def call(self, args: dict[str, Any]) -> str:
        tool = args.get("tool")
        params = args.get("params", {})
        if not isinstance(tool, str) or not tool.strip():
            raise ToolError("tool must be a non-empty string")
        if not isinstance(params, dict):
            raise ToolError("params must be an object")
        text = _signed_call({"tool": tool.strip(), "params": params})
        return truncate_for_llm(text, limit=RESULT_CHARS)


def register_rna_cloud_tools(tools) -> None:
    """Register into a GroupScopedTools registry (idempotent)."""
    if tools.get(_SPEC.name) is None:
        tools.register(RNACloudTool())
