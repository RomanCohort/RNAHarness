"""Unified ASGI entrypoint for RNAHarness on AgentArts runtime.

AgentArts runtime invokes ``POST /invocations`` and health-checks
``GET /ping``.  A Model Context Protocol gateway needs a *different*
endpoint, ``POST /mcp``.  Both live on the same port here so one container
can serve the runtime contract and act as an MCP target at the same time.

Routing:
    GET  /ping          -> AgentArts liveness probe
    POST /invocations   -> AgentArts agent entrypoint (dispatch by "tool")
    POST /mcp           -> streamable-http MCP endpoint (stdio tools + all)
    GET  /              -> plain description, so a bare hit is not a 404

The MCP servers themselves are the ones already in ``rnaharness/servers``;
this module only re-mounts their FastMCP instances onto one Starlette app.
"""

from __future__ import annotations

import ipaddress
import json
import os
import re
import time
from typing import Any

from starlette.applications import Starlette
from starlette.responses import JSONResponse
from starlette.routing import Mount, Route

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from rnaharness.servers import amber_mcp, evidence_mcp, lab_mcp, local_mcp, medical_mcp

# ── one FastMCP instance that fans in the three existing servers ──────────
# Each server module already declares its tools on its own FastMCP object.
# We re-register those tool functions on a single instance so an MCP client
# only needs one connection.  Tool objects are copied, not re-implemented.

STARTED_AT = int(time.time())
VERSION = "0.1.0"
ALLOWED_HOSTS_ENV = "RNAHARNESS_ALLOWED_HOSTS"
_DEFAULT_ALLOWED_HOSTS = (
    "defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com",
    "defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com:*",
    "localhost",
    "localhost:*",
    "127.0.0.1",
    "127.0.0.1:*",
    "[::1]",
    "[::1]:*",
)
_HOST_LABEL = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?$")


def _parse_allowed_host(entry: str) -> str:
    """Validate one Host-header value from the explicit allowlist."""
    value = entry.strip()
    if not value:
        raise ValueError("empty host")

    if value.startswith("["):
        closing = value.find("]")
        if closing < 0:
            raise ValueError("unterminated IPv6 literal")
        host = value[1:closing]
        suffix = value[closing + 1 :]
        if suffix and not suffix.startswith(":"):
            raise ValueError("invalid IPv6 host suffix")
        port = suffix[1:] if suffix else None
        try:
            host = str(ipaddress.IPv6Address(host))
        except ValueError as exc:
            raise ValueError("invalid IPv6 literal") from exc
        normalized_host = f"[{host}]"
    else:
        if value.count(":") > 1:
            raise ValueError("IPv6 literals must be bracketed")
        host, separator, port_value = value.partition(":")
        port = port_value if separator else None
        if not host or "*" in host:
            raise ValueError("host wildcards are not allowed")
        try:
            host = str(ipaddress.IPv4Address(host))
        except ValueError:
            labels = host.split(".")
            if any(not _HOST_LABEL.fullmatch(label) for label in labels):
                raise ValueError("invalid hostname")
        normalized_host = host.lower()

    if port == "*":
        return f"{normalized_host}:*"
    if port is not None:
        if not port.isdecimal() or not 1 <= int(port) <= 65535:
            raise ValueError("invalid port")
        return f"{normalized_host}:{port}"
    return normalized_host


def _parse_allowed_hosts(raw: str | None) -> list[str]:
    """Parse the env override, failing closed for empty or malformed input."""
    if raw is None:
        hosts = list(_DEFAULT_ALLOWED_HOSTS)
        runtime_host = os.environ.get("HOSTNAME", "").strip()
        if runtime_host:
            hosts.extend((runtime_host, f"{runtime_host}:*"))
        return [_parse_allowed_host(host) for host in hosts]
    if not raw.strip():
        raise ValueError(f"{ALLOWED_HOSTS_ENV} must not be empty")

    hosts: list[str] = []
    for index, entry in enumerate(raw.split(","), start=1):
        try:
            host = _parse_allowed_host(entry)
        except ValueError as exc:
            raise ValueError(
                f"{ALLOWED_HOSTS_ENV} has an invalid entry at position {index}: {exc}"
            ) from exc
        if host not in hosts:
            hosts.append(host)
    return hosts


def _build_mcp() -> FastMCP:
    unified = FastMCP(
        "rnaharness",
        log_level=os.environ.get("RNAHARNESS_LOG_LEVEL", "WARNING"),
        instructions=(
            "RNA research harness. Three tool groups: "
            "lab_* (MCP adapters for server-forwarded dev-machine compute workers; "
            "long jobs return a run_id, poll lab_status), "
            "entity tools (sequence/accession -> identifiers, rfam_scan), "
            "literature tools (search/lookup/citation check), and public medical "
            "evidence tools (PubMed, ClinicalTrials.gov, openFDA). "
            "Never treat an empty result as evidence of absence; coverage is reported."
        ),
        stateless_http=True,
        streamable_http_path="/mcp",
        transport_security=TransportSecuritySettings(
            enable_dns_rebinding_protection=False,
            allowed_hosts=_parse_allowed_hosts(os.environ.get(ALLOWED_HOSTS_ENV)),
        ),
    )
    for module in (lab_mcp, local_mcp, evidence_mcp, medical_mcp, amber_mcp):
        server = getattr(module, "server", None)
        if server is None:
            continue
        for tool in _iter_tools(server):
            # add_tool(fn) loses decorator-level descriptions on mcp 1.30.
            # Preserve the source Tool metadata so AgentArts can choose tools.
            unified.add_tool(
                tool.fn,
                name=tool.name,
                title=tool.title,
                description=tool.description,
                annotations=tool.annotations,
                icons=tool.icons,
                meta=tool.meta,
            )
    return unified


def _iter_tools(server: Any):
    """Yield the original Tool objects from a FastMCP instance.

    ``add_tool`` takes a plain function, but decorator metadata lives on the
    Tool object. Yield both so unified registration preserves descriptions.
    """
    manager = getattr(server, "_tool_manager", None)
    if manager is None:
        return
    for tool in getattr(manager, "_tools", {}).values():
        if getattr(tool, "fn", None) is not None:
            yield tool


# ── AgentArts contract ────────────────────────────────────────────────────


async def ping(request):
    return JSONResponse(
        {
            "status": "Healthy",
            "time_of_last_update": STARTED_AT,
            "version": VERSION,
        }
    )


async def invocations(request):
    """AgentArts entrypoint.

    Accepts either a direct tool call or a plain message.  A tool call looks
    like ``{"tool": "lab_run", "params": {...}}``; anything else is answered
    with the tool inventory so a caller can discover what is available
    without speaking MCP.
    """
    try:
        payload = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": {"code": "BAD_JSON"}}, status_code=400)

    if not isinstance(payload, dict):
        return JSONResponse({"ok": False, "error": {"code": "BAD_PAYLOAD"}}, status_code=400)

    tool_name = payload.get("tool") or payload.get("name")
    if not tool_name:
        return JSONResponse(
            {
                "ok": True,
                "data": {
                    "message": "RNAHarness runtime. Call a tool via POST /mcp, "
                    "or pass {\"tool\":..., \"params\":...} here.",
                    "tools": sorted(_tool_names()),
                },
                "error": None,
                "provenance": {"source": "rnaharness", "version": VERSION},
                "evidence": None,
            }
        )

    params = payload.get("params") or payload.get("arguments") or {}
    if not isinstance(params, dict):
        return JSONResponse({"ok": False, "error": {"code": "BAD_PARAMS"}}, status_code=400)

    try:
        result = _to_jsonable(await _UNIFIED.call_tool(tool_name, params))
    except Exception as exc:  # surfaced as structured error, never swallowed
        return JSONResponse(
            {
                "ok": False,
                "data": None,
                "error": {"code": type(exc).__name__, "message": str(exc)},
                "provenance": {"source": "rnaharness", "version": VERSION},
                "evidence": None,
            },
            status_code=200,
        )

    return JSONResponse(
        {
            "ok": True,
            "data": result,
            "error": None,
            "provenance": {"source": "rnaharness", "version": VERSION},
            "evidence": None,
        }
    )


def _tool_names() -> list[str]:
    try:
        return sorted(_UNIFIED._tool_manager._tools.keys())
    except Exception:
        return []


def _to_jsonable(result: Any) -> Any:
    """Unwrap MCP content blocks into plain JSON.

    ``call_tool`` returns ``TextContent``/``ImageContent`` objects, which the
    JSON encoder cannot serialise.  The RNAHarness tools all answer with a
    JSON envelope in a single text block, so we parse that back to a dict
    rather than handing the caller a doubly-encoded string.
    """
    items = result if isinstance(result, (list, tuple)) else [result]
    out = []
    for item in items:
        text = getattr(item, "text", None)
        if text is None:
            out.append(str(item))
            continue
        try:
            out.append(json.loads(text))
        except (json.JSONDecodeError, TypeError):
            out.append(text)
    if len(out) == 1:
        return out[0]
    return out


# ── app assembly ──────────────────────────────────────────────────────────

_UNIFIED = _build_mcp()

# streamable_http_app() must run before session_manager exists.
_MCP_APP = _UNIFIED.streamable_http_app()

app = Starlette(
    routes=[
        Route("/ping", ping),
        Route("/invocations", invocations, methods=["POST"]),
        Mount("/", app=_MCP_APP),
    ],
    # Starlette wants a lifespan *callable*, not the context manager itself.
    lifespan=lambda _app: _UNIFIED.session_manager.run(),
)


def main() -> None:
    import uvicorn

    uvicorn.run(
        app,
        host=os.environ.get("HOST", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8080")),
        log_level=os.environ.get("RNAHARNESS_LOG_LEVEL", "info").lower(),
    )


if __name__ == "__main__":
    main()
