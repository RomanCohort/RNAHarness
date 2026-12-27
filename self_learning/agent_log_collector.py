#!/usr/bin/env python3
"""Incrementally export Open WebUI chat + tool-call telemetry to JSONL.

Reads the webui.db read-only; never writes to it. Records one line per
assistant message, embedding each tool call (name, args, duration, status,
error) plus the user prompt excerpt. State file holds the last seen id/time.
"""
import json
import os
import sqlite3
import sys
from datetime import datetime, timezone
from pathlib import Path

DB = Path(os.getenv("OWUI_DB", "/var/lib/open-webui/webui.db"))
OUT = Path(os.getenv("AGENT_LOG_DIR", "/var/lib/rnaharness-proto/agent-logs"))
STATE = OUT / "collector_state.json"
LOG = OUT / "chat_events.jsonl"
MAX_TEXT = 600          # prompt / result excerpt per record
MAX_ARGS = 400


def load_state():
    try:
        return json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def save_state(data):
    OUT.mkdir(parents=True, exist_ok=True)
    tmp = STATE.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    tmp.chmod(0o600)
    os.replace(str(tmp), str(STATE))


def excerpt(value, limit):
    if value is None:
        return ""
    if isinstance(value, (dict, list)):
        text = json.dumps(value, ensure_ascii=False)
    else:
        text = str(value)
    return text[:limit] + ("…" if len(text) > limit else "")


def output_text(item):
    chunks = []
    for block in item.get("content") or []:
        if isinstance(block, dict) and block.get("type") in ("text", "output_text"):
            chunks.append(str(block.get("text") or ""))
    return "".join(chunks)


def main():
    conn = sqlite3.connect("file:{}?mode=ro".format(DB), uri=True, timeout=15)
    state = load_state()
    last_created = int(state.get("last_created", 0))
    seen = set(state.get("seen_ids", []))
    rows = conn.execute(
        "SELECT id, chat_id, role, content, output, model_id, created_at, updated_at "
        "FROM chat_message WHERE created_at >= ? ORDER BY created_at, id",
        (max(0, last_created - 2),),
    ).fetchall()
    conn.close()

    OUT.mkdir(parents=True, exist_ok=True)
    added = 0
    with LOG.open("a", encoding="utf-8") as fh:
        for mid, chat_id, role, content, output, model_id, created_at, updated_at in rows:
            if mid in seen:
                continue
            if role != "assistant" or not output:
                continue
            try:
                items = json.loads(output)
            except (ValueError, TypeError):
                continue
            if not isinstance(items, list) or not any(
                isinstance(i, dict) and i.get("type") == "function_call" for i in items
            ):
                continue

            calls = []
            results = {}
            for item in items:
                if not isinstance(item, dict):
                    continue
                if item.get("type") == "function_call_output":
                    results[item.get("call_id")] = item
            for item in items:
                if not isinstance(item, dict) or item.get("type") != "function_call":
                    continue
                call_id = item.get("call_id")
                result = results.get(call_id, {})
                err = ""
                if result.get("status") == "failed" or item.get("status") == "failed":
                    err = excerpt(result.get("output") or item.get("execution_error"), 300)
                calls.append({
                    "name": item.get("name"),
                    "arguments": excerpt(item.get("arguments"), MAX_ARGS),
                    "duration_s": round(float(item.get("duration")), 2) if item.get("duration") else None,
                    "status": result.get("status") or item.get("status"),
                    "tool_type": item.get("tool_type"),
                    "error": err,
                })
            rec = {
                "ts": datetime.fromtimestamp(created_at, timezone.utc).astimezone().isoformat(timespec="seconds"),
                "message_id": mid,
                "chat_id": chat_id,
                "model_id": model_id,
                "user_prompt": excerpt(content, MAX_TEXT),
                "assistant_final": excerpt(
                    "".join(output_text(i) for i in items if isinstance(i, dict) and i.get("type") == "message"),
                    MAX_TEXT,
                ),
                "tool_calls": calls,
            }
            fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            added += 1
            seen.add(mid)

    LOG.chmod(0o600)
    state["last_created"] = max([last_created] + [r[6] for r in rows]) if rows else last_created
    state["seen_ids"] = sorted(seen)[-500:]
    save_state(state)
    print("{}: added {} assistant records ({} seen)".format(
        datetime.now().astimezone().isoformat(timespec="seconds"), added, len(seen)))


if __name__ == "__main__":
    sys.exit(main())
