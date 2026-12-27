#!/usr/bin/env python3
"""Summarize exported tool-call telemetry: failure counts, p50/p95 latency."""
import json
import os
import statistics
from collections import defaultdict
from pathlib import Path

LOG = Path(os.getenv("AGENT_LOG_DIR", "/var/lib/rnaharness-proto/agent-logs")) / "chat_events.jsonl"


def main():
    if not LOG.exists():
        print("no log yet:", LOG)
        return
    stats = defaultdict(lambda: {"total": 0, "failed": 0, "times": [], "errors": []})
    rows = 0
    for line in LOG.read_text(encoding="utf-8").splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        rows += 1
        for call in rec.get("tool_calls", []):
            s = stats[call["name"]]
            s["total"] += 1
            if call.get("status") == "failed":
                s["failed"] += 1
                if call.get("error"):
                    s["errors"].append(call["error"])
            if call.get("duration_s") is not None:
                s["times"].append(call["duration_s"])
    print("conversations with tool calls: {}".format(rows))
    print("{:<42} {:>6} {:>7} {:>8} {:>8}".format("tool", "calls", "failed", "p50_s", "p95_s"))
    for name, s in sorted(stats.items(), key=lambda x: -x[1]["total"]):
        times = sorted(s["times"])
        p50 = times[len(times) // 2] if times else 0
        p95 = times[int(len(times) * 0.95)] if times else 0
        print("{:<42} {:>6} {:>7} {:>8.1f} {:>8.1f}".format(str(name)[:42], s["total"], s["failed"], p50, p95))
        if s["failed"] and s["errors"]:
            print("    e.g. " + s["errors"][-1].replace("\n", " ")[:180])


if __name__ == "__main__":
    main()
