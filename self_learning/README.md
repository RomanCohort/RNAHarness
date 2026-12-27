# Continuous literature learner and agent telemetry

Scripts deployed on the RNAHarness prototype host (Linux, user `open-webui`,
base directory `/var/lib/rnaharness-proto`). They are standard-library-only
Python 3 scripts; no third-party packages are required.

## `daily_learner.py`

A 10-minute systemd timer (`rnaharness-learn.timer`, `OnCalendar=*:0/10:00`,
`RandomizedDelaySec=30`, `Persistent=true`) runs one tick:

1. Read `learner_config.json` (research `direction` + `seed_queries`) and
   `learner_state.json` (`query_pool`, `query_index`, `ticks`, `last_tick`).
2. Pick one rotating query angle and call MCP `opensearch_search` with
   `save_to_kb=true` over `pubmed`, `europepmc`, `arxiv`, `openalex`,
   `crossref`, `doaj`. `doc_id = sha256(title+url+text)` deduplicates hits.
3. Compare `documents.created_at` to only accept documents added in this tick.
   If nothing new arrived, skip the digest (no noise).
4. When new documents exist, ask the configured OpenAI-compatible LLM for a
   four-part Chinese digest (new leads / relation to direction / items to
   verify / next angles) and store it via MCP `knowledge_ingest` with
   `metadata.kind=daily_digest`.
5. Every 12 ticks, the LLM reads existing KB titles and proposes up to 6 new
   query angles (pool capped at 40), so the search space expands on its own.

State, logs, and structured events live under `LEARN_BASE`
(default `/var/lib/rnaharness-proto`): `learner_state.json`, `learner.log`,
`learner_events.jsonl`. `learner.lock` uses `flock` to prevent overlapping
ticks; `last_tick` makes retries within the same minute idempotent. Prompts
explicitly frame candidates as leads, not verified evidence. Change the
research direction by editing `learner_config.json` only.

Configurable environment variables: `LEARN_BASE`, `RNAHARNESS_KB_DB`,
`LEARN_MCP_URL` (default `http://127.0.0.1:3070/mcp`),
`LEARN_LLM_URL` (default `http://127.0.0.1:8096/v1/chat/completions`),
`LEARN_LLM_MODEL` (default `qwen4`).

Example `learner_config.json`:

```json
{
  "direction": "LNP-mRNA 疫苗 · 多表位抗原设计：脂质纳米颗粒递送、mRNA 序列与抗原表位筛选",
  "seed_queries": [
    "lipid nanoparticle mRNA multi-epitope vaccine",
    "LNP mRNA vaccine antigen design immunogenicity"
  ]
}
```

Run manually as the service user:

```bash
su -s /bin/bash open-webui -c \
  "/opt/rnaharness-proto/venv/bin/python /opt/rnaharness-proto/daily_learner.py"
```

## `agent_log_collector.py` and `agent_log_report.py`

`rnaharness-agentlog.timer` (`OnCalendar=*:0/10:05`) runs the collector every
10 minutes. It opens `OWUI_DB` (default `/var/lib/open-webui/webui.db`)
strictly read-only (`mode=ro`) and incrementally exports assistant messages
containing `function_call` blocks from `chat_message.output` to
`AGENT_LOG_DIR/chat_events.jsonl` (mode 600). Each line carries the user
prompt excerpt, model ID, and per-tool name / arguments / duration / status /
error. `collector_state.json` stores `last_created` plus the last 500 seen
message IDs, so re-runs are idempotent.

`agent_log_report.py` summarizes `chat_events.jsonl` by tool: call count,
failures, p50/p95 latency, and a sample error. Override its input path with
`AGENT_LOG_DIR` (defaults to `/var/lib/rnaharness-proto/agent-logs`).

Neither script modifies Open WebUI itself. `/etc/logrotate.d/rnaharness-agentlog`
rotates `chat_events.jsonl`, `learner_events.jsonl`, and `learner.log` weekly
(8 compressed copies, `copytruncate`, `su open-webui open-webui`).
