#!/usr/bin/env python3
"""Continuous literature learner for the RNAHarness prototype.

Runs on a 10-minute timer. Each tick explores ONE rotating query angle (never
repeating the same batch), saves new abstracts into the evidence KB, and asks
gemma4 for a compact digest only when genuinely new documents arrived. Every
12 ticks the model proposes fresh query angles from the direction and the
titles already in the KB, so the search space keeps expanding on its own.
"""
import fcntl
import json
import os
import sqlite3
import sys
import time
import urllib.request
from datetime import datetime
from pathlib import Path

BASE = Path(os.getenv("LEARN_BASE", "/var/lib/rnaharness-proto"))
CONFIG = BASE / "learner_config.json"
STATE = BASE / "learner_state.json"
LOCK = BASE / "learner.lock"
LOG = BASE / "learner.log"
EVENTS_LOG = BASE / "learner_events.jsonl"
DB = Path(os.getenv("RNAHARNESS_KB_DB", "/var/lib/rnaharness-proto/kb.sqlite3"))
MCP_URL = os.getenv("LEARN_MCP_URL", "http://127.0.0.1:3070/mcp")
LLM_URL = os.getenv("LEARN_LLM_URL", "http://127.0.0.1:8096/v1/chat/completions")
LLM_MODEL = os.getenv("LEARN_LLM_MODEL", "qwen4")
SOURCES = ["pubmed", "europepmc", "arxiv", "openalex", "crossref", "doaj"]
PER_QUERY = 5
POOL_CAP = 40
EXPAND_EVERY = 12
LLM_TIMEOUT = 300
MCP_TIMEOUT = 180


def log(msg):
    line = f"{datetime.now():%Y-%m-%d %H:%M:%S} {msg}"
    print(line, flush=True)
    try:
        with LOG.open("a", encoding="utf-8") as fh:
            fh.write(line + "\n")
    except OSError:
        pass


def event(**fields):
    """Append one structured JSON line for offline analysis; never break the tick."""
    fields.setdefault("ts", datetime.now().astimezone().isoformat(timespec="seconds"))
    try:
        with EVENTS_LOG.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(fields, ensure_ascii=False, default=str) + chr(10))
    except OSError:
        pass


def load_json(path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return default


def save_json(path, data):
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")
    os.replace(str(tmp), str(path))


def mcp_call(name, arguments, req_id=1):
    payload = {"jsonrpc": "2.0", "id": req_id, "method": "tools/call",
               "params": {"name": name, "arguments": arguments}}
    req = urllib.request.Request(
        MCP_URL, data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "Accept": "application/json, text/event-stream"},
        method="POST")
    with urllib.request.urlopen(req, timeout=MCP_TIMEOUT) as resp:
        result = json.load(resp)
    if result.get("error"):
        raise RuntimeError(f"MCP error: {result['error']}")
    return json.loads(result["result"]["content"][0]["text"])


def llm_chat(messages, max_tokens=900):
    payload = {"model": LLM_MODEL, "messages": messages,
               "max_tokens": max_tokens, "temperature": 0.2, "stream": False}
    req = urllib.request.Request(
        LLM_URL, data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "Authorization": "Bearer local"},
        method="POST")
    with urllib.request.urlopen(req, timeout=LLM_TIMEOUT) as resp:
        data = json.load(resp)
    return data["choices"][0]["message"]["content"].strip()


def recent_titles(limit=25):
    try:
        conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
        rows = conn.execute("SELECT title FROM documents ORDER BY created_at DESC LIMIT ?", (limit,)).fetchall()
        conn.close()
        return [r[0] for r in rows]
    except sqlite3.Error:
        return []


def is_new(doc_id, tick_ts):
    try:
        conn = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
        row = conn.execute("SELECT created_at FROM documents WHERE doc_id=?", (doc_id,)).fetchone()
        conn.close()
        return bool(row and row[0] >= tick_ts)
    except sqlite3.Error:
        return False


def expand_pool(state, direction):
    titles = recent_titles()
    sample = "\n".join(f"- {t[:140]}" for t in titles[:18])
    prompt = (
        "你在为一个持续学习的文献助手规划下一批检索角度。\n"
        f"研究方向：{direction}\n"
        f"知识库里已有的论文标题（不要重复这些主题）：\n{sample}\n\n"
        "请提出 6 个新的英文检索式，聚焦尚未覆盖的子方向（例如递送材料、抗原设计方法、"
        "免疫评价、特定病原体或肿瘤类型）。只输出一行一个查询式，不要编号或解释，每个 6-14 个词。"
    )
    try:
        text = llm_chat([{"role": "user", "content": prompt}], max_tokens=400)
        queries = [line.strip("- *.\t") for line in text.splitlines() if line.strip()]
        clean = [q for q in queries if 8 <= len(q) <= 160 and q not in state["query_pool"]][:6]
        if clean:
            state["query_pool"] = (state["query_pool"] + clean)[-POOL_CAP:]
            log(f"gemma4 扩展了 {len(clean)} 个新查询角度，池大小 {len(state['query_pool'])}")
    except Exception as exc:
        log(f"查询池扩展失败: {exc}")


def write_digest(direction, items, tick):
    lines = []
    for i, item in enumerate(items, 1):
        lines.append(
            f"[{i}] {item.get('title','')} | {item.get('source','')} | {item.get('date','')}\n"
            f"链接: {item.get('url') or item.get('abs_url') or ''}\n"
            f"摘要: {str(item.get('abstract',''))[:900]}"
        )
    prompt = (
        "你是 LNP-mRNA 多表位疫苗方向的文献学习助手。以下是刚检索到的新论文摘要，"
        "它们是候选线索，不是已核实证据。\n\n"
        f"研究方向：{direction}\n\n" + "\n\n".join(lines) + "\n\n"
        "写一份短中文学习记录，严格四段：\n"
        "1. 新增线索：每条注明 [编号]，只复述摘要明确写出的内容。\n"
        "2. 与本方向的关系：涉及 LNP 递送 / mRNA 设计 / 多表位抗原的分别点出。\n"
        "3. 需核实：摘要无法确认的实验结论、剂量、模型等，不要写成事实。\n"
        "4. 下一步角度：1-2 个值得追踪的检索方向。\n"
        "禁止编造摘要之外的数字、结论或来源；不使用未给出的文献。"
    )
    return llm_chat([{"role": "user", "content": prompt}], max_tokens=1100)


def main():
    lock_fh = LOCK.open("w")
    try:
        fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        log("上一跳仍在运行，跳过本次")
        return 0
    try:
        cfg = load_json(CONFIG, {})
        direction = str(cfg.get("direction", "")).strip()
        seeds = [str(q) for q in (cfg.get("seed_queries") or []) if str(q).strip()]
        if len(direction) < 4:
            log("未配置研究方向，退出")
            return 2
        tick = datetime.now().strftime("%Y-%m-%dT%H:%M")
        state = load_json(STATE, {})
        if state.get("last_tick") == tick:
            return 0
        if not state.get("query_pool"):
            state.update(query_pool=seeds or [direction], query_index=0, ticks=0, total_new_docs=0)
        pool = state["query_pool"]
        query = pool[state.get("query_index", 0) % len(pool)]
        state["query_index"] = (state.get("query_index", 0) + 1) % len(pool)
        state["ticks"] = state.get("ticks", 0) + 1
        state["last_tick"] = tick
        save_json(STATE, state)
        tick_ts = time.time() - 5
        log(f"第 {state['ticks']} 跳 | 角度[{state['query_index']}/{len(pool)}]: {query[:70]}")
        rec = {"tick": state["ticks"], "query": query, "query_index": state["query_index"],
               "pool_size": len(pool)}
        t0 = time.monotonic()

        try:
            result = mcp_call("opensearch_search", {
                "query": query, "sources": SOURCES,
                "max_results": PER_QUERY, "save_to_kb": True,
            })
            rec["search_s"] = round(time.monotonic() - t0, 2)
        except Exception as exc:
            rec.update(outcome="search_failed", error=str(exc),
                       search_s=round(time.monotonic() - t0, 2))
            event(**rec)
            log(f"检索失败: {exc}")
            return 1
        saved = result.get("saved_to_kb") or []
        fresh = [d for d in saved if is_new(d, tick_ts)]
        items = [i for i in (result.get("items") or []) if isinstance(i, dict) and i.get("abstract")]
        if not fresh:
            log(f"命中 {len(items)} 条，无新文献（全部去重），跳过 digest")
            rec.update(outcome="no_new", hits=len(items), new_docs=0)
            if state["ticks"] % EXPAND_EVERY == 0:
                expand_pool(state, direction)
            state["last_finished"] = datetime.now().isoformat(timespec="seconds")
            save_json(STATE, state)
            event(**rec)
            return 0

        log(f"命中 {len(items)} 条，新入库 {len(fresh)} 篇 → 交给 gemma4 写 digest")
        rec.update(hits=len(items), new_docs=len(fresh))
        t1 = time.monotonic()
        try:
            digest = write_digest(direction, items[:PER_QUERY], tick)
            rec["digest_s"] = round(time.monotonic() - t1, 2)
        except Exception as exc:
            rec.update(outcome="digest_failed", error=str(exc),
                       digest_s=round(time.monotonic() - t1, 2))
            event(**rec)
            log(f"digest 生成失败: {exc}")
            return 1
        if len(digest) < 60:
            rec.update(outcome="digest_short", error="digest < 60 chars")
            event(**rec)
            log("digest 太短，疑似失败，跳过")
            return 1
        evidence = mcp_call("knowledge_ingest", {
            "title": f"学习记录 {tick} · {direction}",
            "text": digest,
            "source_id": "learn-tick-" + tick,
            "metadata": {"kind": "daily_digest", "direction": direction,
                         "tick": tick, "model": LLM_MODEL,
                         "source_item_ids": [str(i.get("id") or "") for i in items[:PER_QUERY]]},
            "snapshot": tick[:10],
        }, req_id=900)
        rec.update(outcome="ok", digest_id=evidence.get("doc_id"),
                   new_docs_total=state.get("total_new_docs", 0) + len(fresh))
        event(**rec)
        state["last_digest_doc"] = evidence.get("doc_id")
        state["total_new_docs"] = state.get("total_new_docs", 0) + len(fresh)
        state["last_finished"] = datetime.now().isoformat(timespec="seconds")
        save_json(STATE, state)
        log(f"完成：digest {evidence.get('doc_id')}，累计新增 {state['total_new_docs']} 篇")
        if state["ticks"] % EXPAND_EVERY == 0:
            expand_pool(state, direction)
        return 0
    finally:
        fcntl.flock(lock_fh, fcntl.LOCK_UN)


if __name__ == "__main__":
    sys.exit(main())
