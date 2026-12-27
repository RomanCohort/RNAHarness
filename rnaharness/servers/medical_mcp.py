"""medical_mcp — public medical database APIs exposed as MCP tools.

The first release covers four evidence surfaces that need no private API key:

  PubMed                literature search and summaries
  ClinicalTrials.gov    registered clinical studies
  openFDA label         regulatory drug label facts
  openFDA event         spontaneous adverse-event report counts

All tools return the shared RNAHarness envelope.  API hits are retrieval
evidence: PubMed hits are not proof of a mechanism, trial registration is not
proof of efficacy, and openFDA event reports do not establish causation.
"""
from __future__ import annotations

import time
from typing import Any
from urllib.parse import quote

import requests
from mcp.server.fastmcp import FastMCP

from .. import envelope as env

PUBMED_ESEARCH = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
PUBMED_ESUMMARY = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi"
CLINICAL_TRIALS = "https://clinicaltrials.gov/api/v2/studies"
FDA_LABEL = "https://api.fda.gov/drug/label.json"
FDA_EVENT = "https://api.fda.gov/drug/event.json"

TIMEOUT = (5, 25)
MAX_LIMIT = 20
FDA_COUNT_FIELDS = {
    "reaction": "patient.reaction.reactionmeddrapt.exact",
    "drug": "patient.drug.medicinalproduct.exact",
    "indication": "patient.drug.drugindication.exact",
}

_SESSION = requests.Session()
_SESSION.trust_env = False
_SESSION.headers.update({
    "Accept": "application/json",
    "User-Agent": "RNAHarness-AgentArts-MCP/1.0 (educational research)",
})

server = FastMCP(
    "medical_mcp",
    log_level="WARNING",
    instructions=(
        "Public medical evidence tools. Use PubMed for literature hits, "
        "ClinicalTrials.gov for registered studies, and openFDA for label "
        "or adverse-event signals. Retrieved records are evidence leads; "
        "state the source and evidence boundary in the answer. "
        "Every result is {ok,data,error,provenance,evidence}."
    ),
)


def _int_arg(value: Any, name: str, low: int, high: int) -> int:
    try:
        number = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if not low <= number <= high:
        raise ValueError(f"{name} must be between {low} and {high}")
    return number


def _text(value: Any, limit: int = 1200) -> str:
    if value is None:
        return ""
    if isinstance(value, list):
        value = "; ".join(str(item) for item in value)
    text = str(value).strip()
    return text[:limit] + ("…" if len(text) > limit else "")


def _error_detail(payload: Any, status: int) -> dict:
    if isinstance(payload, dict):
        message = payload.get("error") or payload.get("message") or payload.get("detail")
    else:
        message = payload
    return {"http_status": status, "message": _text(message, 500)}


def _get_json(
    source: str,
    url: str,
    params: dict[str, Any],
    started: float,
) -> tuple[Any | None, dict | None]:
    """Fetch JSON and return either (payload, None) or (None, error envelope)."""
    prov = env.provenance(source, snapshot="live", started_at=started,
                          api_url=url, query=params)
    try:
        response = _SESSION.get(url, params=params, timeout=TIMEOUT)
    except requests.Timeout:
        return None, env.err(env.TIMEOUT, f"{source} request timed out", prov)
    except requests.RequestException as exc:
        return None, env.err(env.NETWORK_ERROR, _text(exc, 300), prov)

    status = getattr(response, "status_code", 0)
    if status != 200:
        try:
            payload = response.json()
        except ValueError:
            payload = getattr(response, "text", "")
        code = {
            400: env.BAD_REQUEST,
            401: env.UNAUTHORIZED,
            403: env.FORBIDDEN,
            404: env.NOT_FOUND,
            429: env.QUOTA_EXHAUSTED,
        }.get(status, env.BACKEND_UNAVAILABLE if status >= 500 else env.UNKNOWN)
        return None, env.err(code, f"{source} returned HTTP {status}", prov,
                             detail=_error_detail(payload, status))

    try:
        return response.json(), None
    except ValueError:
        return None, env.err(env.UNKNOWN, f"{source} returned invalid JSON", prov)


def _invalid(message: str, started: float, source: str) -> dict:
    return env.err(env.INVALID_PARAMS, message,
                   env.provenance(source, snapshot="live", started_at=started))


@server.tool(description=(
    "检索 PubMed 文献并返回 PMID、标题、期刊、日期和 DOI/PMCID。"
    "use_when: 需要外部文献补充 RNA/基因/疾病问题的证据。"
    "not_for: 判断机制是否成立；命中只代表检索结果，需要人工或本地证据库核实。"
))
def medline_search(
    term: str,
    retmax: int = 5,
    sort: str = "relevance",
    mindate: str = "",
    maxdate: str = "",
) -> dict:
    """Search PubMed and summarize the returned records."""
    started = time.monotonic()
    source = "pubmed"
    if not term.strip():
        return _invalid("term is required", started, source)
    try:
        retmax = _int_arg(retmax, "retmax", 1, MAX_LIMIT)
    except ValueError as exc:
        return _invalid(str(exc), started, source)

    sort_value = {"relevance": "relevance", "date": "pub date"}.get(sort.strip().lower())
    if sort_value is None:
        return _invalid("sort must be relevance or date", started, source)

    search_params: dict[str, Any] = {
        "db": "pubmed",
        "term": term.strip(),
        "retmax": retmax,
        "retmode": "json",
        "sort": sort_value,
    }
    if mindate.strip() or maxdate.strip():
        search_params["datetype"] = "pdat"
        if mindate.strip():
            search_params["mindate"] = mindate.strip()
        if maxdate.strip():
            search_params["maxdate"] = maxdate.strip()

    payload, error = _get_json(source, PUBMED_ESEARCH, search_params, started)
    if error:
        return error
    result = (payload or {}).get("esearchresult", {})
    ids = [str(item) for item in result.get("idlist", [])][:retmax]
    if not ids:
        return env.ok({
            "count": int(result.get("count") or 0),
            "records": [],
            "note": "当前检索条件没有命中 PubMed 记录",
        }, env.provenance(source, snapshot="live", started_at=started,
                          api_url=PUBMED_ESEARCH, query=search_params))

    summary_params = {"db": "pubmed", "id": ",".join(ids), "retmode": "json"}
    summary, error = _get_json(source, PUBMED_ESUMMARY, summary_params, started)
    if error:
        return error
    records = []
    result_map = (summary or {}).get("result", {})
    for pmid in ids:
        item = result_map.get(pmid, {})
        article_ids = {
            entry.get("idtype"): entry.get("value")
            for entry in item.get("articleids", [])
            if isinstance(entry, dict)
        }
        authors = [a.get("name", "") for a in item.get("authors", [])[:5]]
        records.append({
            "pmid": pmid,
            "title": _text(item.get("title")),
            "journal": _text(item.get("source"), 200),
            "pubdate": _text(item.get("pubdate"), 50),
            "authors": authors,
            "doi": article_ids.get("doi"),
            "pmcid": article_ids.get("pmc") or article_ids.get("pmcid"),
            "url": f"https://pubmed.ncbi.nlm.nih.gov/{pmid}/",
        })
    return env.ok({
        "count": int(result.get("count") or 0),
        "records": records,
    }, env.provenance(source, snapshot="live", started_at=started,
                      api_url=PUBMED_ESUMMARY, query=summary_params))


@server.tool(description=(
    "检索 ClinicalTrials.gov 注册研究，返回 NCT ID、状态、阶段和链接。"
    "use_when: 需要判断疾病、靶点或药物是否已有临床研究。"
    "not_for: 证明疗效；注册记录只说明研究存在及其登记状态。"
))
def clinical_trials_search(
    condition: str = "",
    intervention: str = "",
    term: str = "",
    status: str = "",
    phase: str = "",
    page_size: int = 5,
) -> dict:
    """Search registered clinical trials."""
    started = time.monotonic()
    source = "clinicaltrials.gov"
    if not any((condition.strip(), intervention.strip(), term.strip())):
        return _invalid("condition, intervention or term is required", started, source)
    try:
        page_size = _int_arg(page_size, "page_size", 1, MAX_LIMIT)
    except ValueError as exc:
        return _invalid(str(exc), started, source)

    params: dict[str, Any] = {
        "format": "json",
        "pageSize": page_size,
        "countTotal": "true",
    }
    if condition.strip():
        params["query.cond"] = condition.strip()
    if intervention.strip():
        params["query.intr"] = intervention.strip()
    if term.strip():
        params["query.term"] = term.strip()
    if status.strip():
        params["filter.overallStatus"] = status.strip().upper()

    phase_value = phase.strip().upper()
    if phase_value:
        if phase_value.isdigit():
            phase_value = f"PHASE{phase_value}"
        allowed = {
            "EARLY_PHASE1", "PHASE1", "PHASE2", "PHASE3", "PHASE4", "NA",
        }
        if phase_value not in allowed:
            return _invalid(f"unsupported phase: {phase}", started, source)
        params["filter.advanced"] = f"AREA[Phase]{phase_value}"

    payload, error = _get_json(source, CLINICAL_TRIALS, params, started)
    if error:
        return error
    studies = []
    for study in (payload or {}).get("studies", [])[:page_size]:
        section = study.get("protocolSection", {}) if isinstance(study, dict) else {}
        identity = section.get("identificationModule", {})
        status_module = section.get("statusModule", {})
        design = section.get("designModule", {})
        nct_id = identity.get("nctId", "")
        studies.append({
            "nct_id": nct_id,
            "title": _text(identity.get("briefTitle")),
            "overall_status": status_module.get("overallStatus"),
            "phases": design.get("phases", []),
            "study_type": design.get("studyType"),
            "enrollment": (design.get("enrollmentInfo") or {}).get("count"),
            "last_update": status_module.get("studyLastUpdateDateStruct", {})
                           .get("date"),
            "url": f"https://clinicaltrials.gov/study/{nct_id}" if nct_id else "",
        })
    return env.ok({
        "total_count": (payload or {}).get("totalCount"),
        "studies": studies,
    }, env.provenance(source, snapshot="live", started_at=started,
                      api_url=CLINICAL_TRIALS, query=params))


def _escape_fda_search(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


@server.tool(description=(
    "查询 openFDA 药物标签中的适应症、警示、作用机制和有效期。"
    "use_when: 需要监管标签层面的药物事实。"
    "not_for: 诊疗建议；openFDA 明确声明结果未经临床验证。"
))
def fda_drug_label(drug: str, limit: int = 1) -> dict:
    """Fetch a concise openFDA drug-label summary."""
    started = time.monotonic()
    source = "openfda.label"
    if not drug.strip():
        return _invalid("drug is required", started, source)
    try:
        limit = _int_arg(limit, "limit", 1, 5)
    except ValueError as exc:
        return _invalid(str(exc), started, source)

    params = {
        "search": f'openfda.generic_name:"{_escape_fda_search(drug.strip())}"',
        "limit": limit,
    }
    payload, error = _get_json(source, FDA_LABEL, params, started)
    if error:
        return error

    labels = []
    for item in (payload or {}).get("results", []):
        openfda = item.get("openfda", {}) if isinstance(item, dict) else {}
        labels.append({
            "generic_name": openfda.get("generic_name", []),
            "brand_name": openfda.get("brand_name", []),
            "manufacturer": openfda.get("manufacturer_name", []),
            "indications_and_usage": _text(item.get("indications_and_usage")),
            "warnings": _text(item.get("warnings")),
            "mechanism_of_action": _text(item.get("mechanism_of_action")),
            "effective_time": item.get("effective_time"),
            "spl_id": item.get("spl_id"),
        })
    meta = (payload or {}).get("meta", {})
    return env.ok({
        "labels": labels,
        "disclaimer": meta.get("disclaimer", ""),
        "license": meta.get("license", ""),
    }, env.provenance(source, snapshot=meta.get("last_updated", "live"),
                      started_at=started, api_url=FDA_LABEL, query=params))


@server.tool(description=(
    "统计 openFDA 自发报告中的药物不良事件信号，返回高频反应/药物/适应症计数。"
    "use_when: 需要药物安全信号或数据探索线索。"
    "not_for: 因果判断或发生率估计；自发报告存在漏报和重复报告。"
))
def fda_drug_event_signal(
    drug: str,
    limit: int = 10,
    count_field: str = "reaction",
) -> dict:
    """Aggregate openFDA adverse-event reports for a drug."""
    started = time.monotonic()
    source = "openfda.event"
    if not drug.strip():
        return _invalid("drug is required", started, source)
    try:
        limit = _int_arg(limit, "limit", 1, MAX_LIMIT)
    except ValueError as exc:
        return _invalid(str(exc), started, source)
    field = FDA_COUNT_FIELDS.get(count_field.strip().lower())
    if field is None:
        return _invalid(
            "count_field must be reaction, drug or indication",
            started, source,
        )

    params = {
        "search": f'patient.drug.medicinalproduct:"{_escape_fda_search(drug.strip())}"',
        "count": field,
        "limit": limit,
    }
    payload, error = _get_json(source, FDA_EVENT, params, started)
    if error:
        return error
    meta = (payload or {}).get("meta", {})
    results = [
        {"term": row.get("term"), "count": row.get("count")}
        for row in (payload or {}).get("results", [])
    ]
    return env.ok({
        "drug": drug.strip(),
        "count_field": count_field.strip().lower(),
        "signals": results,
        "disclaimer": meta.get("disclaimer", ""),
        "note": "自发报告计数，仅作为安全信号线索，不能推断因果关系或发生率",
    }, env.provenance(source, snapshot=meta.get("last_updated", "live"),
                      started_at=started, api_url=FDA_EVENT, query=params))


def main() -> None:
    server.run()


if __name__ == "__main__":
    main()
