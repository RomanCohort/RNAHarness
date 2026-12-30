"""Search, review and explicitly export local demo documents with one account."""

import argparse
import hashlib
import json
import os
import re
import sys
from pathlib import Path

import httpx


def object_id(value: str) -> str:
    if not re.fullmatch(r"[a-f0-9]{32}", value):
        raise argparse.ArgumentTypeError("expected a 32-character ID")
    return value


def verify(doc: dict, project: str, expected: str) -> bytes:
    data = doc["text"].encode("utf-8")
    if (
        doc["project_id"] != project
        or doc["document_id"] != expected
        or doc["size_bytes"] != len(data)
        or hashlib.sha256(data).hexdigest() != doc["digest"]
    ):
        raise SystemExit("Document verification failed.")
    return data


def run(http: httpx.Client, args: argparse.Namespace) -> dict:
    root = f"/v1/projects/{args.project}/knowledge/"
    if args.action == "search":
        # Queries stay out of URLs and command-line arguments.
        query = sys.stdin.readline(82).rstrip("\r\n")
        return http.post(root + "search", json={"query": query, "limit": args.limit}).raise_for_status().json()
    if args.action == "summarize":
        payload = {"document_ids": args.documents, "session_id": args.session}
        return http.post(root + "summaries", json=payload).raise_for_status().json()
    if args.action == "export":
        if os.path.lexists(args.output):
            raise SystemExit("Choose a new output file.")
        doc = http.post(root + "documents/" + args.id + "/export", json={}).raise_for_status().json()
        data = verify(doc, args.project, args.id)
        fd = os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode=0o600)
        with os.fdopen(fd, "wb") as out:
            out.write(data)
        return {key: doc[key] for key in ("export_id", "document_id", "version", "digest", "size_bytes")}
    kind = {"read": "documents", "summary": "summaries", "session": "sessions", "citation": "citations"}[args.action]
    result = http.get(root + kind + "/" + args.id).raise_for_status().json()
    if args.action == "read":
        verify(result, args.project, args.id)
    elif args.action == "citation":
        source = object_id(result["document_id"])
        doc = http.get(root + "documents/" + source).raise_for_status().json()
        verify(doc, args.project, source)
        if (
            result["citation_id"] != args.id
            or result["digest"] != doc["digest"]
            or result["version"] != doc["version"]
            or result["project_id"] != args.project
            or not 0 <= result["start"] < result["end"] <= len(doc["text"])
            or result["quote"] != doc["text"][result["start"] : result["end"]]
        ):
            raise SystemExit("Citation verification failed.")
        result["verified"] = True
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--project", required=True)
    parser.add_argument("--token-file", required=True, type=Path, help="one new-actor credential")
    actions = parser.add_subparsers(dest="action", required=True)
    search = actions.add_parser("search", help="read one literal query from standard input")
    search.add_argument("--limit", type=int, default=10)
    summary = actions.add_parser("summarize")
    summary.add_argument("documents", nargs="+", type=object_id)
    summary.add_argument("--session", type=object_id)
    for action in ("read", "export", "summary", "citation", "session"):
        command = actions.add_parser(action)
        command.add_argument("id", type=object_id)
        if action == "export":
            command.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.project):
        parser.error("Invalid project.")
    try:
        credentials = json.loads(args.token_file.read_text(encoding="utf-8"))
        if not isinstance(credentials, dict) or len(credentials) != 1:
            parser.error("Use a single account file issued by new-actor.")
        token = next(iter(credentials.values()))
        if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_-]{43}", token):
            parser.error("Invalid account file.")
        with httpx.Client(base_url=f"http://127.0.0.1:{args.port}", trust_env=False, follow_redirects=False) as http:
            if http.get("/health").raise_for_status().json().get("mode") != "project":
                raise SystemExit("Start the gateway in project mode.")
            http.headers["Authorization"] = f"Bearer {token}"
            print(json.dumps(run(http, args), ensure_ascii=False, indent=2))
    except httpx.HTTPStatusError as exc:
        raise SystemExit(f"Request failed (HTTP {exc.response.status_code}).") from None
    except (httpx.RequestError, OSError, ValueError, KeyError, TypeError, argparse.ArgumentTypeError):
        raise SystemExit("Check the local gateway, input files and response format.") from None


if __name__ == "__main__":
    main()
