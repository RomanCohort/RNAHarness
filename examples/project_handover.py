"""Perform one reviewed handover action through the local project gateway."""

import argparse
import hashlib
import json
import re
from pathlib import Path

import httpx


def object_id(value: str) -> str:
    if not re.fullmatch(r"[a-f0-9]{32}", value):
        raise argparse.ArgumentTypeError("expected a 32-character object ID")
    return value


def show(http: httpx.Client, path: str) -> dict:
    status = http.get(path).raise_for_status().json()
    if "manifest" in status:
        manifest = status["manifest"]
        data = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if (
            hashlib.sha256(data.encode()).hexdigest() != status["manifest_digest"]
            or manifest["transfer_id"] != status["transfer_id"]
            or path != "/v1/transfers/" + status["transfer_id"]
            or manifest["valid_until"] != status["valid_until"]
        ):
            raise SystemExit("Manifest verification failed.")
    return status


def review(http: httpx.Client, path: str, artifact: str) -> dict:
    status = show(http, path)
    manifest = status.get("manifest")
    if not manifest or status["state"] not in {"active", "accepted"}:
        raise SystemExit("No active delegation.")
    inventory = manifest["inventory"]
    selected = next((row for row in inventory["results"] if row["artifact_id"] == artifact), None)
    if not selected:
        raise SystemExit("Receipt outside this manifest.")
    original = next(row for row in inventory["inputs"] if row["task_id"] == selected["task_id"])
    resource = path + "/artifacts/" + artifact
    response = http.get(resource).raise_for_status()
    lineage = http.get(resource + "/lineage").raise_for_status().json()
    if not (
        all(lineage[key] == value for key, value in selected.items())
        and lineage["project_id"] == manifest["project_id"]
        and lineage["input_ref"] == original["input_ref"]
        and lineage["input_sha256"] == original["digest"]
        and len(response.content) == selected["size_bytes"]
        and hashlib.sha256(response.content).hexdigest() == selected["digest"]
        and response.json() == {"input_ref": original["input_ref"], "sha256": original["digest"]}
    ):
        raise SystemExit("Receipt verification failed.")
    return {
        "verified": True,
        "manifest_digest": status["manifest_digest"],
        "artifact_id": artifact,
        "artifact_digest": selected["digest"],
        "lineage": lineage,
    }


def run(http: httpx.Client, args: argparse.Namespace) -> dict:
    if args.action == "request":
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", args.project):
            raise SystemExit("Invalid project.")
        path = f"/v1/projects/{args.project}/transfers"
        return http.post(path, json={"authorization_id": args.case}).raise_for_status().json()
    path = f"/v1/transfers/{args.case}"
    if args.action == "show":
        return show(http, path)
    if args.action == "review":
        return review(http, path, args.artifact_id)
    payload = {"manifest_digest": args.manifest_digest}
    if args.action == "accept":
        payload.update(artifact_id=args.artifact_id, artifact_digest=args.artifact_digest)
        return http.post(path + "/receipt", json=payload).raise_for_status().json()
    return http.post(path + "/" + args.action, json=payload).raise_for_status().json()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--token-file", type=Path, required=True, help="one new-actor credential")
    commands = parser.add_subparsers(dest="action", required=True)
    for action in ("request", "show", "approve", "review", "accept", "revoke"):
        command = commands.add_parser(action)
        if action == "request":
            command.add_argument("project")
        command.add_argument("case", type=object_id)
        if action in ("approve", "revoke", "accept"):
            command.add_argument("manifest_digest")
        if action in ("review", "accept"):
            command.add_argument("artifact_id", type=object_id)
        if action == "accept":
            command.add_argument("artifact_digest")
    args = parser.parse_args()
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
    except (httpx.RequestError, OSError, ValueError, KeyError, StopIteration, TypeError):
        raise SystemExit("Check the local gateway, credential file and response format.") from None


if __name__ == "__main__":
    main()
