"""Submit or resume a local demo task and verify the archived receipt."""

import argparse
import hashlib
import json
import time
from pathlib import Path

import httpx


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8787)
    parser.add_argument("--tokens-file", type=Path, default=Path(".rnaharness-demo/tokens.json"))
    parser.add_argument("--key", default="example-1")
    parser.add_argument("--submit-only", action="store_true", help="print the task ID without waiting for a worker")
    parser.add_argument("--cpu-cores", type=int, default=1)
    parser.add_argument("--gpu-count", type=int, choices=(0, 1), default=0, help="simulated GPU requirement")
    args = parser.parse_args()
    resources = {"cpu_cores": args.cpu_cores, "gpu_count": args.gpu_count}
    input_ref = "art_demo_001@1"
    with httpx.Client(base_url=f"http://127.0.0.1:{args.port}", trust_env=False) as http:
        if http.get("/health").raise_for_status().json().get("mode") != "project":
            raise SystemExit("Start the gateway in project mode.")
        token = json.loads(args.tokens_file.read_text(encoding="utf-8"))["alice"]
        http.headers["Authorization"] = f"Bearer {token}"
        submitted = http.post(
            "/v1/projects/A/tasks",
            headers={"Idempotency-Key": args.key},
            json={"tool": "demo.checksum", "input_refs": [input_ref], "resources": resources},
        ).raise_for_status()
        task_id = submitted.json()["task_id"]
        print(f"task {task_id}", flush=True)
        if args.submit_only:
            return
        last_reason = None
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            task = http.get(f"/v1/tasks/{task_id}").raise_for_status().json()
            if task["state"] == "done":
                break
            if task["state"] in {"cancelled", "failed", "unknown"}:
                raise SystemExit(task["cancel_reason"] or task["wait_reason"] or task["state"])
            reason = task["wait_reason"]
            if reason and reason != "waiting_for_worker" and reason != last_reason:
                print(f"waiting: {reason}", flush=True)
            last_reason = reason
            time.sleep(0.2)
        else:
            raise SystemExit(f"Still pending ({last_reason or 'running'}). Run again with the same key.")

        if not task["artifact_id"]:
            raise SystemExit("Task completed. The current project grant does not include receipt access.")
        path = "/v1/artifacts/" + task["artifact_id"]
        receipt = http.get(path).raise_for_status()
        lineage = http.get(path + "/lineage").raise_for_status().json()
        expected = hashlib.sha256(f"synthetic A {input_ref}\n".encode()).hexdigest()
        if not (
            hashlib.sha256(receipt.content).hexdigest() == task["digest"] == lineage["digest"]
            and receipt.json() == {"input_ref": input_ref, "sha256": expected}
            and lineage["input_sha256"] == expected
            and lineage["task_id"] == task_id
            and lineage["project_id"] == "A"
            and lineage["resources"] == resources
        ):
            raise SystemExit("Receipt verification failed.")
        print(f"verified {task['artifact_id']} sha256={task['digest']} worker={lineage['worker_id']}")
        if lineage["node_id"]:
            print(f"executed on {lineage['node_id']}, published on {lineage['publication_node_id']}")


if __name__ == "__main__":
    main()
