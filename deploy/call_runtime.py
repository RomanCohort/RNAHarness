"""调用部署在华为云 AgentArts 的 RNAHarness runtime（已验证可用）。

关键坑：x-hw-agentarts-session-id 必须参与 V11 签名（出现在 SignedHeaders 里）。
agentarts-sdk 0.1.11 的 `agentarts invoke` 没有做到这一点，会 401。
必须用华为云官方 apig_sdk 签名，并把 session-id 放进签名前的 headers。

用法：
  python call_runtime.py                      # 列工具
  python call_runtime.py tool params.json     # 调工具
"""
import json
import os
import pathlib
import sys
import uuid

import requests

# 官方签名 SDK，从 https://support.huaweicloud.com/devg-apisign/api-sign-sdk-python.html 下载
SDK_DIR = pathlib.Path(os.environ.get(
    "APIG_SDK_DIR",
    "apig-sdk",
))
sys.path.insert(0, str(SDK_DIR))
from apig_sdk import signer

API_URL = os.environ.get(
    "RNAHARNESS_URL",
    "https://defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com"
    "/runtimes/rnaharness/invocations",
)
REGION = "cn-southwest-2"


def _load_creds():
    ak = os.environ.get("HUAWEICLOUD_SDK_AK", "").strip()
    sk = os.environ.get("HUAWEICLOUD_SDK_SK", "").strip()
    if ak and sk:
        return ak, sk
    import subprocess
    out = subprocess.run(
        ["powershell", "-NoProfile", "-Command",
         "$a=[Environment]::GetEnvironmentVariable('HUAWEICLOUD_SDK_AK','User');"
         "$s=[Environment]::GetEnvironmentVariable('HUAWEICLOUD_SDK_SK','User');"
         "Write-Output ($a+'|'+$s)"],
        capture_output=True, text=True,
    ).stdout.strip()
    return tuple(out.split("|", 1))


def invoke(payload: dict, session_id: str | None = None) -> dict:
    ak, sk = _load_creds()
    sig = signer.Signer(algorithm="V11-HMAC-SHA256", region_id=REGION)
    sig.Key, sig.Secret = ak, sk
    session_id = session_id or str(uuid.uuid4())

    body = json.dumps(payload, ensure_ascii=False)
    headers = {
        "Content-Type": "application/json",
        "X-Sdk-Content-Sha256": "UNSIGNED-PAYLOAD",
        "x-hw-agentarts-session-id": session_id,   # 必须参与签名
    }
    req = signer.HttpRequest("POST", API_URL, headers, body)
    sig.Sign(req)

    r = requests.request(
        method=req.method,
        url=f"{req.scheme}://{req.host}{req.uri}",
        headers=req.headers,
        data=req.body,
        timeout=(5, 90),
    )
    r.raise_for_status()
    return r.json()


if __name__ == "__main__":
    if len(sys.argv) >= 3:
        payload = {
            "tool": sys.argv[1],
            "params": json.loads(pathlib.Path(sys.argv[2]).read_text(encoding="utf-8")),
        }
    else:
        payload = {"message": "list tools"}
    print(json.dumps(invoke(payload), ensure_ascii=False, indent=2))
