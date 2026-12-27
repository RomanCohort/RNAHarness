# RNAHarness on Huawei Cloud AgentArts (deployed)

RNAHarness 的 19 个工具已部署在华为云 AgentArts Runtime，运行状态 `READY`。

## 线上信息

| 项 | 值 |
|---|---|
| Runtime | `rnaharness` (v3) |
| Runtime ID | `3fefb781-a12c-48cf-bb8a-b6edcad6c526` |
| 区域 | `cn-southwest-2` |
| 架构 | `arm64`（租户未开 x86） |
| 镜像 | `swr.cn-southwest-2.myhuaweicloud.com/agentarts-cnso2-clfrl6ky-org/agent_rnaharness:latest` |
| 数据面 | `https://defaultgw-ga3tmobzme.cn-southwest-2.huaweicloud-agentarts.com/runtimes/rnaharness/invocations` |
| 容器 | Debian bookworm arm64 + Python 3.11.2，mcp 1.30.0 |
| 数据 | `entities.sqlite` (104.4 MB) + `evidence.sqlite` (2.9 MB) 打进镜像 |

## 怎么调用

**必须用华为云官方 `apig_sdk` 签名，且 `x-hw-agentarts-session-id` 必须参与签名。**

这是踩了一整天坑的地方：`agentarts invoke` 和任何漏掉 session-id 的手工签名都会 401。
文档：https://support.huaweicloud.com/api-agentarts/agentarts_07_0033.html

```bash
# 列工具
python call_runtime.py

# 调工具（params 写在 JSON 文件里）
python call_runtime.py gene_resolve params.json
```

`call_runtime.py` 已验证可用。签名 SDK 放在 `apig-sdk` 环境变量指定的目录，
默认是下载解压的 `ApiGateway-python-sdk-2.0.7`。

Python 里直接调用：

```python
from call_runtime import invoke
result = invoke({"tool": "gene_resolve", "params": {"symbol": "TP53"}})
```

## 已实测的工具

| 工具 | 状态 | 备注 |
|---|---|---|
| `gene_resolve` | ✅ | TP53 → HGNC:11998 / ENSG00000141510 |
| `mirna_resolve` | ✅ | hsa-miR-21-5p → MIMAT0000076 |
| `rna_identify` | ✅ | 返回结构化 coverage |
| `tool_literature_search` | ✅ | 文献检索 |
| `tool_evidence_lookup` | ✅ | 结构化证据 |
| `lab_status` / `lab_files` | ✅ | 对不存在的 run 返回 `not_found`，正确 |
| `rna_fetch` / `taxonomy_resolve` | ⚠️ | 参数需匹配库里实际 accession/taxon |
| `rfam_scan` | ❌ | 容器里缺 `Rfam.cm` 和 Infernal `cmscan`，返回 `dependency_missing` |
| `lab_run` / vienna 等 | ⚠️ | 需要 `ROMANCOHORT_API_KEY`（已注入，未逐个测） |
| `tool_citation_verify` | ⚠️ | 参数格式待调 |

注意文献工具名前缀是 `tool_`：`tool_literature_search`、`tool_evidence_lookup`、`tool_citation_verify`。

## 本目录内容

```
Dockerfile              arm64 构建（基于 docker import 的 arm-base:bookworm）
server.py               统一入口：/ping + /invocations + /mcp（19 个工具）
call_runtime.py         已验证的调用脚本（正确签名）
.agentarts_config.yaml  PREFIX_MATCH + ARM64 + ROMANCOHORT_API_KEY
rnaharness/             源码副本（从开发机复制）
gen_handoff.py          生成 install.ps1
handoff/install.ps1     开发机上一键部署脚本
qh.py                   经服务器反向隧道在开发机执行命令
tunnel_via_server.sh    常驻隧道（本机 22022 → 服务器 → 开发机）
```

## 踩过的坑（重要）

1. **签名必须包含 `x-hw-agentarts-session-id`**，否则网关 `x-auth-result: failed` → 401。
2. **租户未开 x86**：第一次 deploy 报 `AgentArts.03000009 x86 architecture is not enabled`，改 arm64。
3. **服务未激活**：第二次报 `AgentArts.03008001 runtime service is not activated`，控制台开通后解决。
4. **开发机 Docker 拉不了镜像**：`wincred` 在非交互会话报 `logon session does not exist`。
   解法：TUNA 下 Debian arm64 rootfs → `docker import arm-base:bookworm` → Dockerfile `FROM arm-base:bookworm`。
5. **Docker 构建必须 `--network host`**，否则容器解析不了 PyPI，`pip install` 挂死。
6. **`gen_handoff.py` 曾硬编码 Dockerfile**，导致改磁盘文件无效。已改为从磁盘读。
7. **PowerShell `$ErrorActionPreference='Stop'` + pip 进度写 stderr** → 误判失败。已改 `Continue`。
8. **`rich` 往 GBK 控制台写 `✗` 会崩** → 启动脚本加 `PYTHONIOENCODING=utf-8`。
9. **API Key 必须平台自动生成**（控制台 URN 点进去拿），自己注册 credential provider 是给容器内 agent 换第三方 key 用的，不是入站调用 key。

## 已知限制

- MCP Runtime `rnaharness-mcp` 已通过网关验证：`tools/list` 与 `tools/call`
  均可调用；MCP 层关闭 DNS rebinding Host 检查，因为 AgentArts 网关会改写
  Host，Runtime 入口仍由 IAM 签名保护。
- `rfam_scan` 在容器里缺 Infernal + Rfam.cm，需要的话得重做镜像（+1.5 GB）。
- 云上多了一个之前误建的 `rnaharness-cli` API key 凭据提供者，可在控制台删除。

## 清理

```bash
# 经服务器隧道在开发机执行
python qh.py "schtasks /delete /tn agentarts_deploy /f"
# 控制台删 runtime 和 SWR 仓库
```
