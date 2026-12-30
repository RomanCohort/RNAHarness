# 在本机跑通一项项目任务

这个示例用两个隔离项目、一份专用 SQLite 账本和独立进程演示异步执行。Worker 只计算预置合成文本的 SHA-256。整个运行过程不需要模型、外部服务、真实数据或 GPU。

```text
示例客户端 → TypeScript Gateway (8787) → FastAPI (8765) → SQLite ← 本地 Worker
           ← 项目 SSE 事件流             ← 状态和归档
```

想验证节点授权、心跳、模拟 GPU 占用与失联改派，可以在独立账本上运行[双节点调度演示](NODE-SCHEDULING.zh-CN.md)。本页的命令适用于尚未登记任何节点的账本。新回执保存在账本旁的受控目录。权限、迁移和恢复见[归档回执指南](ARTIFACTS.zh-CN.md)。

## 首次启动

在仓库根目录使用 Python 3.12 和 Node.js 24。以下命令使用 Bash。每个新终端都要进入同一目录并激活同一个虚拟环境。已有环境可以跳过创建步骤。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[core]" pytest
npm --prefix gateway ci
npm --prefix gateway run build
python -m rnaharness.core init-demo --tokens-file .rnaharness-demo/tokens.json
```

初始化只执行一次。程序拒绝覆盖凭据文件，也不会重置已有账号。请保护 `.rnaharness-demo/` 目录。凭据文件包含三个演示账号的明文令牌，账本只保存令牌摘要。不要上传该目录。省略 `--tokens-file` 会将凭据写到标准输出。

在三个终端中分别启动以下进程。Gateway 和核心服务都只监听 `127.0.0.1`。

```bash
# 终端 1
python -m rnaharness.core serve

# 终端 2
RNAHARNESS_CORE_URL=http://127.0.0.1:8765 npm --prefix gateway start

# 终端 3
python -m rnaharness.core worker --worker-id local-1
```

PowerShell 用户可以用 `.\.venv\Scripts\Activate.ps1` 激活环境，在终端 2 先运行 `$env:RNAHARNESS_CORE_URL = "http://127.0.0.1:8765"`，再运行 `npm --prefix gateway start`。

在第四个终端运行示例。脚本以 Alice 的身份向 A 项目提交任务，下载回执，并核对输入、输出和来源记录。输出中应先出现任务号，随后出现 `verified` 和产物编号。

```bash
python examples/project_task.py
python examples/project_task.py
python examples/project_task.py --key example-2
```

前两次使用相同的键，应看到相同的任务号和产物编号。第三次使用新键，会得到另一份归档。相同输入生成相同内容摘要。客户端等待 15 秒后退出不会取消后台任务，可以用原键继续查询。

## HTTP 约定

项目模式提供以下任务和归档接口、[限时代理交接接口](HANDOVER.zh-CN.md)、[项目知识检索与撤权接口](KNOWLEDGE.zh-CN.md)和 `GET /health`。健康检查只表示 Gateway 已启动。业务请求都需在 `Authorization` 请求头中携带 `Bearer <令牌>`，请勿把令牌放进 URL。Gateway 拒绝查询参数及超过 16 KiB 的请求体。核心服务离线时新请求返回 503。

| 方法和路径 | 行为 |
|---|---|
| `POST /v1/projects/{p}/tasks` | 带 `Idempotency-Key`，任务及创建事件一起落库后返回 202 和 `task_id`。同项目、同账号、同键重发复用任务，变更有效输入返回 409 |
| `GET /v1/projects/{p}/tasks` | 返回同一数据库快照中的 `tasks` 和 `last_event_id` |
| `GET /v1/tasks/{id}` | 查询当前状态、尝试次数、等待原因、取消权限及可见产物 |
| `POST /v1/tasks/{id}/cancel` | 空请求体。排队时直接取消，执行中返回 202 和 `cancel_requested`，等 Worker 确认后进入 `cancelled`。失联且无法确认时进入 `unknown`，需人工核查 |
| `GET /v1/projects/{p}/events` | 按项目订阅 SSE。事件只包含事件编号、类型、任务号和时间。需要结果时另行鉴权读取 |
| `GET /v1/artifacts/{id}` | 读取 JSON 回执。原始响应字节的 SHA-256 应等于任务中的 `digest` |
| `GET /v1/artifacts/{id}/lineage` | 返回输入版本与摘要、提交人、工具版本、尝试次数、执行与发布各自的 Worker、租约编号和时间 |

提交示例见 [project_task.py](../examples/project_task.py)。幂等键允许 1 到 128 个 ASCII 字母、数字或 `._:-`。请求体只接受固定工具和一个项目内的版本引用。后三个字段可省略。单机默认模式下它们固定为示例值。受管模式支持选择资源数量，优先级和超时值仍固定。

```json
{
  "tool": "demo.checksum",
  "input_refs": ["art_demo_001@1"],
  "resources": {"gpu_count": 0, "cpu_cores": 1},
  "priority": "P2",
  "timeout_seconds": 300
}
```

A、B 各自持有 `art_demo_001@1` 和 `art_demo_002@1`，同名输入内容不同。缺少或无效身份返回 401，无权访问与不存在的对象都返回 404。额外字段、其他工具和超出范围的资源配置返回 422。

## 断线、撤权与恢复

- 先读项目快照，再用其中的 `last_event_id` 作为 SSE 请求头 `Last-Event-ID`。收到事件后保存最后处理成功的 `id`。重连只补发该事件之后的记录。省略游标或传 `0` 从头读取。切换项目请单独保存游标。收到 409 和 `snapshot_required` 时重新获取快照。
- Alice 是 A 的成员，Bob 是 B 的成员，Carol 对 A 只读。成员只能取消自己提交的任务。运行 `python -m rnaharness.core revoke A alice` 会切断 Alice 对 A 的访问。每次读取与事件轮询都会复核授权，空闲流约每 200 毫秒检查一次。已交给项目的任务继续执行，结果仍归 A。Carol 可以查看。运行 `python -m rnaharness.core grant A alice member` 恢复项目成员资格后需重新订阅。如果还应允许下载和查看来源，另行运行 `python -m rnaharness.core artifact-access A alice allow`。授权变更、旧连接被阻断及归档归属可在本地 `project_audit` 表中核对。
- 可以先停掉 Worker 再提交任务，观察 `queued` 和 `waiting_for_worker`。重启服务并复用同一本地数据库即可继续。只有这个无副作用的模拟工具允许在租约失效后重试。已落库的步骤可以由新 Worker 接手发布，执行者与发布者分别留痕。

## 验证与回退

```bash
python -m pytest -q tests/test_project_store.py tests/test_project_gateway.py
python -m pytest -q -s tests/test_project_gateway.py -k concurrent
npm --prefix gateway test
```

并发用例覆盖本地、受管和可选的 gRPC Worker 模式。每次在本机启动两个 Worker 和 20 个客户端，提交 200 个不同任务并重发 20 次。测试核对任务、归档、事件及数据库完整性，并打印提交确认延迟的 p95。受管模式还检查每个模拟节点的占用时段互不重叠。该数据仅供本机对比，物理双节点和真实 GPU 仍需另行验收。

演示使用独立的 `.rnaharness-demo/tasks.sqlite3`。初始化会在任务账本上增加项目、授权、事件游标、审计和归档表，并启用 WAL。请使用本机磁盘，避免与旧进程共用数据库。备份时先停掉所有写入者，并保留整个目录。备份应包括 `.rnaharness-demo/tasks.sqlite3.artifacts/`。当前没有自动清理事件或企业身份接入。

回退时停止三个进程，清除 `RNAHARNESS_CORE_URL` 后重启 Gateway 即恢复原聊天入口。项目模式关闭聊天、会话目录和内核调用。回退不会删除演示账本。
