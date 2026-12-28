# 让独立 Worker 通过双向 TLS 领取任务

这个演示把 SQLite 留在核心服务所在的主机。每个 Worker 只需要服务地址、自己的证书和私钥，以及用于验证服务端的 CA 证书。项目白名单、资源上限和任务租约时长由管理员设定。示例只运行 `demo.checksum`，计算预置合成文本的 SHA-256。GPU 数量用于调度模拟。

```text
项目客户端 → Gateway (8789) → 项目 API (8768) ─┐
                                             ├─ 同一份核心账本
独立 Worker → 双向 TLS → Worker gRPC (8767) ──┘
```

## 1. 准备核心服务和两个身份

在仓库根目录使用 Bash、Python 3.12 和 Node.js 24。每个终端都要激活虚拟环境。已有环境可跳过创建步骤。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[core,worker]" pytest requests
npm --prefix gateway ci
npm --prefix gateway run build
```

以下初始化命令只运行一次。用独立的演示账本，避免影响[本机节点演示](NODE-SCHEDULING.zh-CN.md)。

```bash
python -m rnaharness.core --db .rnaharness-demo/rpc.db init-demo --tokens-file .rnaharness-demo/rpc.tokens.json
python -m rnaharness.core --db .rnaharness-demo/rpc.db register-node primary --project A --cpu-cores 4 --gpu-count 1 --cost-ms 10
python -m rnaharness.core --db .rnaharness-demo/rpc.db register-node standby --project A --cpu-cores 4 --gpu-count 1 --cost-ms 150
python -m rnaharness.worker_rpc init-demo-tls --out .rnaharness-demo/tls --node primary --node standby
python -m rnaharness.worker_rpc enroll --db .rnaharness-demo/rpc.db --cert .rnaharness-demo/tls/node-primary/cert.pem
python -m rnaharness.worker_rpc enroll --db .rnaharness-demo/rpc.db --cert .rnaharness-demo/tls/node-standby/cert.pem
```

`init-demo-tls` 拒绝覆盖已有目录。证书有效期为七天，服务端证书只覆盖 `127.0.0.1` 和 `localhost`，签发用的 CA 私钥仅在生成时保留在内存中。请保护整个 `.rnaharness-demo/` 目录。绑定身份只用公开的客户端证书。

| 进程 | 应提供的文件 |
|---|---|
| 项目 API 和管理命令 | 演示账本、SQLite 辅助文件和 `rpc.db.artifacts/` |
| gRPC 服务 | 同一份账本、归档目录和 `tls/server/` |
| primary Worker | 仅 `tls/node-primary/` 里的 `ca.pem`、`cert.pem`、`key.pem` |
| standby Worker | 仅 `tls/node-standby/` 中的三个文件 |
| 示例客户端 | `rpc.tokens.json` |

同一账号下的多个终端方便复现流程，文件权限隔离仍由操作系统负责。独立安装 Worker 时，只需安装包的 `[worker]` 依赖，使用该节点自己的目录，无需复制账本、归档目录、项目令牌或其他身份的私钥。归档目录在首份回执发布时创建，备份和恢复见[归档回执指南](ARTIFACTS.zh-CN.md)。

## 2. 启动服务和 Worker

在五个终端中依次启动以下进程，每条命令占一个终端。这里所有端口都只绑定本机回环地址。Gateway 没有转发 Worker 接口。

```bash
python -m rnaharness.core --db .rnaharness-demo/rpc.db serve --port 8768
RNAHARNESS_CORE_URL=http://127.0.0.1:8768 GATEWAY_HOST=127.0.0.1 GATEWAY_PORT=8789 npm --prefix gateway start
python -m rnaharness.worker_rpc serve --db .rnaharness-demo/rpc.db --bind 127.0.0.1:8767 --tls-dir .rnaharness-demo/tls/server
python -m rnaharness.worker_rpc worker --target 127.0.0.1:8767 --tls-dir .rnaharness-demo/tls/node-primary
python -m rnaharness.worker_rpc worker --target 127.0.0.1:8767 --tls-dir .rnaharness-demo/tls/node-standby
```

回到操作终端。等两个节点都显示 `available` 后提交任务。

```bash
python -m rnaharness.core --db .rnaharness-demo/rpc.db nodes
python examples/project_task.py --port 8789 --tokens-file .rnaharness-demo/rpc.tokens.json --cpu-cores 2 --gpu-count 1 --key rpc-1
```

应看到 `verified`、`worker=rpc/primary` 和 `executed on primary, published on primary`。用同一个键重发会读到同一个任务和归档。排空 primary 后再提交新任务，应由 standby 执行。

```bash
python -m rnaharness.core --db .rnaharness-demo/rpc.db node-control primary drain
python examples/project_task.py --port 8789 --tokens-file .rnaharness-demo/rpc.tokens.json --gpu-count 1 --key rpc-2
python -m rnaharness.core --db .rnaharness-demo/rpc.db node-control primary resume
```

Worker 可加 `--once` 轮询一次后断开，或加 `--delay 5` 模拟耗时以观察进度与取消。任务详情和项目快照的 `progress_percent` 在执行时为当前尝试上报的 0–99，完成时为 100，没有进度时为 `null`。SSE 的 `tool.progress` 只通知任务号和时间，收到后可重新查询任务。

## 3. 撤销、故障与恢复

排空会让正在执行的任务继续完成。需要撤销节点身份时，管理员运行以下命令。执行后原证书将无法再次登记。

```bash
python -m rnaharness.worker_rpc revoke --db .rnaharness-demo/rpc.db primary
python -m rnaharness.core --db .rnaharness-demo/rpc.db nodes
```

正在轮询的 primary 会在下一次调用收到 `PERMISSION_DENIED` 并退出。已提交的归档保留。撤销阻止后续写入，无法让失联进程物理停机。若节点正忙，它会进入 `quarantined`。等任务租约到期后，其他获准节点可以在重试预算内接手合成任务。已提交的检查点只需完成发布。取消未获确认或最后一次尝试过期时，后续轮询会将任务标为 `unknown`，需要人工核查。

**仅当确有遗留占用，且管理员确认原进程已停、设备空闲后**，才运行以下命令。它会检查节点离线且原租约已经失效，普通离线节点无需此步骤。

```bash
python -m rnaharness.core --db .rnaharness-demo/rpc.db node-control primary confirm-idle
```

换证前排空并停掉旧进程，撤销旧绑定，处理遗留占用，再用新证书执行 `enroll`。需要新的演示 CA 时，另选空目录生成整套证书，更新所有受影响的信任根和身份，并重启服务。更简单的演示重置方式是保留旧目录，换一份独立账本和全新的凭据目录。

## 协议与信任边界

[WorkerControl v1](../rnaharness/worker_rpc/worker.proto) 只接受双向 TLS。客户端验证服务端名称和证书链。服务端要求受信任的客户端证书、客户端认证用途、唯一节点 URI `urn:rnaharness:node:<节点名>` 和管理员绑定的叶证书指纹。每次调用重新检查证书有效期，并在账本写事务内核对撤销状态和绑定版本。节点标识来自证书，Worker 无法指定项目、工具、路径、其他节点或租期。

| 调用 | 核心服务的处理 |
|---|---|
| `Register` | 分配节点会话，返回绑定版本 `policy_version` 和心跳周期。同一节点同时只允许一个有效会话。 |
| `Claim` | 续节点心跳，复用项目准入与资源检查。在同一事务中记录占用、任务租约、尝试和领取编号。空轮询不保留记录。 |
| `Heartbeat` | 持有任务时核对任务号、尝试号与租约编号 `epoch`。进度递增才写事件。取消后返回停止指令，停止续任务租约。 |
| `Report` | 重新计算摘要，核验成功后在同一事务内完成步骤、归档、释放占用并记录确认。错误摘要和失败回报不生成归档。取消必须单独确认已停止。 |
| `Disconnect` | 只允许无任务的会话断开。相同断开请求重发不会影响新会话。 |

默认节点有效期 6 秒，任务租约 30 秒，可分别通过登记时的 `--ttl-seconds` 和 gRPC 服务的 `--lease-seconds` 调整。心跳周期取二者较短值的约三分之一。客户端在暂时不可用或超时时沿用原 `event_id`，包括首次在内最多尝试三次。有效会话内，重发已授予的领取会拿回原租约，任务已取消时只返回停止指令。重发相同的终态回报会拿回原确认，换内容复用回报编号会被拒绝。过期或撤销后不会恢复旧授权。

本次只验证本机独立进程和合成数据。跨主机部署需要独立管理的 PKI、匹配服务地址的证书、受限的私有网络和主机权限隔离。未验证真实设备、跨机传输或生产证书轮换。账本文件的持有者属于可信管理员范围。

## 升级、回退与测试

升级前停掉旧进程并备份演示目录。首次打开会新增 `worker_identities`、`worker_sessions`、`worker_jobs` 和约束，保留原有任务、归档和幂等键。未绑定证书的节点仍可使用本地 Worker。绑定过的节点即使已撤销也不能再经旧本地入口连接。回退时停掉新进程，保留升级后的账本供核查，使用升级前的备份与对应旧版本。避免混用不同版本的写进程。

```bash
python -m pytest -q tests/test_worker_rpc.py tests/test_project_gateway.py -k rpc
python -m pytest -q -s tests/test_project_gateway.py -k 'rpc and concurrent'
```

测试使用临时证书和回环端口，覆盖失联改派、撤销、响应丢失、并发重发和写入回滚。端到端测试为 Worker 安装了拒绝 SQLite 连接和归档目录访问的 Python 审计钩子。协议代码随安装包提供，只有修改协议时才需要从仓库根目录重新生成。

```bash
python -m pip install grpcio-tools==1.86.1
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. rnaharness/worker_rpc/worker.proto
```
