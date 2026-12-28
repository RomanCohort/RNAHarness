# 用两个本地 Worker 验证节点调度

这次演示要验证的规则是，A 项目只能在获准的节点上执行，即使 B 项目的节点更快。两个 Worker 都是同一台机器上的受信进程，共用一个专用 SQLite 账本，只运行 `demo.checksum`。CPU 和 GPU 数量只用于模拟准入，每台节点一次只执行一个任务。程序不会读取或控制物理 GPU、终止外部进程或访问远端设备。

## 1. 登记节点

先按[本机任务指南](PROJECT-TASKS.zh-CN.md)安装 Python 和 Gateway 依赖并完成构建。以下命令在仓库根目录的 Bash 终端运行，各终端使用同一虚拟环境。示例使用独立账本和端口，可以保留原来的本机演示环境。

```bash
python -m rnaharness.core --db .rnaharness-demo/nodes.db init-demo --tokens-file .rnaharness-demo/nodes.tokens.json
python -m rnaharness.core --db .rnaharness-demo/nodes.db register-node fast --project B --cpu-cores 8 --gpu-count 1 --cost-ms 10
python -m rnaharness.core --db .rnaharness-demo/nodes.db register-node approved --project A --cpu-cores 4 --gpu-count 1 --cost-ms 200
python -m rnaharness.core --db .rnaharness-demo/nodes.db nodes
```

初始化和登记各执行一次。请保护令牌文件和整个演示目录。登记后两个节点都应显示 `offline`。同一节点可重复指定 `--project` 来声明多个允许的项目。重复登记同名节点会失败。只有能操作本地账本的管理员可以登记节点或调整可用性，项目 HTTP 接口不接受节点选择或管理命令。

## 2. 启动服务和两个 Worker

每条命令在单独的终端中运行。

```bash
python -m rnaharness.core --db .rnaharness-demo/nodes.db serve --port 8766
RNAHARNESS_CORE_URL=http://127.0.0.1:8766 GATEWAY_PORT=8788 npm --prefix gateway start
python -m rnaharness.core --db .rnaharness-demo/nodes.db worker --node-id fast --worker-id worker-b
python -m rnaharness.core --db .rnaharness-demo/nodes.db worker --node-id approved --worker-id worker-a
```

回到操作终端，再次运行 `nodes` 查看心跳和当前占用。用 Alice 的演示令牌提交一个需要 2 核 CPU 和 1 个模拟 GPU 的任务。

```bash
python examples/project_task.py --port 8788 --tokens-file .rnaharness-demo/nodes.tokens.json --cpu-cores 2 --gpu-count 1 --key gpu-1
```

预期会看到 `verified` 和 `executed on approved, published on approved`。同键重发返回原任务。改变资源需求需换新键，否则返回 409。将 CPU 核数改为 5 再用新键提交，可以看到 `insufficient_capacity`。此时只有未经授权的 fast 能满足资源要求，任务会保持排队。

## 3. 观察等待与排空

```bash
python -m rnaharness.core --db .rnaharness-demo/nodes.db node-control approved gpu-busy
python examples/project_task.py --port 8788 --tokens-file .rnaharness-demo/nodes.tokens.json --gpu-count 1 --key gpu-2
```

看到 `gpu_busy` 后在另一个终端运行第一条命令解除模拟占用。如果客户端已经等待 15 秒后退出，再运行第二条命令即可查询同一任务。

```bash
python -m rnaharness.core --db .rnaharness-demo/nodes.db node-control approved gpu-idle
python examples/project_task.py --port 8788 --tokens-file .rnaharness-demo/nodes.tokens.json --gpu-count 1 --key gpu-2
```

`node-control approved drain` 停止新分配，已有任务可以继续续租、完成或取消。用 `nodes` 查看未释放的任务号和租约编号。确认可以接新任务后运行 `node-control approved resume`。外部 GPU 占用标记仅阻止 GPU 请求。排空和隔离会阻止该节点的所有新任务。

| 任务 `wait_reason` | 含义 |
|---|---|
| `no_authorized_node` | 没有节点获准处理本项目 |
| `insufficient_capacity` | 获准节点中没有能满足需求的配置 |
| `node_offline`、`node_draining` | 匹配的节点缺少有效心跳或停止接单 |
| `node_busy`、`gpu_busy` | 节点已有任务或模拟 GPU 被外部占用 |
| `node_quarantined` | 上一次执行是否已停止尚未确认 |
| `waiting_for_worker`、`waiting_for_recovery` | 等待领取或等待失联恢复 |
| `manual_review_required` | 取消未获确认或重试预算耗尽，需要人工核查 |

## 4. 故障恢复和验证

节点心跳与任务租约彼此独立。节点默认每 2 秒续期一次，6 秒过期，登记时可用 `--ttl-seconds` 调整。任务租约默认 30 秒。节点会话过期后旧 Worker 无法再续租、写检查点或发布结果。任务租约到期后，其他获准节点可以接手尚有重试预算的模拟任务。已完成的步骤会直接从检查点发布。来源接口分别记录 `node_id` 和 `publication_node_id`。

任务改派不会释放失联节点的占用。**先人工确认旧进程已停、设备已空闲**，再运行 `node-control <节点名> confirm-idle`。命令只接受会话已离线且原任务租约已失效的遗留占用。确认后需要重新启动该节点的 Worker。

```bash
python -m pytest -q tests/test_node_admission.py tests/test_project_gateway.py
python -m pytest -s -q tests/test_project_gateway.py -k 'managed and concurrent'
```

测试在临时目录启动独立进程。故障用例会停掉测试创建的 Worker，在另一个获准节点上恢复，检查旧节点的隔离状态。并发用例核对 200 个任务、20 次同键重发、归档数量与占用时段。

## 调度规则与升级

调度器先检查项目白名单、CPU 和 GPU 数量、隔离、排空、在线和占用状态。在符合条件的节点中，选择管理员估计耗时 `cost_ms` 最低的节点，同值按节点名排序。领取会在写事务内重新检查条件，并同时写入任务租约、节点占用和 `task.assigned` 事件。每份账本通过 `node_assignments` 保存历史占用，通过 `node_audit` 记录登记、连接和管理操作。等待原因按查询时的状态计算，可重新读取任务或项目快照。

升级前停止旧进程并备份演示目录。旧任务默认为 1 核 CPU、0 个 GPU，原来的幂等键和归档仍有效。首次登记节点会让这份账本持续要求受管调度，存在有效的本地执行租约时会拒绝切换。回退时停止新进程并使用原先的独立账本或升级前备份，保留受管账本以便核查。本页的节点名只标识本机模拟进程。要在独立进程间验证证书身份并让 Worker 脱离账本文件，请参见[双向 TLS 与 Worker gRPC 演示](WORKER-RPC.zh-CN.md)。跨主机部署、共享存储和真实设备探测仍需单独验证。
