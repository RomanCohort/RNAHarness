# 归档回执、单独授权与恢复

新任务把回执写入本机受控目录。SQLite 保存任务状态、版本、摘要、字节数、内部存储引用和访问记录。用户只通过项目 API 读取回执与来源，独立 gRPC Worker 无需接触账本或归档目录。

本页使用 `demo.checksum` 和预置合成文本。每份回执限 4 KiB，使用本机磁盘。当前实现面向小型演示回执，尚未接入 S3、大文件分片、外部共享链接或跨主机存储。

## 1. 验证读取和撤权

按[本机任务指南](PROJECT-TASKS.zh-CN.md)安装依赖并构建 Gateway。以下 Bash 命令在仓库根目录执行，所有终端使用同一 Python 环境。初始化只执行一次。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db init-demo --tokens-file .rnaharness-demo/archive.tokens.json
```

在三个终端中分别启动项目 API、Gateway 和本地模拟 Worker。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db serve --port 8770
RNAHARNESS_CORE_URL=http://127.0.0.1:8770 GATEWAY_HOST=127.0.0.1 GATEWAY_PORT=8790 npm --prefix gateway start
python -m rnaharness.core --db .rnaharness-demo/archive.db worker
```

回到操作终端。示例客户端用 Alice 的令牌提交任务、下载并校验回执。记下任务号和 `verified` 后面的产物编号。

```bash
python examples/project_task.py --port 8790 --tokens-file .rnaharness-demo/archive.tokens.json --key receipt-1
python -m rnaharness.core --db .rnaharness-demo/archive.db check-artifacts
```

全新账本应显示 `checked=1`，其余计数为 0。现在只撤销 Alice 读取 A 项目产物的权限，用同一个键重新查询。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db artifact-access A alice deny
python examples/project_task.py --port 8790 --tokens-file .rnaharness-demo/archive.tokens.json --key receipt-1
```

预期任务号不变，客户端提示任务已完成、当前授权不含回执，并以非零状态退出。Alice 仍可查询任务和提交新任务。她的任务详情和项目快照中，`artifact_id`、`digest` 都为 `null`。保存的下载和来源链接会返回 404。Carol 仍有 A 的只读权限和回执权限。Bob 只有 B 项目的权限。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db artifact-access A alice allow
python examples/project_task.py --port 8790 --tokens-file .rnaharness-demo/archive.tokens.json --key receipt-1
```

重新授权后，应再次看到相同的任务号、产物编号和摘要。

## 2. 授权和校验规则

- 演示账号初始化时获得各自项目的回执权限，升级前已存在的项目成员保留原有读取能力。管理员使用 `grant` 新增、重授或更改角色时，回执权限默认关闭。确认成员应有权限后，单独运行 `artifact-access 项目名 账号 allow`。没有当前项目成员资格时无法授权。
- `GET /v1/artifacts/{id}` 和 `GET /v1/artifacts/{id}/lineage` 都要求有效身份、当前项目成员资格和回执授权。前者返回原始 JSON 字节，后者包含 `version`、`size_bytes`、`classification=project`、输入版本、执行和发布来源。内部引用、文件名和授权编号不进入响应。每个任务对应一份不可覆盖的版本 1 回执，新任务产生独立编号。
- 读取文件前先鉴权，返回前再次核对授权编号。读取期间撤权再重授也会阻断旧请求。已经交付的副本无法远程收回。项目 SSE 只含事件通知，下载需要重新鉴权。
- 未登录返回 401。无权限和对象不存在都返回 404。已授权请求遇到文件丢失、大小或摘要错误、回执与项目输入不匹配时返回 500 和 `artifact_integrity_failed`。存储不可用返回 503 和 `artifact_storage_unavailable`。服务不会用步骤检查点重建下载内容。
- 管理员可在 `project_audit` 核对授权变更，在 `artifact_audit` 按账号、时间、产物编号、操作和结果核对下载与来源访问。审计只记录已认证请求，猜测的未知编号记为空值。访问审计无法提交时，服务返回 503 和 `ledger_unavailable`，不会交付回执或来源。请保护账本和凭据，能直接读写主机文件的管理员属于可信范围。

## 3. 发布中断与清理

归档目录名为账本文件名加 `.artifacts`，本例是 `.rnaharness-demo/archive.db.artifacts/`。首次发布时自动创建。使用同一服务账号管理账本与文件。POSIX 下目录权限为 0700，文件权限为 0600。不要把此目录挂到静态文件服务器。已发布过文件后如果目录丢失，恢复配套目录再继续发布。

核心服务先写临时文件，刷盘并校验，再以不覆盖已有对象的方式安装，复核租约后在同一 SQLite 事务内提交引用、完成事件和任务状态。gRPC 回报确认也在该事务内提交。文件操作无法随 SQLite 一起回滚。突然中断时可能留下无引用的临时文件或完整文件，任务不会因此被标记为完成。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db check-artifacts
```

`checked` 是受检回执总数，`legacy` 是仍内嵌在旧账本里的数量，`damaged` 是未通过校验的数量。存在损坏时，命令退出码为 1，`orphans` 为 `null`，禁止清理。优先核对备份及目录挂载。检查正常时 `orphans` 是本账本无引用文件的数量。

**仅在确认使用的是当前完整账本、备份可用并核对过检查结果后**，才运行以下清理命令。它会重新检查已发布文件，并且只删除本账本命名空间下格式匹配的无引用普通文件。清理与发布共用数据库写锁。检查或大批迁移期间会占用写锁，请在空闲时执行。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db check-artifacts --remove-orphans
```

## 4. 升级和回退

1. 停止所有旧进程，备份整个演示目录，包括 SQLite 辅助文件。不要同时使用不同版本的写入进程。
2. 新版首次打开账本时增加权限、归档元数据、命名空间和审计记录。旧回执仍能直接读取，新回执自动写入文件。需要移出旧回执时分批运行以下命令，直至 `migrated` 为 0。

```bash
python -m rnaharness.core --db .rnaharness-demo/archive.db migrate-artifacts --limit 100
python -m rnaharness.core --db .rnaharness-demo/archive.db check-artifacts
```

每批在同一事务内切换引用并清空旧归档列，保留编号、摘要、幂等键与来源记录。数据库仍含任务检查点和审计信息，清空旧列不保证从磁盘、WAL 或历史备份中擦除旧内容。

3. 日后备份和恢复必须成套保留账本与同名归档目录。恢复到独立目录后运行 `check-artifacts`，复查账号权限和回执。不要对着旧账本与较新的归档目录执行清理。回退时保留新版数据供核查，使用升级前的备份和对应旧版本。

## 5. 运行测试

```bash
python -m pytest -q tests/test_artifact_storage.py tests/test_project_store.py tests/test_project_gateway.py
python -m pytest -q tests/test_worker_rpc.py
```

第二条命令和端到端测试中的远程 Worker 用例需要安装 `.[core,worker]`，参见[独立 Worker 指南](WORKER-RPC.zh-CN.md)。
