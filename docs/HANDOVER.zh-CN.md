# 原负责人离开后，怎样交接指定项目证据

此演练对应 R10 和 S3 的**限时只读代理**。代理人可以查阅获批清单、核对其中一份合成回执的来源并签收。项目成员、任务提交、事件订阅和普通归档下载权限保持独立。已在本地保存的副本无法远程收回。

仅使用本页新建的一次性账本。`disable-actor` 会永久停用该演示账号在此账本内**所有项目**的访问，切断事件流，已提交的任务和历史归属保留。请勿在日常账本上试跑。

## 1. 准备五个独立账号

在仓库根目录用 Python 3.12、Node.js 24 和 Bash。已按[项目任务指南](PROJECT-TASKS.zh-CN.md)安装依赖并构建 Gateway 的读者可跳过第一段。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[core]" pytest
npm --prefix gateway ci
npm --prefix gateway run build
```

后续命令在同一个终端执行，含 `read -r -p` 的代码块请逐行运行。先确认本机 8771 和 8791 端口空闲。Alice 是 A 项目的原负责人。另建申请人、两名审批人和代理人，各自拿一份独立凭据，默认都没有项目成员资格。初始化生成的 `seed.json` 还包含 Bob 和 Carol 的演示令牌，请留在管理员手中。

```bash
umask 077
mkdir -p .rnaharness-demo
HANDOVER_DIR=$(mktemp -d .rnaharness-demo/handover.XXXXXXXX)
handover_ledger() { python -m rnaharness.core --db "$HANDOVER_DIR/handover.db" "$@"; }
handover_client() {
  local actor=$1
  shift
  python examples/project_handover.py --port 8791 --token-file "$HANDOVER_DIR/$actor.json" "$@"
}
handover_task() { python examples/project_task.py --port 8791 --tokens-file "$HANDOVER_DIR/seed.json" "$@"; }

handover_ledger init-demo --tokens-file "$HANDOVER_DIR/seed.json"
for name in coordinator reviewer1 reviewer2 delegate; do
  handover_ledger new-actor "$name" --token-file "$HANDOVER_DIR/$name.json"
done
python -m rnaharness.core --db "$HANDOVER_DIR/handover.db" serve --port 8771 &
HANDOVER_CORE_PID=$!
RNAHARNESS_CORE_URL=http://127.0.0.1:8771 GATEWAY_HOST=127.0.0.1 GATEWAY_PORT=8791 node gateway/dist/index.js &
HANDOVER_GATEWAY_PID=$!
```

确认两个服务都成功监听后再继续。示例在同一台机器上模拟不同角色。实际审批须由独立人员分别保管自己的凭据，不能共享原负责人的密码。仅主机管理员可以准备授权和停用账号，HTTP 接口没有这些功能。

## 2. 冻结范围，停用原负责人

让 Alice 先完成一项任务，留一项待办。第一项再次使用原键，客户端应显示相同的任务号及 `verified`。

```bash
read -r _ FIRST_TASK < <(handover_task --key published --submit-only)
handover_ledger worker --once --worker-id handover-worker
handover_task --key published
read -r _ TODO_TASK < <(handover_task --key waiting --submit-only)
```

管理员先在线下确认机构授权依据、原负责人资格及审批人员。无依据时保留归档，停止办理。这里只模拟一个机构编号 `DEMO-001`，服务检查编号格式和项目内唯一性，无法判断法律效力。账本检查原负责人当前或停用当时具有项目成员资格。

```bash
cat > "$HANDOVER_DIR/notes.json" <<'JSON'
{
  "code": "demo.checksum v1",
  "environment": "本地模拟 Worker，使用预置合成输入。",
  "open_question": "待办是否也应采用首份回执的校验方式？",
  "decision": "保留首份回执，便于后续核对同一输入版本的结果。"
}
JSON
handover_ledger prepare-transfer A --owner alice --requester coordinator \
  --delegate delegate --reviewer reviewer1 --reviewer reviewer2 \
  --basis-ref DEMO-001 --ttl-seconds 3600 --task "$FIRST_TASK" --task "$TODO_TASK" \
  --notes-file "$HANDOVER_DIR/notes.json"
```

输出的 `authorization_id` 也是后续的交接编号。核对范围后复制这个编号，按提示输入，不含引号。

```bash
read -r -p '交接编号  ' CASE_ID
handover_ledger disable-actor alice
handover_client coordinator request A "$CASE_ID"
```

此时为 `pending`。管理员也可先停用账号再准备清单。只有预设申请人能提交申请，服务要求原负责人已停用。账号、审核人、项目、依据、任务、版本和截止时间均已绑定到同一清单。

## 3. 两人分别查看和批准

每位审批人先用 `show` 看清项目、依据、人员、清单和截止时间。时间为 Unix 秒。客户端复算清单的 SHA-256。确认同意后，输入自己刚核对的顶层 `manifest_digest`。不要粘贴他人提供的摘要。下列含 `read` 的命令请逐行执行。

```bash
handover_client reviewer1 show "$CASE_ID"
read -r -p '第一位审批人核对的摘要  ' FIRST_DIGEST
handover_client reviewer1 approve "$CASE_ID" "$FIRST_DIGEST"
```

一人重复批准仍为 `pending`，代理人此时访问会得到 404。如果范围不合适，申请人或任一审批人可立即撤销。调整范围需要新的授权依据和审批。

```bash
handover_client reviewer2 show "$CASE_ID"
read -r -p '第二位审批人核对的摘要  ' SECOND_DIGEST
handover_client reviewer2 approve "$CASE_ID" "$SECOND_DIGEST"
```

两个账号批准同一摘要后状态变为 `active`。批准只对准备时选定的 1 至 32 项任务生效。期限从准备时起算，允许 1 至 86400 秒。重复申请、审批及签收均不会续期。

## 4. 代理人复核并签收

```bash
handover_client delegate show "$CASE_ID"
```

核对 `manifest.inventory`。本例中 `results` 应有一份已校验回执，`todo` 有一项排队任务，`missing` 中有 `negative_result`。读完 `notes.decision.summary` 后，应能解释保留第一份回执的原因。

| 清单字段 | 核对内容 |
|---|---|
| `inputs` | 任务号、提交人、带版本的输入引用、输入摘要 |
| `results` | 历史回执的任务号、提交人、产物编号、版本、字节数与摘要 |
| `todo` / `outcomes` | 未完成或需核查的任务，以及单列的取消或失败记录。执行失败不能自动当作研究负结果 |
| `notes` / `missing` | 管理员审核的项目摘要及其缺项，覆盖代码、环境、未决问题、负结果和决策依据。每条摘要带责任人、版本及摘要值 |
| `unavailable` | 冻结时已完成但回执缺失或无法校验的任务。选中任务中至少要有一份可校验的结果 |

从 `results` 中复制 `artifact_id`，逐行运行。客户端校验下载字节、清单和来源记录。确认 `verified` 为真，核对任务号、`actor_id`、`worker_id`、输入版本和发布记录。

```bash
read -r -p '待核对的产物编号  ' ARTIFACT_ID
handover_client delegate review "$CASE_ID" "$ARTIFACT_ID"
```

确认接收后，分别输入上一步返回的清单摘要与产物摘要。服务要求该代理人已经查看同一交接中的这份来源，并在签收时重新读取、校验文件。同一次交接仅保存一份签收，重复提交相同内容返回原记录。

```bash
read -r -p '清单摘要  ' MANIFEST_DIGEST
read -r -p '产物摘要  ' ARTIFACT_DIGEST
handover_client delegate accept "$CASE_ID" "$MANIFEST_DIGEST" "$ARTIFACT_ID" "$ARTIFACT_DIGEST"
handover_client coordinator show "$CASE_ID"
```

此时为 `accepted`。权限仍只限原范围，后续完成的任务、补回的缺失回执、其他项目及个人空间都不在授权内。演示没有私人文件读取接口。`--notes-file` 只接收人工审过的项目文字，每项最多 320 个可打印字符，文件上限 8 KiB。不要填入密码、路径、私人笔记或真实数据。系统无法替管理员判断文字是否适合共享。

## 5. 撤销、到期与留痕

```bash
handover_client reviewer2 revoke "$CASE_ID" "$SECOND_DIGEST"
handover_ledger transfer-history "$CASE_ID"
```

审计报告应显示 `revoked`，保留授权依据、任务范围、原账号停用时间、双方身份、审批与签收记录。事件中的空账号代表本机管理操作，`participant_disabled` 记录被停用的参与人。此时再次执行 `handover_client delegate show "$CASE_ID"` 应返回 404。申请人和审批人仍能看到状态及签收记录，无法再通过该交接读取清单正文。管理员可在 `artifact_audit` 中核对已认证账号下载、查看来源和签收时的放行、校验失败或拒绝记录，未知产物编号记为空值。

- 管理员可在申请前后运行 `handover_ledger revoke-transfer "$CASE_ID"`。停用申请人、任一审批人或代理人也会撤销关联的未到期交接。
- 如不主动撤销，服务按可信主机时钟在每次访问时判断 `now >= valid_until`，到点返回 `expired` 状态并拒绝代理访问。无须后台清理任务。下载、查来源和签收均在文件读取前后两次鉴权。
- 在同一终端停止演练进程，保管好 `$HANDOVER_DIR`。升级现有账本会新增交接表，不会自动批准任何人。按[归档恢复指南](ARTIFACTS.zh-CN.md)一起备份数据库和归档目录。旧快照可能早于停用或撤销，请先隔离恢复，核对并补施其后生效的停用和撤销，再对外提供服务。

```bash
kill "$HANDOVER_GATEWAY_PID" "$HANDOVER_CORE_PID"
```

## HTTP 接口与验证

与[本机项目 API](PROJECT-TASKS.zh-CN.md)共用 Bearer 鉴权。所有写请求使用 JSON，成功返回 200。只有身份凭据可以代表操作者，请求体不能指定自己是谁。

| 请求 | 允许的角色与字段 |
|---|---|
| `POST /v1/projects/{p}/transfers` | 申请人提交 `authorization_id` |
| `GET /v1/transfers/{id}` | 申请人、审批人或获批代理人查看 |
| `POST /v1/transfers/{id}/approve` | 审批人提交 `manifest_digest` |
| `POST /v1/transfers/{id}/revoke` | 申请人或审批人提交 `manifest_digest` |
| `GET /v1/transfers/{id}/artifacts/{a}` | 代理人下载所选回执 |
| `GET /v1/transfers/{id}/artifacts/{a}/lineage` | 代理人复核来源 |
| `POST /v1/transfers/{id}/receipt` | 代理人提交 `manifest_digest`、`artifact_id` 和 `artifact_digest` |

无效令牌返回 401，无权限与对象不存在均返回 404。状态不允许或摘要不匹配返回 409，字段不符合约定返回 422。文件完整性错误返回 500，存储不可用或审计写入失败返回 503。

```bash
python -m pytest -q tests/test_transfers.py tests/test_project_gateway.py -k 'handover or transfers'
npm --prefix gateway test
```

本机演练验证软件权限和审计。正式继任须另行审批。机构身份接入、服务凭据轮换、真实双人独立性和授权依据核验仍需机构落实。人工验收时，请新成员只凭交接包定位指定结果、解释一项决策、指出一项缺失证据，另行记录能否在 30 分钟内完成、实际耗时和求助次数。
