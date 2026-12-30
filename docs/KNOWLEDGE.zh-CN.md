# 撤权后立即验证项目检索

本页演练 R09，并用 A、B 两个项目的同名文档检查 R02。读者先检索两份获准文档、生成跨文档摘要、核对引用并导出一份副本。管理员撤销其中一份文档的权限后，**保留旧索引和运行中的服务**，立即重试原查询与保存的链接。

仅使用合成文本。这个本机示例支持每份 1 至 4096 字节的 UTF-8 纯文本。摘要从原文摘录，不请求模型。项目知识会话只保存文档引用，与原有聊天记录、公共文献检索、任务回执和限时交接权限相互独立。

## 1. 新建演练账本

在仓库根目录使用 Bash、Python 3.12 和 Node.js 24。已按[本机任务指南](PROJECT-TASKS.zh-CN.md)安装依赖并构建 Gateway 的读者可跳过第一段。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -e ".[core]" pytest
npm --prefix gateway ci
npm --prefix gateway run build
```

下面的命令在同一个终端依次运行。确认本机 8772 和 8792 端口空闲。管理员保留初始化凭据，另建两个只有项目阅读资格的演示账号。每次客户端调用只读取一个账号文件。请勿分享整个演练目录。

```bash
umask 077
mkdir -p .rnaharness-demo
KN_DIR=$(mktemp -d .rnaharness-demo/knowledge.XXXXXXXX)
knowledge_admin() { python -m rnaharness.core --db "$KN_DIR/project.db" "$@"; }
knowledge_reader() {
  local project=$1
  shift
  python examples/project_knowledge.py --port 8792 --project "$project" --token-file "$KN_DIR/$project.json" "$@"
}
knowledge_admin init-demo --tokens-file "$KN_DIR/seed.json"
for project in A B; do
  knowledge_admin new-actor "reader-$project" --token-file "$KN_DIR/$project.json"
  knowledge_admin grant "$project" "reader-$project" reader
done
python -m rnaharness.core --db "$KN_DIR/project.db" serve --port 8772 &
KN_CORE_PID=$!
RNAHARNESS_CORE_URL=http://127.0.0.1:8772 GATEWAY_HOST=127.0.0.1 GATEWAY_PORT=8792 node gateway/dist/index.js &
KN_GATEWAY_PID=$!
```

## 2. 发布同名文档并分别授权

确认两个服务都成功启动再继续。文档编号由服务生成。下面的辅助函数只提取这个编号。发布和索引任务在同一事务内登记，原文默认无人可读。

```bash
printf '%s\n' '归档演练 北区样例。保存第一份回执供复核。' > "$KN_DIR/north.txt"
printf '%s\n' '归档演练 南区样例。保留一项待办。' > "$KN_DIR/south.txt"
printf '%s\n' '归档演练 东区样例。仅限 B 项目。' > "$KN_DIR/east.txt"
knowledge_publish() {
  knowledge_admin publish-document "$1" --title '每周记录' --file "$2" |
    python -c 'import json,sys; print(json.load(sys.stdin)["document_id"])'
}
NORTH=$(knowledge_publish A "$KN_DIR/north.txt")
SOUTH=$(knowledge_publish A "$KN_DIR/south.txt")
EAST=$(knowledge_publish B "$KN_DIR/east.txt")
knowledge_admin document-access A "$NORTH" reader-A read-export
knowledge_admin document-access A "$SOUTH" reader-A read
knowledge_admin document-access B "$EAST" reader-B read
knowledge_admin index-knowledge
```

索引命令应显示 `processed=3`、`pending=0`、`damaged=0`。搜索词从标准输入进入 JSON 请求体。重复 A 的查询，预热当前进程的候选缓存。A 只应看到北区、南区，B 只应看到东区。

```bash
printf '%s\n' '归档演练' | knowledge_reader A search
printf '%s\n' '归档演练' | knowledge_reader A search
printf '%s\n' '归档演练' | knowledge_reader B search
knowledge_reader A read "$NORTH"
```

## 3. 生成摘要、复核引用、导出

第一条命令只保存会话号、摘要号和第一条引用号。客户端读取引用时还会下载当前获准的原文，核对项目、版本、SHA-256 和原文字符区间。核对通过应显示 `verified` 为真。

```bash
read -r SESSION SUMMARY CITATION < <(
  knowledge_reader A summarize "$NORTH" "$SOUTH" |
    python -c 'import json,sys; s=json.load(sys.stdin); print(s["session_id"],s["summary_id"],s["citations"][0]["citation_id"])'
)
knowledge_reader A summary "$SUMMARY"
knowledge_reader A citation "$CITATION"
knowledge_reader A session "$SESSION"
knowledge_reader A export "$NORTH" --output "$KN_DIR/export.txt"
cmp "$KN_DIR/north.txt" "$KN_DIR/export.txt"
knowledge_admin knowledge-exports A
```

`cmp` 成功时没有输出。正式导出会产生一个 `export_id`，此时其处置状态为 `current`。客户端拒绝覆盖现有文件。普通阅读资格不会获得正式导出权限。

## 4. 保留缓存和索引，立即撤权

保持进程运行，先不要执行索引命令。收回北区文档的阅读及导出权后，原查询只应返回南区。搜索北区应得到空结果。南区原文仍可读。

```bash
knowledge_admin document-access A "$NORTH" reader-A deny
printf '%s\n' '归档演练' | knowledge_reader A search
printf '%s\n' '北区样例' | knowledge_reader A search
knowledge_reader A read "$SOUTH"
knowledge_admin knowledge-exports A
```

依次试用旧链接。以下六次调用均应得到 `HTTP 404`，不会生成 `blocked.txt`。A 的成员资格仍然有效，系统拒绝了失去原文权限的请求。

```bash
knowledge_reader A read "$NORTH"
knowledge_reader A summary "$SUMMARY"
knowledge_reader A citation "$CITATION"
knowledge_reader A session "$SESSION"
knowledge_reader A summarize "$NORTH" "$SOUTH"
knowledge_reader A export "$NORTH" --output "$KN_DIR/blocked.txt"
```

管理员清单中的原导出记录现在为 `review`。本机的 `export.txt` 仍然存在，需要按机构规则联系持有人核查、处置并留存凭证。恢复授权也不会清除旧记录的待核查标记。清单只记录通过正式导出接口放行的副本，无法检测或远程删除手工复制、截图、终端历史和其他离线副本。

```bash
knowledge_admin check-knowledge
knowledge_admin index-knowledge --rebuild
printf '%s\n' '归档演练' | knowledge_reader A search
kill "$KN_GATEWAY_PID" "$KN_CORE_PID"
```

完整性检查应显示三份原件、零损坏，重建索引后 A 仍只看到南区。

## 5. 权限、版本和存储

- **审批边界**　管理员只应发布经审核的项目文字。`publish-document` 接收本机文件，标题最多 120 个可打印字符。标题进入账本和授权响应，请勿用敏感路径或密钥作标题。HTTP 客户端不能指定本机文件、发布文档、改权限或取全项目导出清单。
- **逐份授权**　`document-access 项目 文档号 账号 read` 授予阅读，`read-export` 另加导出，`deny` 收回两者。每次读取都要求当前项目成员资格、当前文档版本的阅读授权和有效原件。只收回导出权不会破坏原有阅读历史。撤销再授予阅读权后，需要重新生成摘要。重新添加项目成员也需要重新分配文档权限。
- **引用与会话**　同一摘要的所有来源必须同时可读，少一份就拒绝整份摘要及其引用。会话仅供创建者回看。回放或追加时逐一检查所有历史来源，不能沿用旧授权。另一个仅使用仍获准文档的独立摘要可以继续查看。账本保留版本、授权编号、摘要值和引用关系，回放时从原件重建摘录。
- **版本切换**　用 `publish-document A --title '每周记录' --file 新文件 --replaces 旧编号` 发布新版本。旧编号立即退役，新编号需要单独授权。也可用 `retire-document A 旧编号` 单独退役。退役保留原件供受控归档，普通读者不能查看。旧索引条目稍后由 `index-knowledge` 清理。
- **索引与缓存**　`index-knowledge` 从账本中的持久队列处理一批变更，默认 100 份，`--limit` 支持 1 到 1000。重建时只在第一批加 `--rebuild`，之后重复普通命令直至 `pending=0`。损坏项留在队尾，先修复原件再重试。索引只保存相邻两个规范化字符的哈希和文档号。进程内最多缓存 64 组候选编号，键包括项目、账号、成员授权、策略版本、索引版本和查询摘要。文件读取后再次检查权限，索引和缓存均不能替代原件。哈希不提供保密性，整个账本须按项目资料保护。
- **审计与恢复**　`knowledge_audit` 记录操作、账号、已获准的文档号、时间和结果，不写查询词、正文、文件路径或令牌。停掉服务及其他写入者后，一起备份数据库、`<账本>.knowledge.artifacts/` 和已有的 `<账本>.artifacts/`。在隔离环境恢复，核对账号、权限与备份之后的撤销记录，执行 `check-knowledge`。原件损坏时不要用派生结果补回正文。异常中断可能留下未引用文件，确认完整性和备份后可使用 `check-knowledge --remove-orphans`，不会清除退役原件。

## 6. 项目 API

下表均以 `/v1/projects/{project}/knowledge` 为前缀，使用 `Authorization: Bearer <token>`。POST 使用 JSON，请求体不接受额外字段，响应标记 `Cache-Control: no-store`。Gateway 拒绝查询字符串。

| 方法与路径 | 输入与行为 |
|---|---|
| `POST /search` | `{"query":"归档演练","limit":10}`。2 至 80 个字符，返回 1 至 20 条以内的获准结果，最新优先。标题与正文按 Unicode NFKC、大小写折叠和空白归一化做字面子串匹配 |
| `GET /documents/{id}` | 校验并返回当前获准版本的文字、标题、字节数与摘要值 |
| `POST /documents/{id}/export` | 请求体为 `{}`。需要额外导出权。登记副本并返回 `export_id` 及原文 |
| `POST /summaries` | `{"document_ids":["…"]}`。一次 1 至 8 份不同文档。从每份原文开头摘录至多 180 个字符。可传 `session_id` 追加到自己的会话，每个会话最多 8 份摘要 |
| `GET /summaries/{id}` | 重新校验所有来源并返回带编号的摘录和引用 |
| `GET /citations/{id}` | 返回可核对的文档版本、SHA-256、原文引用及从零计数、左闭右开的 Unicode 字符区间 |
| `GET /sessions/{id}` | 按生成顺序重建整段项目知识会话 |

无效或停用的账号返回 401。无权限和不存在的资源均返回 404。项目成员没有命中项时得到空列表。输入错误返回 422，已获准原件损坏返回 500，存储不可用或审计无法落库返回 503。服务不会在这些情况下返回旧正文。

## 7. 运行回归测试

```bash
python -m pytest -q tests/test_knowledge.py tests/test_project_gateway.py -k test_knowledge
npm --prefix gateway test
```

这些测试覆盖本机的受控文本、逐版本授权、并发撤权、索引队列恢复和故障阻断。它们不验证外部知识库、向量检索、既有聊天存档或离线副本的删除情况。
