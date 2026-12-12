# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 校验台账迁移（每模块一条 JSON → 逐条记录表）

旧库把每个模块的全部记录放在 `modules.records` 一列 JSON 里；迁移后每条记录在
`ledger_records` 中占一行，`(module, id)` 为主键，`status/pending/abnormal` 可直接
查询，完整记录仍保存在 `payload` 中。整数 ID、既有状态和报告编号关联都不改写。

迁移期间旧服务可以继续写入：旧库上的触发器把每次已提交的写入记入
`ledger_write_journal`，切换时按日志重放。切换在单个 `BEGIN IMMEDIATE` 事务里
完成“重放 + 逐模块核对 + 写入回执 + 翻转读路径”，所以复核不会读到一半新、
一半旧的结果；回执提交前中断，下次启动会自动续跑，不会丢失已经回执成功的修改。
同一个旧库再次执行只返回首次回执，不会产生第二份台账记录。

```sh
cd backend

# 1. 隔离环境演练：只复制旧库快照，源库不会被改动
.venv/bin/python -m app.ledger_cli drill \
  --snapshot /path/to/workbench.sqlite3 --workdir /tmp/ledger-drill --report-id 17

# 2. 部署切换：输出并生效切换回执（退出码 0=成功，2=需人工核对）
.venv/bin/python -m app.ledger_cli switch

# 3. 切换后复核
.venv/bin/python -m app.ledger_cli receipt
.venv/bin/python -m app.ledger_cli verify
```

`switch` / `migrate` 输出的回执（也持久化在 `ledger_migrations.receipt_json`）包含：

- `stock`：逐模块迁移前后的记录数与 `(id, status)` 摘要，`ids_preserved` 表示存量
  ID 是否全部保留；
- `confirmed_changes`：复制期间每笔已经确认的旧库修改（新增/状态变更/删除）
  及其日志序号；
- `journal`：日志水位；`verification`：切换瞬间旧库与新表逐条比对的结论；
- `receipt_digest`：回执自身的 SHA-256，可核对回执未被改动。

`verify` 是切换后的只读复核：要求旧库存量全部保留，允许新表多出切换后新写入的
记录或已更新的状态。服务运行时也可访问 `GET /api/ledger/migration`（进度与回执）
和 `GET /api/ledger/migration/verify`（只读复核）。
