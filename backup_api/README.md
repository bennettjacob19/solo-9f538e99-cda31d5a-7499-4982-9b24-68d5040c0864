# 发布单 PostgreSQL 备份 API

发布明细导出断线后补齐备份的服务：一次备份从 **同一个 PostgreSQL 快照**并行导出
`publish_orders`（发布单）与 `publish_order_details`（关联明细）两份 CSV；
单表断线后 **30 秒补读窗口**内可单独重试失败表，已导好的表不重读；
两份 CSV 齐备才开放 ZIP 下载。全程业务写入照常，快照保证数据一致性。

本次新增**批次回执 + 快照核对**：只追加样例写入在单事务提交成功后才返回收据；
值班员在 `/docs` 用回执 + 备份作业号，按两表实际使用的 PostgreSQL 快照
（`pg_current_snapshot` 的 `xmin:xmax:xip`）纯算术核对"这批发布单和明细
有没有一起进入备份"，**不扫描 CSV/ZIP 正文、不访问源库**；API 重启、
源库离线后仍可核对已完成备份并从原链接下载同一份 ZIP。

## 一、架构与关键设计

```
POST /backups
     │
     ▼
┌──────────────────────────────────────────────────────────────────┐
│ holder 连接：BEGIN REPEATABLE READ;                                │
│   SELECT pg_export_snapshot(), pg_backend_pid(), pg_current_snapshot()
│ 事务整单生命周期内保持打开 → 快照 id 不被回收；快照文本随作业落盘     │
└──────────────────────────────┬───────────────────────────────────┘
                               │ 同一 snapshot_id
            ┌──────────────────┴──────────────────┐
            ▼                                      ▼
  导出连接 A（orders）                     导出连接 B（details）
 BEGIN REPEATABLE READ                   BEGIN REPEATABLE READ
 SET TRANSACTION SNAPSHOT '<id>'         SET TRANSACTION SNAPSHOT '<id>'
 COPY ... TO STDOUT (CSV, HEADER)        COPY ... TO STDOUT (CSV, HEADER)
 → orders.csv.partial → orders.csv       → details.csv.partial → details.csv
            │                                      │
            └──────────────┬───────────────────────┘
                           ▼
              两表都 DONE → 释放快照 → 打包 ZIP（记 sha256）→ 开放下载

只追加写入（独立链路）：
  POST /demo/business-write
    → 单事务 INSERT 两表 → COMMIT 成功才生成回执（writer_xid + ID 区间）
    → O_APPEND + fsync 追加 receipts.jsonl 只增台账

核对（离线链路）：
  POST /jobs/{id}/verify {receipt 或 writer_xid}
    → 读 jobs/{id}.json 里的快照文本 → xid 可见性算术 → INCLUDED / NOT_INCLUDED
    → 仅检查 ZIP 文件是否存在，不读正文、不连数据库
```

### 需求点如何落地

| 需求 | 实现 |
| --- | --- |
| 两条连接同一快照并行导出 | holder 事务 `pg_export_snapshot()` 取快照；两表各开独立连接 `SET TRANSACTION SNAPSHOT` 复用，协程并行（`app/pg_backend.py`） |
| 业务写入照常 | 快照事务只读、不持有写锁；REPEATABLE READ 快照对新写入不可见，业务表正常增删改 |
| 已导好的发布单不重读 | `TableState.DONE` 的表在重试路径直接幂等返回，每表独立尝试锁，互不影响 |
| 30 秒补读窗口 | 断线时刻 `failed_at` 记 `monotonic` 时间；后台巡检协程 + 重试入口双重校验窗口（`RETRY_WINDOW_SECONDS=30`） |
| 单独重试失败表、沿用原快照 | `POST /jobs/{id}/retry` 只重跑指定表，导出连接仍 `SET TRANSACTION SNAPSHOT` 原 id，快照文本不变、核对结论不变 |
| 快照失效 → 整单失败并释放快照 | holder 被 `pg_terminate_backend` 终止后置 `snapshot_dead`，重试返回 409，作业 FAILED 并 ROLLBACK 释放 |
| 窗口到期未导齐 → 整单失败 | 巡检协程到期自动 FAILED；到期后重试返回 410 |
| 两份 CSV 齐备才开放 ZIP | `zip_path_if_ready` 门禁，未齐备下载返回 409；齐备时自动打包并记录 sha256/大小 |
| **写入提交成功才给批次回执** | `demo_business_write_receipt()` 单事务写两表，COMMIT 后才返回含 `writer_xid`、两表 ID 区间的回执；失败整体回滚、无回执。回执 `O_APPEND+fsync` 追加 `receipts.jsonl` |
| **按两表实际快照核对，不扫正文** | holder 同时保存 `pg_current_snapshot()::text`；`app/snapshot.py` 按 `xmin:xmax:xip` 做 xid 可见性判断。两表共用快照，一次判定同时回答发布单与明细 |
| **先开始、取快照后才提交的写入** | 该事务 xid 必在快照 `xip` 中 → 判 `NOT_INCLUDED`；断线补读沿用原快照，结论不随重试改变 |
| **进行中待定 / 失败或成品丢失无法核对 / ZIP 可下载才答收录** | `verify`：RUNNING→`PENDING`；FAILED→`CANNOT_VERIFY`；ZIP 文件不存在→`CANNOT_VERIFY`；ZIP 存在才返回 `INCLUDED`/`NOT_INCLUDED` |
| **API 重启、源库离线仍可核对与下载** | 作业每步原子落盘 `jobs/<id>.json`（临时文件 + `os.replace` + fsync）；重启只凭磁盘重建。完成态核对/下载不触碰数据库；未完成作业重启后确定性 FAILED。ZIP 路径与 sha256 不变，原下载链接返回同一份 ZIP |
| 可查表状态、模拟断线 | `/jobs`、`/jobs/{id}`、`/tables`；`simulate-disconnect`（批次间隙硬关连接）、`kill-snapshot` |

### 快照可见性规则（`app/snapshot.py`）

对一个**已提交**事务的 xid 与快照 `xmin:xmax:xip`：

- `xid < xmin`：取快照前已提交 → **可见（INCLUDED）**
- `xmin <= xid < xmax`：仅当 xid 不在 `xip`（取快照时仍在途的事务）中才可见
- `xid >= xmax`：取快照后才开始 → **不可见（NOT_INCLUDED）**
- XID 32 位回卷按 PostgreSQL 半圈约定处理

### 断线模拟的真实度

`simulate-disconnect` 不是打个标记假装失败，而是在 `COPY` 流式读取的批次间隙
**直接关闭导出连接的 socket**（不发终止消息），等价于网络断开；
`.partial` 残文件由管理器清理，补读重新走完整 COPY 但复用原快照。
`kill-snapshot` 则真实执行 `SELECT pg_terminate_backend(<holder pid>)`。

### 目录结构

```
backup_api/
├── app/
│   ├── config.py          # 环境变量配置
│   ├── models.py          # 作业/表状态机 + JSON 序列化（纯标准库）
│   ├── snapshot.py        # PG 快照 xid 可见性算术（纯标准库）
│   ├── store.py           # 作业元数据原子落盘 + 只增回执台账（纯标准库）
│   ├── manager.py         # 核心：快照生命周期、补读窗口、ZIP 门禁、回执、核对
│   ├── pg_backend.py      # psycopg3 适配层（快照事务 + COPY 导出 + 单事务写入）
│   └── main.py            # FastAPI 路由
├── sql/                   # 样例库结构（含 demo_business_write_receipt）+ 种子数据
├── tests/
│   ├── fake_backend.py    # 内存假后端（含在途事务/延迟提交，离线自测用）
│   ├── test_core.py       # 备份核心 9 项离线自测
│   ├── test_receipt_verify.py  # 回执/核对/重启/离线 9 项离线自测
│   ├── test_integration_pg.py  # 真实 PG 集成测试（容器内运行）
│   └── smoke.sh           # /docs 等价的 curl 端到端冒烟
├── docker-compose.yml
├── Dockerfile
└── requirements.txt
```

## 二、启动

```bash
cd backup_api
docker compose up --build -d
# 数据库首次启动自动建表并灌入 2000 发布单 + 20 万明细
```

- API 文档（Swagger UI，可直接发起全部操作）：<http://localhost:8000/docs>
- 健康检查：`GET /health`（源库不可用时返回 `degraded`，不影响已完成备份的核对与下载）

## 三、/docs 操作流程

### 流程 A：写入拿回执 → 备份 → 核对收录情况

1. `POST /demo/business-write`，body 如 `{"orders": 3, "details_per_order": 50}`
   - 事务提交成功后返回 `committed: true` 与 `receipt`（保存好，含 `writer_xid`）
2. `POST /backups` 发起备份 → 返回 `job_id`
3. 备份进行中调 `POST /jobs/{job_id}/verify`，body 粘 `{"receipt": {...}}`
   或只传 `{"writer_xid": 123}` → 应答 **`PENDING`（待定）**
4. `GET /jobs/{job_id}` 轮询到 `SUCCEEDED`
5. 再调 verify → ZIP 可下载后才给结论：**`INCLUDED`**（两表一起收录）
   或 **`NOT_INCLUDED`**（取快照时在途/快照后才开始，两表均未收录）
6. `GET /jobs/{job_id}/download` 从原链接下载 ZIP

### 流程 B：取快照后才提交的写入（关键边界）

1. 先在业务侧 BEGIN 一个写事务（不提交）
2. `POST /backups` 取快照（该事务 xid 进入快照 `xip`）
3. 此时再 COMMIT 写事务
4. 作业完成后 verify → **`NOT_INCLUDED`**；即使中途断线补读，沿用原快照结论不变
（真实 PG 自动化版本见 `tests/test_integration_pg.py::test_pg_commit_after_snapshot_taken_not_included`）

### 流程 C：断线 → 30 秒窗口内补读（值班员补齐场景）

1. `POST /backups`，body：`{"fail_tables": ["details"]}`（details 首跑即断线）
2. `GET /jobs/{job_id}` 看到：`orders=DONE`、`details=FAILED`，
   响应里带 `retry_window_left_seconds` 倒计时
3. 此时调下载接口返回 **409**（只有一份 CSV），verify 返回 **PENDING**
4. 30 秒内 `POST /jobs/{job_id}/retry`，body：`{"table": "details"}`
   - 可加 `"fail_again": true` 模拟反复断线（窗口内允许多次）
5. 轮询到 `SUCCEEDED` 后下载 ZIP；orders 的 attempts 始终为 1，没有重读

### 流程 D：快照失效 / 窗口到期 / 成品丢失

- 快照失效：`POST /jobs/{job_id}/kill-snapshot` → 整单 `FAILED`，
  此后 retry 返回 **409**，verify 返回 **CANNOT_VERIFY**
- 窗口到期：流程 C 断线后等待 30 秒不补读 → 巡检自动置 `FAILED`，
  此后 retry 返回 **410 Gone**，verify 返回 **CANNOT_VERIFY**
- 成品丢失：ZIP 文件被删时 verify 返回 **CANNOT_VERIFY（ZIP 丢失）**，
  下载返回 409；CSV 仍在时重新打包后原路径恢复可核对、可下载

### 流程 E：API 重启 / 源库离线

1. 完成态作业：重启后 `GET /jobs/{job_id}`、verify、download 全部照常，
   不依赖源库；下载路径与 ZIP sha256 与重启前一致
2. 重启时仍在跑的作业：holder 连接随进程消失，恢复后确定性置 `FAILED`
   并落盘，verify 答 `CANNOT_VERIFY`
3. 回执台账 `receipts.jsonl` 跨重启保留，可 `GET /receipts` 回看

## 四、接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/backups` | 发起备份，可选 `fail_tables` 首跑断线 |
| GET | `/jobs` | 全部作业 |
| GET | `/jobs/{id}` | 作业与各表状态（含补读倒计时） |
| GET | `/tables` | 表清单与作业汇总 |
| POST | `/jobs/{id}/retry` | 窗口内补读指定表 |
| POST | `/jobs/{id}/simulate-disconnect` | 模拟某表读表断线 |
| POST | `/jobs/{id}/kill-snapshot` | 模拟快照 holder 失效 |
| POST | `/jobs/{id}/verify` | **按快照核对批次回执：PENDING/INCLUDED/NOT_INCLUDED/CANNOT_VERIFY** |
| GET | `/jobs/{id}/download` | 下载 ZIP（两份 CSV 齐备才 200，否则 409） |
| POST | `/demo/business-write` | **只追加写入，提交成功才返回批次回执** |
| GET | `/receipts` | **只增批次回执台账** |
| GET | `/health` | 健康检查（含 db 可达性） |

## 五、测试

### 离线核心自测（任何装有 Python 3.11 的环境，无需 Docker/PG/第三方库）

```bash
python3 -m unittest tests.test_core tests.test_receipt_verify -v
```

- `test_core`（9 项）：同快照并行 + ZIP 门禁、断线补读不重读已完成表、
  窗口到期失败、快照失效拒绝补读、并发写入对快照不可见、ZIP 未齐备拒绝下载、
  重试幂等与参数校验、窗口内反复断线后恢复、导出进行中动态挂断线
- `test_receipt_verify`（9 项）：快照可见性算术与 xid 回卷、
  提交才给回执且台账只增落盘、**取快照后才提交判 NOT_INCLUDED**、
  快照前/后事务结论、PENDING/CANNOT_VERIFY 门禁（失败、ZIP 丢失）、
  补读不改核对结论、**重启后离线核对且原链接下载同一 ZIP（sha256 一致）**、
  重启时在跑作业确定性 FAILED

### 真实 PostgreSQL 集成测试

```bash
docker compose --profile test run --rm api-test
```

或服务启动后：

```bash
docker compose exec api sh tests/smoke.sh
```

集成测试额外覆盖真实 PG 的 `pg_current_snapshot()`/`txid_current()` 与
SQL 函数 `demo_business_write_receipt` 的行为，含真实的"先 BEGIN、
取快照后 COMMIT"端到端核对。

## 六、实测与待补说明（如实记录）

**已在当前环境实测通过（离线，纯标准库，Python 3.11.2）：**

- 18 项离线自测全部通过（备份核心 9 + 回执核对 9），覆盖需求要求自测的
  "取快照后才提交的写入"（test_12）与"离线核对"（test_16/17）
- 额外跑通完整模拟脚本：写入回执 → 在途事务取快照 → 延迟提交 →
  PENDING → INCLUDED/NOT_INCLUDED → 模拟重启且后端全部调用报错 →
  离线核对结论不变、原路径 ZIP 的 sha256 与重启前一致
- 全部模块 `py_compile` 与 AST 解析通过；compose YAML、两个 shell 脚本语法核对通过

**当前环境限制（无 docker、无 PostgreSQL 服务端、无 pip、无外网），
以下只能在有 Docker 的验收环境补测，代码与脚本已就绪：**

- 真实 PG 的 `pg_current_snapshot()`/`pg_export_snapshot`/`SET TRANSACTION SNAPSHOT`
  与 `txid_current()` 行为（`tests/test_integration_pg.py`，含真实延迟提交场景）
- psycopg3 真实 COPY 流、硬关 socket 的断线语义、jsonb 回执反序列化
- FastAPI 全链路 HTTP 状态码与 Swagger `/docs` 操作（`tests/smoke.sh`）
- 容器镜像构建与 compose 编排（`docker compose --profile test run --rm api-test`）

**已知取舍 / 后续可增强：**

- 作业元数据与回执台账落盘在 `BACKUP_DIR`（compose 中为挂载卷 `./data`）；
  生产化可换 Postgres 元数据表或对象存储，接口层无需改动
- 重启时仍在 RUNNING 的作业一律判 FAILED（holder 已随进程消失，快照无法续命）；
  如需跨进程续跑，需要把 holder 连接外置到独立守护进程
- 补读窗口固定从**首次断线**起算 30 秒（符合需求字面）；若希望每次断线刷新窗口，
  调整 `TableState.mark_failed` 的计时策略即可
- 目前固定导出两张表；扩展更多表只需在 `models.EXPORT_TABLES` 登记，
  快照核对天然适用（同一快照下所有表结论一致）
