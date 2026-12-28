# 景区限量票务高并发后端 (Scenic Ticket Booking)

<div align="center">
  <img src="./docs/images/architecture-overview.svg" alt="景区限量票务高并发系统架构图" width="800">

  <p>面向高并发抢票场景的纯后端工程演进与压测对照项目（模块化单体 · 零超卖 · 可复现硬证据）</p>

  <p>
    <a href="https://github.com/he2542/scenic-ticket-booking/actions/workflows/ci.yml">
      <img src="https://github.com/he2542/scenic-ticket-booking/actions/workflows/ci.yml/badge.svg" alt="CI Status">
    </a>
    <img src="https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white" alt="Python 3.12">
    <img src="https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white" alt="FastAPI">
    <img src="https://img.shields.io/badge/SQLAlchemy-2.0%20Async-D71F00" alt="SQLAlchemy 2.0">
    <img src="https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white" alt="MySQL 8.4">
    <img src="https://img.shields.io/badge/Redis-7.4%20Lua%20%26%20Streams-DC382D?logo=redis&logoColor=white" alt="Redis 7.4">
    <img src="https://img.shields.io/badge/k6-%E5%B9%B6%E5%8F%91%E5%8E%8B%E6%B5%8B-7D64FF?logo=k6&logoColor=white" alt="k6 并发压测">
  </p>
</div>

## 📖 项目概述

**Scenic Ticket Booking** 是一个聚焦传统后端高并发核心能力的专项工程项目。项目拒绝盲目拆微服务与堆砌无实测收益的中间件，采用清晰的**模块化单体架构**，围绕一条真实高并发票务主链路做深做透：

> **`余票热点查询 → 限量门票抢占下单 → 异步落单与支付确认 → 超时未支付关单回补 → 百万级订单分页查询`**

仓库完整保留了 **V1（同步直连 MySQL 基线）** 与 **V2（Redis 缓存治理 + 原子 Lua 预扣入队 + Redis Streams 异步削峰 + 双端对账补偿）** 两套实现，所有调优手段均附带同环境可复现的压测脚本、执行计划 JSON 与对照报告。

> **适用边界**：本项目定位为纯后端高并发专项实验与工程示范，无前端 UI 与登录鉴权模块（压测调用方直接传入 `user_id`）；MySQL 与 Redis 宿主机端口默认仅绑定 `127.0.0.1`。

## 🚀 核心特性

- **百万级 MySQL 慢查询实证调优**：`1万 → 10万 → 100万` 阶梯造数复现深分页与回表瓶颈，联合索引 + 游标分页将 P95 压至 `1.07 ms`（`97.5x` 提速）
- **渐进式余票缓存治理**：通过 `SESSION_CACHE_MODE` 支持 4 档可切换演进（`Cache Aside → 空值缓存 → Singleflight → 本地热 Key`），单机读吞吐达 `6,220 req/s`、命中率 `99.98%`
- **单条 Redis Lua 原子防超卖 + 入队**：一次 `EVAL` 原子完成幂等校验、窗口校验、限购累加、库存预扣与 `XADD` 入队，内置 `pcall` 异常回滚，500 并发抢 50 票零超卖
- **Redis Streams 异步削峰与跨 Worker 接管**：支持消费组积压削峰、数据库唯一约束幂等落库、`XAUTOCLAIM` 跨进程 PEL 故障接管、失败重试与独立死信队列（DLQ）
- **状态机 CAS 与双端幂等回补**：支付、取消与超时关单均走 MySQL 条件更新 CAS；仅首次状态转移触发 Redis Lua 幂等回补，防止重复取消误伤新订单
- **对账补偿与故障注入验收**：提供 `reconcile_stock.py` 按场次对账修复，修复前强校验消费组 `pending == 0 && lag == 0`，并通过 Lua CAS 安全清理孤立幂等键
- **AST 静态架构守卫**：自动化测试强制校验 `routes → schemas / services → repositories → db` 单向分层，杜绝跨层调用腐化
- **全链路 CI 质量门禁**：GitHub Actions 自动拉起真实 `MySQL 8.4` + `Redis 7.4` 容器，执行 `ruff`、AST 守卫与全部 **99 项**单元/并发/故障注入测试

## 🛠️ 技术栈

### 核心框架与异步运行层

- **Web 框架**：FastAPI（全异步 ASGI）+ Uvicorn + Pydantic v2 / pydantic-settings
- **Python 版本**：Python 3.12（支持 `>=3.11,<3.13`，使用 `uv` 管理依赖与锁文件）
- **数据访问层**：SQLAlchemy 2.0 Async + `aiomysql` + Alembic 数据库迁移

### 存储、缓存与消息队列

- **关系型数据库**：MySQL 8.4（InnoDB 行锁、`utf8mb4_0900_bin` 大小写敏感幂等键、`CHECK` 约束、联合覆盖索引）
- **缓存与原子脚本**：Redis 7.4（`BlockingConnectionPool`、Lua 原子预扣/回补/CAS 清理脚本）
- **异步消息队列**：Redis 7.4 Streams（消费组 `XGROUP` / `XREADGROUP` / `XACK` / `XAUTOCLAIM` / `XINFO GROUPS` + 独立死信流 `DLQ`）

### 压测与工程质量

- **并发压测**：`k6`（读写压测脚本区分 `201 Created` 与 `202 Accepted` 业务计数器）
- **测试与规范**：`pytest`、`pytest-asyncio`、`httpx`、`ruff`、AST 分层守护、GitHub Actions CI

## 🏗️ 系统架构与分层约束

系统采用严格的五层单向依赖架构（由 [test_layer_dependencies.py](./tests/architecture/test_layer_dependencies.py) 静态拦截违规导入）：

```text
routes  ──▶  schemas / services  ──▶  repositories  ──▶  db
                    └──────────▶ core ◀──────────┘
```

1. **路由层（`routes`）**：仅负责 HTTP 协议解析、状态码映射（如 `201` / `202` / `200` 重放）与 OpenAPI 契约声明
2. **契约层（`schemas`）**：Pydantic 请求/响应模型与边界参数校验（如非空白 `request_id`、票数上下界）
3. **服务层（`services`）**：编排缓存演进、同步/异步下单、消费者重试与死信、双端回补及对账补偿，严禁直接导入 `db` 层
4. **仓储层（`repositories`）**：封装 MySQL 事务 SQL、Redis Lua 脚本、Streams 消费组协议与缓存网关抽象
5. **基础设施层（`db` / `core`）**：SQLAlchemy ORM 模型、异步连接池、`RedisManager`、配置管理与统一业务异常

## 📊 五项可复现硬证据（实测成绩单）

<div align="center">
  <img src="./docs/images/benchmark-summary.svg" alt="同环境性能压测与调优对比图" width="760">
</div>

所有压测脚本、原始 `EXPLAIN ANALYZE` JSON 与对照报告均沉淀在 [docs/benchmarks/](./docs/benchmarks/)：

| 硬证据 | 核心实测结果 | 完整报告 |
| :--- | :--- | :--- |
| **1. MySQL 百万级慢查询调优** | `1万 → 10万 → 100万` 阶梯实测：100 万行深分页 `OFFSET` P50/P95 从 `91.64 / 104.25 ms` 降至联合索引 + 游标分页 **`0.63 / 1.07 ms`（`144.8x / 97.5x`）**，扫描行数 `40,119 → 20`；`COUNT(*)` 与对账 `GROUP BY` 均走覆盖索引（`Using index`），提速 `23.4x` 与 `8.3x` | [mysql-query-tuning.md](./docs/benchmarks/mysql-query-tuning.md) |
| **2. Redis 渐进缓存治理 + Lua 防超卖** | 空值缓存将 200 次穿透回源降至 `1` 次（`99.5%` 命中）；Singleflight 将 50 并发击穿合并为 `1` 次回源；单条 Lua 经 500 并发抢 50 票实库验收零超卖、10 并发释放仅回补 `1` 次 | [redis-cache-evolution.md](./docs/benchmarks/redis-cache-evolution.md) |
| **3. 异步削峰、消费幂等与 DLQ** | `RESERVE_STOCK_LUA` 原子合并预扣与 `XADD`（失败脚本内回滚）；Consumer 支持数据库唯一键幂等、`XAUTOCLAIM` 跨 Worker PEL 接管、失败重试与独立死信流 `stream:booking:dlq` | [async-peak-shaving.md](./docs/benchmarks/async-peak-shaving.md) |
| **4. 双端超时回补与故障注入对账** | 实库验证 3 类故障：短窗口（`2s`/`5s`）超时关单双端回补并重新可售；Redis 预扣未入队检测修复与孤立 `idem` CAS 清理；Consumer 崩溃 PEL 滞留 + 取消漏回补联合恢复，双端满足 `total_stock == available_stock + paid_qty` | [consistency-reconciliation.md](./docs/benchmarks/consistency-reconciliation.md) |
| **5. 同环境 V1 vs V2 全链路压测对照** | 单 worker 同进程实测（`50 VUs`，`0%` 错误率）：读热点 `892.25 → 6,219.68 req/s`（**`6.97x`**，P95 `87.94 → 9.36 ms`，缓存命中 `99.98%`）；抢票接口 `277.11 (201 Created) → 2,205.03 req/s (202 Accepted)`（**`7.96x`**，P95 `246.03 → 57.74 ms`），1,000 单积压 `6.56s` 平滑落库；5 秒超时窗口，1,000 笔到期订单批量关单及双端回补耗时 `4.44s` | [v1-vs-v2-comparison.md](./docs/benchmarks/v1-vs-v2-comparison.md)（V1 基线见 [v1-baseline.md](./docs/benchmarks/v1-baseline.md)） |

## 📁 项目结构

```text
scenic-ticket-booking/
├── .github/workflows/
│   └── ci.yml                              # GitHub Actions CI（Ruff + AST + MySQL 8.4/Redis 7.4 全量测试）
├── alembic/                                # Alembic 数据库版本迁移（建表 / 强约束 / 联合覆盖索引）
│   └── versions/
│       ├── 0001_initial_schema.py
│       ├── 0002_hardening_constraints.py
│       └── 0003_add_order_query_indexes.py
├── app/
│   ├── core/                               # 全局配置、统一业务异常、订单状态机枚举
│   ├── db/                                 # ORM 模型、异步数据库与 Redis 连接池封装
│   ├── repositories/                       # MySQL 事务仓储、Redis Lua 原子脚本、Streams 与缓存网关
│   │   ├── booking_repo.py                 # V1 同步事务、V2 异步幂等落库、CAS 支付/取消/关单、游标分页
│   │   ├── booking_stream_repo.py          # Streams 消费组、XAUTOCLAIM 跨 Worker 接管、DLQ 与 lag 统计
│   │   ├── stock_lua_repo.py               # 原子预扣+XADD Lua、幂等回补 Lua、CAS 清理孤立幂等键
│   │   └── session_cache_repo.py           # 场次缓存读写与失效封装
│   ├── routes/                             # V1 / V2 RESTful 路由与健康检查
│   ├── schemas/                            # Pydantic 请求/响应契约模型
│   ├── services/                           # 核心业务编排（渐进缓存、V1/V2 下单、消费者、对账补偿）
│   └── main.py                             # FastAPI 应用装配与生命周期管理
├── benchmarks/                             # k6 并发压测脚本（热点读 / 限量票抢占）
├── docs/
│   ├── images/                             # README 架构封面图与实测对比矢量图
│   └── benchmarks/                         # 5 项硬证据完整报告与 MySQL EXPLAIN 原始数据
├── scripts/                                # 造数、预热、消费者 Worker、双端核验与对账补偿 CLI
├── tests/
│   ├── architecture/                       # AST 单向分层静态守护测试
│   ├── unit/                               # 高速单元测试（状态机、缓存策略、对账与边界）
│   └── integration/                        # 真机 MySQL 8.4 + Redis 7.4 并发防超卖与故障注入测试
├── docker-compose.yml                      # MySQL 8.4 + Redis 7.4 容器编排
├── pyproject.toml                          # 项目依赖与 Ruff / Pytest 配置
└── .env.example                            # 环境变量模板
```

## 🔐 核心工程模块

### 1. 渐进式余票缓存治理（`SessionCacheService`）

- 按问题逐层引入并支持通过 `SESSION_CACHE_MODE` 独立观测对比：`cache_aside`（基础旁路 + TTL 随机抖动防雪崩）→ `null_cache`（空值哨兵防穿透）→ `singleflight`（进程内 `asyncio.Future` 合并防热点击穿）→ `local_hot`（1s 短 TTL 本地 LRU 热 Key 抗极限读并发）。
- 内置 `/api/v2/cache/metrics` 实时输出 `local_hits`、`redis_hits`、`null_hits`、`db_fetches`、`singleflight_coalesced` 与 `cache_hit_rate`。

### 2. 原子 Lua 防超卖与异步削峰（`StockLuaRepository` + `BookingConsumerService`）

- **写入口**：`RESERVE_STOCK_LUA` 单次原子执行幂等重放判断 → 场次开售与时间窗校验 → 单人限购校验 → 扣库存并累加配额 → 写入幂等凭证 → `XADD` 写入订单流；若 `XADD` 返回 Redis 错误，通过 `redis.pcall` 在脚本退出前无痕恢复库存、配额与幂等键。
- **消费端**：拉取优先级为 `0`（本消费者未确认 PEL）→ `XAUTOCLAIM`（接管停机/超时 Worker 的孤儿 PEL）→ `>`（新消息）；落库依赖 MySQL `UK(request_id)`/`UK(order_no)` 绝对幂等，失败达到 `max_retries` 后保留完整现场投入 `stream:booking:dlq`。

### 3. 双端超时回补与对账补偿（`ReconciliationService`）

- 取消订单与超时关单以 **MySQL 为真相源**：仅在 MySQL CAS 首次变更成功时触发 Redis 幂等回补并失效读缓存，Redis 抖动不阻断 MySQL 提交。
- `ReconciliationService` 在执行 `--repair` 前强制确认消费组 `pending == 0` 且 `lag == 0` 且 MySQL 内部守恒健康，随后用 MySQL 快照覆盖校准 Redis，并以 Lua CAS 删除孤立幂等键，保证终态严格满足 `total_stock == available_stock + paid_qty`。

### 4. 百万级 MySQL 索引与游标分页调优

- 针对 `100万` 订单表实测定位 `OFFSET` 深分页回表与 `GROUP BY` 临时表瓶颈，通过联合覆盖索引 `idx_booking_order_user_status_id(user_id, status, id DESC)`、`idx_booking_order_session_status_qty(session_id, status, quantity)` 与 `LIMIT + 1` 游标分页，消除深分页扫描放大与回表开销。

## 🔍 API 文档与接口一览

启动服务后访问内置 OpenAPI 交互文档：

- **Swagger UI**：`http://127.0.0.1:8000/docs`
- **健康探活**：`http://127.0.0.1:8000/health`

| 接口 | 方法 | 说明 |
| :--- | :---: | :--- |
| `/health` | `GET` | 服务与数据库连接状态检查 |
| `/api/v1/sessions/{session_id}` | `GET` | V1 直查 MySQL 场次余票 |
| `/api/v2/sessions/{session_id}` | `GET` | V2 渐进式缓存余票查询 |
| `/api/v2/cache/metrics` | `GET` | V2 缓存命中率、回源与 Singleflight 合并指标 |
| `/api/v1/bookings` | `POST` | V1 同步事务行锁下单（`201 Created` / 重放 `200 OK`） |
| `/api/v2/bookings` | `POST` | V2 原子 Lua 预扣入队异步下单（`202 Accepted` / 重放 `200 OK`） |
| `/api/v2/stream/stats` | `GET` | Redis 消息流长度、消费组 `lag`、PEL 待确认数与 DLQ 长度 |
| `/api/v1/orders/{order_no}` | `GET` | 查询单笔订单详情 |
| `/api/v1/orders/{order_no}/pay` | `POST` | 状态机 CAS 幂等支付确认 |
| `/api/v1/orders/{order_no}/cancel` | `POST` | 状态机 CAS 取消订单并双端幂等回补库存 |
| `/api/v1/orders` | `GET` | 传统 `OFFSET` 分页查询用户订单 |
| `/api/v1/orders/cursor` | `GET` | 联合索引 + `cursor_id` 游标分页查询用户订单 |

## 🔧 快速开始与压测复现

### 环境要求

- Python `3.11` – `3.12` & [`uv`](https://docs.astral.sh/uv/)
- MySQL `8.4+` & Redis `7.0+`（或 Docker Compose）
- `k6`（可选，仅执行压测脚本时需要）

### 1. 克隆并启动服务

```bash
git clone https://github.com/he2542/scenic-ticket-booking.git
cd scenic-ticket-booking
cp .env.example .env

# 启动 MySQL 8.4 与 Redis 7.4 容器
docker compose --profile v2 up -d

# 安装依赖、执行迁移并启动单进程服务
uv sync
uv run alembic upgrade head
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log
```

### 2. 运行代码检查与全量测试（99 项）

```bash
uv run ruff check .
RUN_DB_TESTS=1 uv run pytest -v
```

### 3. 复现 V1 vs V2 同口径压测与对账补偿

在独立压测环境中安装 `k6`，启动应用前将 `.env` 设为 `ORDER_EXPIRE_SECONDS=5`、`ORDER_SWEEP_ENABLED=false`。两次初始化使用不同景区编码，分别用输出的 `session_id` 替换 `<V1_SESSION_ID>` 和 `<V2_SESSION_ID>`：

```bash
# 1. 初始化独立压测场次
uv run python scripts/seed_v1_baseline.py --spot-code SPOT_BENCH_V1 --stock 1000 --limit 1
uv run python scripts/seed_v1_baseline.py --spot-code SPOT_BENCH_V2 --stock 1000 --limit 1

# 2. 压测 V1 同步落库并核验一致性
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v1 -e SESSION_ID=<V1_SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js
uv run python scripts/verify_consistency.py --session-id <V1_SESSION_ID>

# 3. 预热 V2 场次 Redis 库存并执行同负载压测
uv run python scripts/warmup_redis_stock.py --session-id <V2_SESSION_ID>
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v2 -e SESSION_ID=<V2_SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js

# 4. 启动独立 Worker 排空积压并核验双端一致性
uv run python scripts/run_booking_consumer.py --consumer-name worker-1 --batch-size 100 --drain
uv run python scripts/verify_consistency.py --session-id <V2_SESSION_ID> --check-redis

# 5. 等待 5 秒超时窗口后执行按场次批量关单与双端回补核验
sleep 6
uv run python scripts/reconcile_stock.py --session-id <V2_SESSION_ID> --close-expired --expect-no-pending
```

如需在故障演练后修复库存偏差，先暂停该场次写入，再执行带排空校验的补偿命令（仅在消费组 `pending == 0 && lag == 0` 且 MySQL 校验通过时校准 Redis 并以 Lua CAS 清理孤立幂等键）：

```bash
uv run python scripts/reconcile_stock.py --session-id <V2_SESSION_ID> --drain-stream --repair
```

## 🤝 贡献指南

欢迎通过 Issue 与 Pull Request 交流高并发压测方案或改进建议：

1. Fork 本仓库并从 `main` 切出特性分支（`git checkout -b feat/your-feature`）
2. 确保通过 `uv run ruff check .` 与 `tests/architecture` 单向分层守卫
3. 为新增并发或一致性逻辑补充对应单元测试与集成测试，确保 CI 全绿后提交 PR

## 🙏 致谢

感谢以下优秀的开源项目为本专项提供基础设施支撑：

- [FastAPI](https://fastapi.tiangolo.com/) · [SQLAlchemy](https://www.sqlalchemy.org/) · [Alembic](https://alembic.sqlalchemy.org/)
- [MySQL](https://www.mysql.com/) · [Redis](https://redis.io/) · [Grafana k6](https://k6.io/) · [Ruff](https://docs.astral.sh/ruff/)

---

<div align="center">
  <p>用可复现的数据说话 · 回归高并发后端工程本质</p>
  <p>© 2026 <a href="https://github.com/he2542">he2542</a> · Scenic Ticket Booking</p>
</div>
