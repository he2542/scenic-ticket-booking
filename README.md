# scenic-ticket-booking

热门景区预约与限量票务高并发后端专项项目（**FastAPI Async + SQLAlchemy 2.0 + MySQL 8.4 + Redis 7.4 + Redis Streams 异步削峰 + 对账补偿**）。

本项目定位为**纯后端高并发工程演进与压测对照仓库**：采用模块化单体架构，聚焦单条高并发核心链路（`余票查询 → 限量门票抢占下单 → 异步落单与支付确认 → 超时未支付关单回补 → 订单分页查询`），所有性能优化均通过同环境可复现对照实验沉淀数据与脚本。

---

## 一、核心架构与工程边界

### 1. 端到端数据流

```mermaid
flowchart LR
    Client["客户端 / k6 压测"] --> ReadV2["GET /api/v2/sessions/{id}"]
    ReadV2 --> L1["L1 本地热 Key (1s TTL)"]
    L1 -- Miss --> L2["L2 Redis 7.4 (TTL+抖动/空值)"]
    L2 -- Miss --> SF["Singleflight 请求合并"]
    SF --> MySQL["MySQL 8.4 (InnoDB)"]

    Client --> BookV2["POST /api/v2/bookings"]
    BookV2 --> Lua["Redis Lua 原子预扣 + XADD<br/>(幂等/窗口/限购/库存/入队)"]
    Lua -- 失败 --> R409["409 售罄 / 限购 / 冲突"]
    Lua -- 成功 --> R202["202 Accepted (QUEUED)"]
    Lua --> Stream["Redis Streams 消费组<br/>(PEL + XAUTOCLAIM + DLQ)"]
    Stream --> Worker["异步落库 Worker<br/>UK(request_id/order_no) 幂等"]
    Worker --> MySQL

    Sweep["取消 / 超时关单 + 对账补偿<br/>reconcile_stock.py"] --> MySQL
    Sweep --> LuaRel["Redis Lua 幂等回补 / 校准"]
```

### 2. 单向分层架构与 AST 守卫

由 [test_layer_dependencies.py](./tests/architecture/test_layer_dependencies.py) 在每次 CI 中静态校验，禁止跨层与反向依赖：

```text
routes -> schemas / services -> repositories -> db
                  \-> core <-/
```

### 3. 适用边界
- 纯后端 RESTful OpenAPI 服务，无前端 UI 与微服务拆分；
- MySQL 与 Redis 宿主机端口默认仅绑定 `127.0.0.1`，压测接口直接传入 `user_id`（不含登录鉴权模块），专注并发正确性与数据库/缓存性能验证。

---

## 二、5 项可复现硬证据总览

所有压测脚本、原始执行计划 JSON 与对照报告均沉淀在 [docs/benchmarks/](./docs/benchmarks/)：

| 硬证据 | 实测核心数据 | 完整报告 |
| :--- | :--- | :--- |
| **1. MySQL 百万级慢查询调优** | `1万 → 10万 → 100万` 阶梯实测：100 万行深分页 `OFFSET` P50/P95 从 `91.64 / 104.25 ms` 降至联合索引 + 游标分页 **`0.63 / 1.07 ms`（`144.8x / 97.5x`）**，扫描行数 `40,119 → 20`；`COUNT(*)` 与对账 `GROUP BY` 均走覆盖索引（`Using index`），加速 `23.4x` 与 `8.3x` | [mysql-query-tuning.md](./docs/benchmarks/mysql-query-tuning.md) |
| **2. Redis 渐进缓存治理 + Lua 原子防超卖** | 4 档可切换演进：空值缓存将 200 次穿透回源降至 `1` 次（`99.5%` 命中）；Singleflight 将 50 并发击穿合并为 `1` 次回源；单条 Lua 脚本经 500 并发抢 50 票实库验收零超卖、10 并发释放仅回补 `1` 次 | [redis-cache-evolution.md](./docs/benchmarks/redis-cache-evolution.md) |
| **3. 异步削峰、消费幂等与死信队列** | `RESERVE_STOCK_LUA` 原子合并预扣与 `XADD`（失败脚本内回滚）；Consumer 支持重复消息数据库唯一键幂等、`XAUTOCLAIM` 跨 Worker PEL 接管、失败重试与独立死信流 `stream:booking:dlq` | [async-peak-shaving.md](./docs/benchmarks/async-peak-shaving.md) |
| **4. 双端超时回补与故障注入对账补偿** | 实库验证 3 类故障：短窗口（`2s`/`5s`）超时关单双端回补并重新可售；Redis 预扣未入队少卖检测、修复与孤立 `idem` 清理；Consumer 崩溃 PEL 滞留 + 取消漏回补联合恢复，双端满足 `total_stock == available_stock + paid_qty` | [consistency-reconciliation.md](./docs/benchmarks/consistency-reconciliation.md) |
| **5. 同环境 V1 vs V2 全链路压测对照** | 单 worker 同进程实测（`50 VUs`，0% 错误率）：读热点 `892.25 → 6,219.68 req/s`（**`6.97x`**，P95 `87.94 → 9.36 ms`，缓存命中 `99.98%`）；抢票接口 `277.11 (201 Created) → 2,205.03 req/s (202 Accepted)`（**`7.96x`**，P95 `246.03 → 57.74 ms`），1,000 单积压 `6.56s` 平滑落库。5 秒超时窗口，1,000 笔到期订单批量关单及双端回补耗时 `4.44s` | [v1-vs-v2-comparison.md](./docs/benchmarks/v1-vs-v2-comparison.md)（V1 冻结基线见 [v1-baseline.md](./docs/benchmarks/v1-baseline.md)） |

---

## 三、核心接口一览

| 接口 | 说明 |
| :--- | :--- |
| `GET /health` | 服务与数据库连接探活 |
| `GET /api/v1/sessions/{session_id}` | V1 直查 MySQL 场次余票 |
| `GET /api/v2/sessions/{session_id}` | V2 渐进缓存余票查询（`local_hot / singleflight / null_cache / cache_aside`） |
| `GET /api/v2/cache/metrics` | V2 缓存命中率、回源次数与 Singleflight 合并统计 |
| `POST /api/v1/bookings` | V1 同步事务行锁防超卖下单（返回 `201 Created` / 重放 `200 OK`） |
| `POST /api/v2/bookings` | V2 原子 Lua 预扣入队异步下单（返回 `202 Accepted` / 重放 `200 OK`） |
| `GET /api/v2/stream/stats` | Redis 消息流长度、消费组未投递数（`lag`）、PEL 待确认数与 DLQ 长度 |
| `GET /api/v1/orders/{order_no}` | 查询单笔订单状态 |
| `POST /api/v1/orders/{order_no}/pay` | 状态机 CAS 幂等支付确认 |
| `POST /api/v1/orders/{order_no}/cancel` | 状态机 CAS 取消订单并双端幂等回补库存 |
| `GET /api/v1/orders` | 传统 `OFFSET` 分页查询用户订单 |
| `GET /api/v1/orders/cursor` | 联合索引 + `cursor_id` 游标分页查询用户订单 |

---

## 四、快速启动与复现

### 1. 启动依赖与迁移

```bash
cp .env.example .env
docker compose --profile v2 up -d
uv sync
uv run alembic upgrade head
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log
```

启动后访问健康检查 `http://127.0.0.1:8000/health` 或 OpenAPI 文档 `http://127.0.0.1:8000/docs`。

### 2. 运行代码检查与全量测试

```bash
uv run ruff check .
RUN_DB_TESTS=1 uv run pytest -v
```

### 3. 运行异步消费者、对账补偿与压测脚本

在独立压测环境中安装 k6，启动应用前将 `.env` 设为 `ORDER_EXPIRE_SECONDS=5`、`ORDER_SWEEP_ENABLED=false`。压测结束后再启动消费者。两次初始化使用不同的景区编码，分别用输出的 `session_id` 替换 `<V1_SESSION_ID>` 和 `<V2_SESSION_ID>`。重复初始化会清空对应场次的订单和限购记录。

```bash
# 初始化独立场次，分别记录场次编号
uv run python scripts/seed_v1_baseline.py --spot-code SPOT_BENCH_V1 --stock 1000 --limit 1
uv run python scripts/seed_v1_baseline.py --spot-code SPOT_BENCH_V2 --stock 1000 --limit 1

# 压测 V1 并核验同步落库结果
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v1 -e SESSION_ID=<V1_SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js
uv run python scripts/verify_consistency.py --session-id <V1_SESSION_ID>

# 预热 V2 场次的 Redis 库存和配额，再执行同负载压测
uv run python scripts/warmup_redis_stock.py --session-id <V2_SESSION_ID>
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v2 -e SESSION_ID=<V2_SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js

# 排空积压并核验双端库存
uv run python scripts/run_booking_consumer.py --consumer-name worker-1 --batch-size 100 --drain
uv run python scripts/verify_consistency.py --session-id <V2_SESSION_ID> --check-redis

# 等待订单到期，再触发批量关单与双端回补
sleep 6
uv run python scripts/reconcile_stock.py --session-id <V2_SESSION_ID> --close-expired --expect-no-pending
```

如需修复库存偏差，先暂停该场次写入，再单独执行以下命令。只有消费组的 `pending` 和 `lag` 均为零且 MySQL 校验通过时，才会校准库存和配额、清理孤立幂等键。

```bash
uv run python scripts/reconcile_stock.py --session-id <V2_SESSION_ID> --drain-stream --repair
```
