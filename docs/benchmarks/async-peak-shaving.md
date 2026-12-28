# Redis Lua 原子防超卖与 Redis Streams 异步削峰报告（硬证据 2 & 3）

> 本报告记录 V2 写路径改造（**Redis 7.4 Lua 原子预扣 + Redis Streams 消费组异步落库 + 重试/DLQ**）的架构取舍、并发防超卖验证、同环境 V1 vs V2 对照压测、积压消费恢复与幂等/死信验收结果。

## 一、消息队列选型依据

- 本机开发/压测环境为 Windows 11 且未安装 Docker Desktop / WSL2，无法直接拉起单节点 KRaft Kafka 容器；按项目既定务实原则，避免在容器环境排障上耗费时间，选用同版本 **Redis 7.4.11 Streams**（`XADD` + `XGROUP` + `XREADGROUP` + `XACK` + `XPENDING` + 独立死信流 `stream:booking:dlq`）。
- 仓库 [docker-compose.yml](../../docker-compose.yml) 同步保留标准 `redis:7-alpine`（`127.0.0.1:6379`，`512m / 1C`）编排，确保容器环境一键复现。

---

## 二、Redis Lua 原子预扣防超卖验证（硬证据 2 - Lua 部分）

实现位置：[app/repositories/stock_lua_repo.py](../../app/repositories/stock_lua_repo.py)，在单次 `EVAL` 中原子完成：幂等检查（大小写敏感）→ 售卖窗口校验 → 单人限购校验 → 余票校验 → 扣库存 + 累加限购 + 写幂等凭证。

真机 Redis 7.4.11 + MySQL 8.4.0 并发集成测试（[test_stock_lua_redis_db.py](../../tests/integration/test_stock_lua_redis_db.py)）结果：

| 验收场景 | 并发量 / 参数 | 实测结果 |
| :--- | :---: | :--- |
| **高并发防超卖** | 500 独立用户并发抢 50 张票 | 恰好 `50` 个 `OK`、`450` 个 `OUT_OF_STOCK`，Redis `available_stock == 0`，`SUM(quotas) == 50` |
| **单人限购防穿透** | 同用户 20 并发（不同 `request_id`）抢限购 2 张 | 恰好 `2` 个 `OK`、`18` 个 `LIMIT_EXCEEDED`，`quotas[uid] == 2` |
| **幂等重放与大小写敏感** | 同 `request_id` 20 并发 + 篡改参数 + `Req-X` vs `req-x` | `1` 个 `OK` + `19` 个 `REPLAY`（共享单号）；篡改参数报 `IDEMPOTENCY_CONFLICT`；大小写独立成单 |
| **原子幂等回补** | 同单号 10 并发 `release_atomic` | 仅实际释放 `1` 次，余票与限购精准还原且受 `total_stock` 上界保护 |

---

## 三、同环境 V1（同步直写）vs V2（异步削峰）实测对比（硬证据 3）

### 1. 压测环境与同口径参数
- **应用进程**：单 worker `uvicorn app.main:app --no-access-log`，同进程内暴露 `/api/v1/bookings` 与 `/api/v2/bookings`；
- **数据库与缓存**：MySQL 8.4.0（`256M` Buffer Pool，`DB_POOL_SIZE=20`）+ Redis 7.4.11（`256M`，`BlockingConnectionPool max_connections=100`）；
- **负载**：`k6 v2.4.0`，`50 VUs` 并发发送 **`4,000` 个独立用户**抢购 **`1,000` 张**限量票（`per_user_limit=1`）。

### 2. 核心压测结果（严格区分“请求受理成功 202”与“最终落单成功 201”）

| 指标 | **V1 同步直连 MySQL** (`POST /api/v1/bookings`) | **V2 Redis Lua + Streams 异步削峰** (`POST /api/v2/bookings`) | 变化幅度 |
| :--- | :---: | :---: | :---: |
| 总请求数（`http_reqs`） | `4,000` | `4,000` | 同负载 |
| **接口吞吐量 (RPS)** | `288.28 req/s` | **`2,260.58 req/s`** | **`7.84x`** |
| 平均延迟（avg） | `172.96 ms` | **`21.95 ms`** | `-87.3%` |
| **P50 延迟** | `156.64 ms` | **`17.63 ms`** | **`-88.7%` (`8.9x`)** |
| **P95 延迟** | `246.30 ms` | **`51.75 ms`** | **`-79.0%` (`4.8x`)** |
| **P99 延迟** | `264.72 ms` | **`82.81 ms`** | **`-68.7%` (`3.2x`)** |
| **最终落单成功（`201 Created`）** | **`1,000`** | `0`（由异步 Worker 落库） | 口径独立统计 |
| **请求受理成功（`202 Accepted`）** | `0` | **`1,000`** | 口径独立统计 |
| 正常售罄拦截（`409 OUT_OF_STOCK`） | `3,000` | `3,000` | 完全一致 |
| 限购拦截 / 幂等重放 / 系统错误 | `0 / 0 / 0` | `0 / 0 / 0` | **`0%` 系统错误率** |

### 3. 消息积压制造、异步消费恢复与最终一致性核验
- **积压制造**：压测期间刻意未启动 Consumer Worker，4,000 次抢票请求在 **1.77 秒**内受理完毕，Redis Stream 精准积压 **`1,000` 条**待落库订单（此时 MySQL 写压力为 0）。
- **消费恢复**：启动独立 Worker（[scripts/run_booking_consumer.py](../../scripts/run_booking_consumer.py)，单进程 `batch_size=100`）：
  - 首批 `--once` 消费 `100` 条耗时 `1.251s`（`created=100, dlq=0`）；
  - 随后 `--drain` 排空剩余 `900` 条耗时 `6.024s`（`created=900, dlq=0`，约 `149 单/秒`）；
  - 总计 1,000 笔订单平滑写库，无一条失败或进入 DLQ。
- **逐用户最终一致性核验（[scripts/verify_consistency.py](../../scripts/verify_consistency.py)）**：
  - `total_stock=1000`, `available_stock=0`, `pending_qty=1000`, `sum_booked_qty=1000`, **`user_quota_mismatch_count=0`**, **`user_over_limit_count=0`**, **`ok=true`**。

### 4. 消费幂等、失败重试与死信队列（DLQ）实库验证
集成测试 [test_booking_v2_async_db.py](../../tests/integration/test_booking_v2_async_db.py) 已在真实 MySQL 8.4 + Redis 7.4 上验证：
- **重复消息绝对幂等**：对已落库订单消息重复 `XADD` 投递 `3` 次，Consumer 通过数据库 `UK(request_id)`/`UK(order_no)` 判重与 1062 冲突回滚重查，返回 `deduplicated=3, created=0`，全部 `XACK`，MySQL 库存仅扣 1 次；
- **失败重试与 DLQ**：投递 `1` 条指向不存在场次的坏消息，经历 `max_retries=3`（`retried=2, dlq=1`）后精准落入 `stream:booking:dlq`（保留原载荷、`origin_entry_id`、`attempt=2`、`error`、`failed_at`）并 `XACK` 原流，不阻塞主消费流（`pending_count=0`）。
- **原子预扣入队与失败回滚**：`RESERVE_STOCK_LUA` 将 `XADD` 并入同一脚本原子执行，省去一次 Redis RTT 并消除“预扣完成至入队完成”窗口期并发重试读到未入队单号的竞态；当 `XADD` 返回 Redis 错误时，脚本通过 `redis.pcall` 在退出前恢复 `available_stock`、`quota` 与 `idem` 键（集成测试 `test_v2_failed_xadd_allows_same_request_retry` 已实库验证）。
- **跨 Worker PEL 故障接管**：Consumer 按 `0`（本消费者未确认）→ `XAUTOCLAIM`（接管其他已停机/超时消费者的 PEL，默认 `BOOKING_STREAM_CLAIM_IDLE_MS=30000`）→ `>`（新消息）顺序拉取，已由 `test_v2_cross_worker_xautoclaim_takeover` 实库验证跨进程故障接管与库存守恒；同时移除 `persist_async_order` 读取 `per_user_limit` 的多余 `FOR UPDATE`，缩短 MySQL 行锁持有时间。
- **全量回归与复验**：加固后 `uv run ruff check .` 与 `RUN_DB_TESTS=1 uv run pytest -v` **75 项测试全部通过**；同口径 50 VUs × 4,000 用户抢 1,000 张票复验结果 `booking_accepted_202=1000`、`booking_out_of_stock_409=3000`、`error_rate=0`，单进程排空 1,000 单并经 `verify_consistency.py` 核验 `user_quota_mismatch_count=0`、`ok=true`。

---

## 四、一键复现命令

```bash
# 1. 重置场次并预热至 Redis 7
uv run python scripts/seed_v1_baseline.py --stock 1000 --limit 1
uv run python scripts/warmup_redis_stock.py --session-id <SESSION_ID>

# 2. 启动单进程应用（同进程分别对照 V1 与 V2）
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log

# 3. 执行 V2 异步削峰抢票压测（先不启 Worker 观测积压）
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v2 -e SESSION_ID=<SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js

# 4. 启动独立 Worker 排空积压并核验 MySQL 逐用户一致性
uv run python scripts/run_booking_consumer.py --consumer-name bench-worker --batch-size 100 --drain
uv run python scripts/verify_consistency.py --session-id <SESSION_ID>
```
