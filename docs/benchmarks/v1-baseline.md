# V1 同步直连 MySQL 基线压测报告

> 本报告记录 V1 最小闭环（纯 FastAPI + MySQL 8.4.0 同步事务，无 Redis 缓存、无消息队列削峰）在完成阶段一自审加固（含 `0002` 约束迁移与逐用户核验）后的实测性能与并发正确性基线，作为后续缓存治理、Lua 原子预扣与异步削峰（V2）的同口径对照组。

## 一、压测环境与配置口径

| 项目 | 配置参数 |
| :--- | :--- |
| 宿主机硬件 | Windows 11（16 逻辑核 / 15.2 GB RAM） |
| 应用进程 | Python 3.12.14 + FastAPI + `uvicorn`（单 worker，`--no-access-log`，`ORDER_SWEEP_ENABLED=false`） |
| 数据库 | MySQL 8.4.0 Community Server（`utf8mb4_0900_ai_ci`，`request_id`/`order_no` 列显式 `utf8mb4_0900_bin`，`innodb_buffer_pool_size=256M`，`max_connections=300`） |
| 连接池配置 | `DB_POOL_SIZE=20`，`DB_MAX_OVERFLOW=20`，`DB_ECHO=false` |
| 压测客户端 | `k6 v2.4.0`（同机回环 `127.0.0.1` 发压） |
| 数据准备 | 单场次 `total_stock=1000`，`available_stock=1000`，`per_user_limit=1` |

## 二、实测结果汇总

### 1. 场景 A：场次余票查询（`GET /api/v1/sessions/{session_id}`）

负载：`50 VUs` 持续 `20s`，全量直查 MySQL（`ticket_session JOIN scenic_spot`）。

| 指标 | V1 实测值 |
| :--- | :---: |
| 总请求数（`http_reqs`） | `13,426` |
| 吞吐量（RPS） | **`670.17 req/s`** |
| 平均延迟（avg） | `74.52 ms` |
| P50 延迟 | **`71.53 ms`** |
| P95 延迟 | **`106.90 ms`** |
| P99 延迟 | **`120.20 ms`** |
| 系统错误率（`http_req_failed`） | **`0%`** |
| 响应校验通过率（`checks`） | **`100%`** |

### 2. 场景 B：热点单场次限量抢票（`POST /api/v1/bookings`）

负载：`50 VUs` 并发执行 `4,000` 次独立用户（唯一 `user_id` + 唯一 `request_id`）抢购 `1,000` 张限量门票。

| 指标 | V1 实测值 | 口径说明 |
| :--- | :---: | :--- |
| 总请求数（`http_reqs`） | `4,000` | 4,000 个不同用户并发抢 1,000 张票 |
| 吞吐量（RPS） | **`222.81 req/s`** | 相比读接口下降约 67% |
| 平均延迟（avg） | `223.55 ms` | - |
| P50 延迟 | **`217.74 ms`** | - |
| P95 延迟 | **`288.34 ms`** | - |
| P99 延迟 | **`312.91 ms`** | - |
| **最终落单成功（`booking_created_201`）** | **`1,000`** | V1 为同步落库，201 即最终落单成功 |
| **幂等重放命中（`booking_replayed_200`）** | **`0`** | 独立用户场景预期为 0 |
| **请求受理成功（`booking_accepted_202`）** | **`0`** | 预留口径，用于后续 V2 异步削峰对照 |
| **正常售罄拦截（`booking_out_of_stock_409`）** | **`3,000`** | 严格按 `code === "OUT_OF_STOCK"` 统计 |
| **限购拦截（`booking_limit_exceeded_409`）** | **`0`** | 独立用户场景预期为 0 |
| **非预期系统错误（`booking_unexpected_error`）** | **`0`** | 系统错误率 **`0%`** |

### 3. 压测后逐用户一致性核验（`scripts/verify_consistency.py`）

```json
{
  "session_id": 14,
  "total_stock": 1000,
  "available_stock": 0,
  "per_user_limit": 1,
  "orders": { "PENDING_PAY": { "count": 1000, "qty": 1000 } },
  "pending_qty": 1000,
  "paid_qty": 0,
  "active_qty": 1000,
  "sum_booked_qty": 1000,
  "max_booked_qty": 1,
  "user_quota_mismatch_count": 0,
  "user_over_limit_count": 0,
  "ok": true,
  "failures": []
}
```

核验结论：
- 全局库存守恒：`total_stock(1000) == available_stock(0) + active_qty(1000)`；
- 逐用户核验：全部 1,000 名中签用户的有效订单量与 `user_session_quota.booked_qty` 逐一完全一致（`user_quota_mismatch_count == 0`），且无任何用户超限购（`user_over_limit_count == 0`）。

## 三、V1 实测瓶颈与下阶段验证假设

1. **读余票全量回源 MySQL**：50 并发读单场次时，每条请求均穿透 MySQL 执行主键关联查询，吞吐为 `670.2 req/s`、P95 为 `106.9 ms`（大阶段 3 将通过 Redis Cache Aside → 空值/Singleflight/本地热 Key 逐项对照验证缓存收益）。
2. **写热点高开销事务路径**：抢票成功路径在单事务内包含 **6 条业务 SQL**（幂等查询、场次查询、库存原子扣减、限购行初始化、限购原子累加、插入订单）加事务提交；售罄路径在事务回滚后还会做一次幂等重查。在 50 并发抢同一场次时，吞吐降至 `222.8 req/s`、P95 拉升至 `288.3 ms`。热点行锁争用、多步 SQL 往返与连接池排队是主要瓶颈假设，将在大阶段 3 通过 Redis Lua 原子预扣 + 异步削峰在同环境下做直接对照验证。

## 四、一键复现命令

```bash
# 1. 启动 MySQL 8.4.0（Docker 方式）并执行全部迁移
cp .env.example .env
docker compose up -d mysql
uv run alembic upgrade head

# 2. 初始化/重置压测场次（记录输出 JSON 中的 session_id）
uv run python scripts/seed_v1_baseline.py --stock 1000 --limit 1

# 3. 启动单进程 V1 服务（关闭后台扫单，保持纯压测口径）
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log

# 4. 执行余票读基准与抢票写热点基准（将 <SESSION_ID> 替换为步骤 2 输出值）
k6 run -e BASE_URL=http://127.0.0.1:8000 -e SESSION_ID=<SESSION_ID> -e VUS=50 -e DURATION=20s benchmarks/v1_session_read.js
k6 run -e BASE_URL=http://127.0.0.1:8000 -e SESSION_ID=<SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js

# 5. 执行逐用户一致性核验
uv run python scripts/verify_consistency.py --session-id <SESSION_ID>
```
