# V1 同步直连 MySQL 基线压测报告

> 本报告记录 V1 最小闭环（纯 FastAPI + MySQL 8.4 同步事务，无 Redis 缓存、无消息队列削峰）的实测性能与并发正确性基线，作为后续缓存治理、Lua 原子预扣与异步削峰（V2）的同口径对照组。

## 一、压测环境与配置口径

| 项目 | 配置参数 |
| :--- | :--- |
| 宿主机硬件 | Windows 11（16 逻辑核 / 15.2 GB RAM） |
| 应用进程 | Python 3.12.14 + FastAPI + `uvicorn`（单 worker，`--no-access-log`） |
| 数据库 | MySQL 8.4.0 Community Server（`utf8mb4_0900_ai_ci`，`innodb_buffer_pool_size=256M`，`max_connections=300`） |
| 连接池配置 | `DB_POOL_SIZE=20`，`DB_MAX_OVERFLOW=20`，`DB_ECHO=false` |
| 压测客户端 | `k6 v2.4.0`（同机本机回环 `127.0.0.1` 发压） |
| 数据准备 | 单场次 `total_stock=1000`，`available_stock=1000`，`per_user_limit=1` |

## 二、实测结果汇总

### 1. 场景 A：场次余票查询（`GET /api/v1/sessions/{session_id}`）

负载：`50 VUs` 持续 `20s`，全量直查 MySQL（`ticket_session JOIN scenic_spot`）。

| 指标 | V1 实测值 |
| :--- | :---: |
| 总请求数（`http_reqs`） | `16,601` |
| 吞吐量（RPS） | **`828.84 req/s`** |
| 平均延迟（avg） | `60.13 ms` |
| P50 延迟 | **`57.20 ms`** |
| P95 延迟 | **`90.42 ms`** |
| P99 延迟 | **`96.84 ms`** |
| 系统错误率（`http_req_failed`） | **`0%`** |
| 响应校验通过率（`checks`） | **`100%`** |

### 2. 场景 B：热点单场次限量抢票（`POST /api/v1/bookings`）

负载：`50 VUs` 并发执行 `4,000` 次独立用户（唯一 `user_id` + 唯一 `request_id`）抢购 `1,000` 张限量门票。

| 指标 | V1 实测值 | 说明 |
| :--- | :---: | :--- |
| 总请求数（`http_reqs`） | `4,000` | 4,000 个不同用户并发抢 1,000 张票 |
| 吞吐量（RPS） | **`270.60 req/s`** | 相比读接口下降约 67% |
| 平均延迟（avg） | `184.28 ms` | - |
| P50 延迟 | **`165.14 ms`** | - |
| P95 延迟 | **`261.93 ms`** | - |
| P99 延迟 | **`286.99 ms`** | - |
| **最终落单成功（`201 Created`）** | **`1,000`** | V1 为同步落库，201 即最终落单成功 |
| **请求受理成功（`202 Accepted`）** | **`0`** | 预留口径，用于后续 V2 异步削峰对照 |
| 正常售罄拦截（`409 OUT_OF_STOCK`） | **`3,000`** | 业务正常限流/售罄返回，不计系统错误 |
| 非预期系统错误（`5xx`/超时） | **`0`** | 错误率 **`0%`** |

### 3. 压测后数据库一致性核验（`scripts/verify_consistency.py`）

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
  "ok": true,
  "failures": []
}
```

校验结论：零超卖、零少卖、零超限购，严格满足 `total_stock(1000) == available_stock(0) + active_qty(1000)` 与 `active_qty(1000) == sum_booked_qty(1000)`。

## 三、V1 暴露出的真实瓶颈（下阶段优化依据）

1. **读余票全量回源 MySQL**：50 并发读单场次时，每条请求都穿透进 MySQL 做主键关联查询，吞吐卡在 `828.8 req/s`、P95 达 `90.4 ms`，具备极高的缓存加速空间（将在大阶段 3 通过 Redis Cache Aside → 空值/Singleflight/本地热 Key 逐项验证）。
2. **热点单行锁串行排队**：抢票时 50 并发共同争抢同一行 `ticket_session` 的 InnoDB 排他锁，且单个事务内包含 4~5 次数据库往返（查重、查场次、扣库存、占限购、落单提交），导致吞吐降至 `270.6 req/s`、P95 拉升至 `261.9 ms`（将在大阶段 3 通过 Redis Lua 原子预扣 + 异步消息队列削峰优化）。

## 四、一键复现命令

```bash
# 1. 初始化/重置压测场次（记录输出 JSON 中的 session_id）
uv run python scripts/seed_v1_baseline.py --stock 1000 --limit 1

# 2. 启动单进程 V1 服务
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log

# 3. 执行余票读基准与抢票写热点基准（将 <SESSION_ID> 替换为步骤 1 输出值）
k6 run -e BASE_URL=http://127.0.0.1:8000 -e SESSION_ID=<SESSION_ID> -e VUS=50 -e DURATION=20s benchmarks/v1_session_read.js
k6 run -e BASE_URL=http://127.0.0.1:8000 -e SESSION_ID=<SESSION_ID> -e VUS=50 -e ITERATIONS=4000 benchmarks/v1_booking_spike.js

# 4. 校验最终库存与限购守恒
uv run python scripts/verify_consistency.py --session-id <SESSION_ID>
```
