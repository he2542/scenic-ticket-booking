# Redis 7.4 余票缓存渐进治理对照报告（硬证据 2 - 缓存部分）

> 本报告记录 `GET /api/v2/sessions/{session_id}` 严格按“发现问题 → 逐项叠加治理 → 同口径实测对照”的 4 步演进过程：**V1 直查 MySQL → Cache Aside → 空值缓存（防穿透）→ Singleflight（防击穿）→ 本地短 TTL 热 Key 缓存**。

## 一、实验环境与口径

| 项目 | 配置参数 |
| :--- | :--- |
| 应用进程 | Python 3.12.14 + FastAPI + `uvicorn`（单 worker，`--no-access-log`） |
| 数据库与缓存 | MySQL 8.4.0（`127.0.0.1:3307`，`DB_POOL_SIZE=20`）+ Redis 7.4.11（`127.0.0.1:6379`，`maxmemory 256mb`，`BlockingConnectionPool max_connections=100`） |
| 缓存参数 | Redis TTL `60s` + 随机抖动 `0~10s`（防雪崩）；空值缓存 TTL `15s`；本地热 Key TTL `1.0s` / LRU 上限 `256` |
| 压测客户端 | `scripts/bench_cache_evolution.py`（穿透/击穿精确回源计数）+ `k6 v2.4.0`（`50 VUs × 15s` 吞吐与延迟） |

---

## 二、逐项问题复现与治理对照

### 1. 缓存穿透对照（200 次查询不存在场次，全部返回 `404 SESSION_NOT_FOUND`）

| 策略模式 | 总请求数 | 空值缓存命中（`null_hits`） | 回源 MySQL（`db_fetches`） | 缓存命中率 |
| :--- | :---: | :---: | :---: | :---: |
| **`cache_aside`**（基础缓存，不缓存空值） | `200` | `0` | **`200`**（100% 穿透） | `0.0%` |
| **`null_cache`**（增加 15s 空值哨兵 `"__NULL__"`） | `200` | **`199`** | **`1`**（仅首次回源） | **`99.5%`** |

### 2. 缓存击穿对照（热 Key 失效瞬间，50 并发同时未命中查询同一场次）

| 策略模式 | 并发请求数 | 回源 MySQL（`db_fetches`） | 进程内合并请求（`singleflight_coalesced`） | 现象结论 |
| :--- | :---: | :---: | :---: | :--- |
| **`null_cache`**（无并发合并） | `50` | **`50`**（全量惊群击穿 DB） | `0` | 50 个并发协程同时打向 MySQL |
| **`singleflight`**（按 `session_id` 复用 `asyncio.Future`） | `50` | **`1`** | **`49`** | 仅放行 1 个协程回源并回填，其余 49 个共享结果 |

> **自然压测补充佐证**：在下方 `k6` 50 VUs 冷启动压测 `cache_aside` 时（未人为加同步栅栏），仍自然观测到 **`db_fetches = 45`** 的冷击穿惊群，进一步印证 Singleflight 的必要性。

### 3. 热点高并发读吞吐与延迟对照（`k6`，`50 VUs × 15s`，错误率均为 `0%`）

| 演进层级 | 总请求数 | 吞吐量 (RPS) | P50 延迟 | P95 延迟 | P99 延迟 | 缓存命中率与回源明细 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| **V1 直查 MySQL 8.4**（`/api/v1/sessions/{id}`） | `11,909` | `792.29 req/s` | `59.32 ms` | `102.44 ms` | `109.64 ms` | 无缓存（100% 回源 MySQL） |
| **V2 Redis Cache Aside**（`/api/v2/sessions/{id}`） | `40,750` | **`2,715.16 req/s`（3.4x）** | **`16.01 ms`** | **`29.13 ms`** | **`58.36 ms`** | `99.89%`（`redis_hits=40,705`, `db_fetches=45`） |
| **V2 本地热 Key（1s TTL）+ Redis**（`/api/v2/sessions/{id}`） | `88,080` | **`5,869.74 req/s`（7.4x）** | **`8.26 ms`** | **`10.00 ms`** | **`13.01 ms`** | `100.0%`（`local_hits=87,428`, `redis_hits=652`, `db_fetches=0`；本次紧随前序预热，冷启动首刷为 1 次） |

---

## 三、压测中发现并修复的真实工程问题

- **高并发 Redis 连接池突发报错**：在 200 并发穿透脚本压测中，普通 `ConnectionPool(max_connections=100)` 直接抛出 `redis.exceptions.MaxConnectionsError: Too many connections`。已将 [app/db/redis.py](../../app/db/redis.py) 升级为 `BlockingConnectionPool(max_connections=100, timeout=5)`，在保护 Redis 连接上限的同时平滑排队，消除瞬时尖峰报错。
- **一致性权衡说明**：本地热 Key 缓存设定 `1.0s` 极短 TTL，专为高并发余票展示页设计（允许至多 1 秒的展示弱一致）；真实扣减库存的下单链路在 3.2 中统一走 Redis Lua 原子脚本强一致裁决，绝不依赖本地缓存余票决定是否超卖。

## 四、一键复现命令

```bash
# 1. 穿透与击穿精确对照（MySQL 8.4 + Redis 7.4）
uv run python scripts/bench_cache_evolution.py

# 2. 热点读三档 k6 对照（依次切换 PATH_PREFIX 与 SESSION_CACHE_MODE）
uv run python scripts/seed_v1_baseline.py --stock 1000 --limit 1
# 启动 uvicorn 后分别执行：
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v1 -e SESSION_ID=<ID> -e VUS=50 -e DURATION=15s benchmarks/v1_session_read.js
k6 run -e BASE_URL=http://127.0.0.1:8000 -e PATH_PREFIX=/api/v2 -e SESSION_ID=<ID> -e VUS=50 -e DURATION=15s benchmarks/v1_session_read.js
```
