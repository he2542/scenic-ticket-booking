# 同环境 V1 vs V2 全链路并发压测对比报告（硬证据 5）

> 本报告在**完全相同的机器、进程配置、数据规模与负载参数**下，对最终定版代码执行 V1（同步直连 MySQL 8.4）与 V2（Redis 7.4 渐进缓存 + 原子 Lua 预扣入队 + Redis Streams 异步削峰 + 双端超时回补）同进程对照压测，并如实记录吞吐量、分位延迟、错误率、业务口径（严格区分 `201 Created` 与 `202 Accepted`）、资源占用及双端终态一致性。

---

## 一、同口径压测环境与参数

| 项目 | 配置 |
| :--- | :--- |
| **应用进程** | 单 worker `uvicorn app.main:app --host 127.0.0.1 --port 8000 --no-access-log`，同进程暴露 `/api/v1/*` 与 `/api/v2/*` |
| **数据库与连接池** | MySQL `8.4.0`（InnoDB Buffer Pool `256M`，`DB_POOL_SIZE=20`，`DB_MAX_OVERFLOW=20`） |
| **缓存与消息队列** | Redis `7.4.11`（`256M / allkeys-lru`，`BlockingConnectionPool max_connections=100`，Streams 消费组 + DLQ） |
| **业务超时窗口** | `ORDER_EXPIRE_SECONDS=5`（便于压测落库后直接验证短窗口超时双端回补） |
| **压测工具** | `k6 v2.4.0`（脚本：[v1_session_read.js](../../benchmarks/v1_session_read.js)、[v1_booking_spike.js](../../benchmarks/v1_booking_spike.js)） |

---

## 二、核心对照结果

### 1. 场景 A：余票高频热点读（`50 VUs × 15s`）

| 指标 | **V1 直查 MySQL** (`GET /api/v1/sessions/{id}`) | **V2 本地热 Key + Redis + Singleflight** (`GET /api/v2/sessions/{id}`) | 对比变化 |
| :--- | :---: | :---: | :---: |
| 总请求数（`http_reqs`） | `13,411` | **`93,338`** | **`6.96x`** |
| **吞吐量 (RPS)** | `892.25 req/s` | **`6,219.68 req/s`** | **`6.97x`** |
| 平均延迟（avg） | `55.77 ms` | **`7.98 ms`** | `-85.7%` |
| **P50 延迟** | `51.97 ms` | **`7.80 ms`** | **`-85.0%`** |
| **P95 延迟** | `87.94 ms` | **`9.36 ms`** | **`-89.4%`** |
| **P99 延迟** | `100.39 ms` | **`10.57 ms`** | **`-89.5%`** |
| 系统错误率（`error_rate`） | `0%` | `0%` | 零错误 |
| 回源次数与缓存命中率 | 每次请求均直查 MySQL | **`db_fetches=1`**，`local_hits=92,728`，`redis_hits=587`，`singleflight_coalesced=22`（总命中率 **`99.98%`**） | 读回源近乎归零 |

> 缓存 4 档逐项演进对照（`cache_aside` → `null_cache` → `singleflight` → `local_hot`）详见 [redis-cache-evolution.md](./redis-cache-evolution.md)。

---

### 2. 场景 B：限量门票并发抢占（`50 VUs × 4,000` 独立用户抢 `1,000` 张票，`per_user_limit=1`）

| 指标 | **V1 同步 MySQL 行锁事务** (`POST /api/v1/bookings`) | **V2 原子 Lua（预扣+XADD）异步削峰** (`POST /api/v2/bookings`) | 对比变化 |
| :--- | :---: | :---: | :---: |
| 总请求数（`http_reqs`） | `4,000` | `4,000` | 同负载 |
| **接口吞吐量 (RPS)** | `277.11 req/s` | **`2,205.03 req/s`** | **`7.96x`** |
| 平均延迟（avg） | `179.98 ms` | **`22.51 ms`** | `-87.5%` |
| **P50 延迟** | `167.09 ms` | **`19.51 ms`** | **`-88.3%`** |
| **P95 延迟** | `246.03 ms` | **`57.74 ms`** | **`-76.5%`** |
| **P99 延迟** | `270.45 ms` | **`64.06 ms`** | **`-76.3%`** |
| **最终落单成功（`201 Created`）** | **`1,000`** | `0`（由异步 Worker 落库） | **严格区分口径** |
| **请求受理成功（`202 Accepted`）** | `0` | **`1,000`** | **严格区分口径** |
| 正常售罄拦截（`409 OUT_OF_STOCK`） | `3,000` | `3,000` | 完全一致 |
| 限购拦截 / 幂等重放 / 系统错误 | `0 / 0 / 0` | `0 / 0 / 0` | **`0%` 错误率** |
| V1 落库后一致性核验 | `available_stock=0, pending_qty=1000, user_quota_mismatch=0, ok=true` | 见下方异步排空与双端核验 | 双端零超卖 |

---

### 3. 场景 C：5 秒短窗口超时批量关单与双端回补（未启用 `--repair`）

在 V2 抢票结束后（未提前启动 Consumer，形成真实积压 `stream_len=1000, pending_count=0, dlq_len=0`）：

1. **异步消费排空（单进程 `run_booking_consumer.py --batch-size 100 --drain`）**
   - 耗时：**`6,562 ms`（6.56 秒，约 `152 单/秒`）**
   - 消费统计：`processed=1000`, `created=1000`, `deduplicated=0`, `retried=0`, `dlq=0`
   - 落库后双端核验（`verify_consistency.py --check-redis`）：`available_stock=0`, `redis_available_stock=0`, `pending_qty=1000`, `user_quota_mismatch_count=0`, `redis_quota_mismatch_count=0`, **`ok=true`**
2. **批量关单与双端回补**
   - 订单超时窗口为 5 秒。落库核验后等待 `6s`，待 1,000 笔订单全部到期，再执行 `reconcile_stock.py --session-id <V2_SESSION_ID> --close-expired --expect-no-pending` 触发批量关单。后台常驻定时任务未参与本次关单。
   - 命令执行耗时 **`4,442 ms`（4.44 秒，约 `225 单/秒`）**，包含批量关单、MySQL 与 Redis 回补及终态核验，不含到期前的等待时间。
   - 结果：`expired_closed=1000`, `mysql_available_stock=1000`, `redis_available_stock_after=1000`, `redis_stock_diff_before=0`, `redis_quota_mismatch_before=0`, **`repaired=false`**（关单路径自身完成双端精准回补，无需对账修补）, **`ok=true`**。

---

## 三、常驻进程内存占用（WorkingSet RSS）

| 进程 | 压测前 / V1 读后 | V2 读后 | V1 抢票后 | V2 抢票后 | 终态 |
| :--- | :---: | :---: | :---: | :---: | :---: |
| `uvicorn`（单 worker Python） | `92.4 MB` | `96.9 MB` | `101.8 MB` | `103.0 MB` | `103.0 MB` |
| `mysqld`（MySQL 8.4.0） | `534.7 MB` | `534.7 MB` | `537.5 MB` | `537.9 MB` | `538.5 MB` |
| `redis-server`（Redis 7.4.11） | `18.1 MB` | `18.1 MB` | `18.1 MB` | `18.1 MB` | `18.1 MB` |

压测全程内存占用稳定，无连接池泄漏或缓存膨胀。

---

## 四、设计边界与客观结论

- **读写收益来源清晰**：读路径 `6.97x` 吞吐提升来自 `1s` 本地热 Key + Redis 二级缓存 + Singleflight，代价是展示层最多 `1s` 的弱一致窗口；写路径 `7.96x` 接口受理吞吐提升来自 Redis 单条 Lua 原子预扣+入队，把 MySQL 行锁竞争转移到异步消费端以 `~152 单/秒` 平滑写库。
- **口径诚实**：V2 接口返回的 `202 Accepted` 代表“预扣与入队成功”，不等同于 V1 的 `201 Created`（已落盘 MySQL）；客户端需通过 `GET /api/v1/orders/{order_no}` 查询最终落库状态，后端通过数据库唯一索引幂等落库、`XAUTOCLAIM` 跨 Worker 接管、双端超时回补与对账补偿保障最终满足 `total_stock == available_stock + paid_qty`。
