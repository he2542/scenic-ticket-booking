# MySQL 8.4 百万级慢查询调优对照报告（硬证据 1）

> 本报告记录 `booking_order` 表在 **`1万 → 10万 → 100万`** 阶梯数据规模下，优化前（V1 基础单列索引 + `OFFSET` 深分页）与优化后（`0003` 联合/覆盖索引 + 游标分页）的同口径实测对照结果。全部原始 `EXPLAIN` / `EXPLAIN ANALYZE` 与采样 JSON 保存在 `docs/benchmarks/data/mysql_{before,after}_{10k,100k,1m}.json`。

## 一、实验环境与数据分布口径

| 项目 | 配置参数 |
| :--- | :--- |
| 数据库 | MySQL 8.4.0 Community Server（`utf8mb4_0900_ai_ci`，`innodb_buffer_pool_size=256M`，`max_connections=300`） |
| 数据规模与种子 | 确定性伪随机种子 `--seed 42`，阶梯扩容 `10,000 → 100,000 → 1,000,000` 行 |
| 数据分布 | 1 个热门场次占 `40%` 订单（100 万级约 `40.06 万` 行）；1 个高频渠道用户（`user_id=900001`）占 `5%` 订单（100 万级 `49,966` 行，其中 `PAID` `27,433` 行）；4 种状态占比 `PAID 55% / CLOSED_TIMEOUT 25% / CANCELLED 15% / PENDING_PAY 5%` |
| 测速口径 | 单只读一致性快照事务（`START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY`），每条 SQL 预热 `2` 次后实测 `15` 次，取中位数 P50 与最近秩 P95（15 次采样中为第 15 个样本）；深分页定位在高频用户 `PAID` 订单 `80%` 深度（1万→`OFFSET 207`、10万→`OFFSET 2,145`、100万→`OFFSET 21,926`），自动断言 `OFFSET` 与游标纯 SQL（同取 `LIMIT 20`）返回的 `20` 条订单 `id` 完全一致（`offset_cursor_exact_match=true`）；HTTP 接口实现额外使用 `LIMIT 21` 探测 `has_more` |

### 索引变更对照（Alembic `0003_add_order_query_indexes`）

- **优化前（V1 基线）**：仅含 `PRIMARY(id)`、`UK(order_no)`、`UK(request_id)`、`idx_booking_order_user_id(user_id)`、`idx_booking_order_status_expire(status, expire_at)` 及外键单列索引 `session_id`。
- **优化后（新增 2 条精准索引，不主动删除已有显式索引）**：
  1. `idx_booking_order_user_status_id (user_id, status, id)` — 联合索引，同时支撑带状态筛选的游标分页（直达 `20` 行）与 `COUNT(*)` 覆盖索引（零回表）。
  2. `idx_booking_order_session_status_qty (session_id, status, quantity)` — 覆盖索引，支撑场次对账聚合 `GROUP BY status`（零回表并消除 `Using temporary` 临时表）。

---

## 二、1万 → 10万 → 100万 同口径耗时对比（P50 / P95，单位 `ms`）

### 1. 场景一：高频用户按状态深分页（`WHERE user_id = 900001 AND status = 1 ORDER BY id DESC LIMIT 20`）

| 数据规模 | 深度 | 优化前：单列索引 + OFFSET（P50 / P95） | 中间态：仅加联合索引 + 仍用 OFFSET（P50 / P95） | 优化后：联合索引 + 游标分页（P50 / P95） | 优化后较优化前变化（P50 / P95） |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **1 万行** | `OFFSET 207` | `0.98 / 1.49` | `0.87 / 1.28` | **`0.58 / 0.95`** | `-40.6%` / `-35.8%` |
| **10 万行** | `OFFSET 2,145` | `9.31 / 12.04` | `4.34 / 4.63` | **`0.63 / 1.06`** | **`-93.2%` (14.8x)** / **`-91.2%` (11.4x)** |
| **100 万行** | `OFFSET 21,926` | **`91.64 / 104.25`** | `42.80 / 44.96` | **`0.63 / 1.07`** | **`-99.3%` (144.8x)** / **`-99.0%` (97.5x)** |

> **关键发现**：在 100 万行下，**仅加联合索引但保留 `OFFSET 21926`** 只能把 P50 从 `91.64 ms` 降到 `42.80 ms`（因为仍需扫描并丢弃前 `21,926` 条有效记录）；配合**游标分页（`AND id < cursor_id`）**后，在 1 万、10 万、100 万三个实测规模下，纯 SQL（`LIMIT 20`）P50 均维持在 **`0.58 ~ 0.63 ms`**（接口层实现在此基础上使用 `LIMIT 21` 多探测 1 条相邻索引项以精确返回 `has_more`）。

### 2. 场景二：高频用户按状态统计总数 `COUNT(*)`（`WHERE user_id = 900001 AND status = 1`）

| 数据规模 | 匹配行数 | 优化前：单列索引回表过滤（P50 / P95） | 优化后：覆盖索引 `Using index`（P50 / P95） | 性能提升（P50 / P95） |
| :--- | :---: | :---: | :---: | :---: |
| **1 万行** | `284` | `0.79 / 1.17` | **`0.23 / 0.42`** | `3.5x` / `2.8x` |
| **10 万行** | `2,707` | `10.49 / 12.38` | **`0.52 / 0.83`** | `20.2x` / `15.0x` |
| **100 万行** | `27,433` | **`88.84 / 102.25`** | **`3.80 / 4.68`** | **`23.4x` (`-95.7%`)** / **`21.9x` (`-95.4%`)** |

### 3. 场景三：热门场次对账分组聚合（`SELECT status, COUNT(*), SUM(quantity) FROM booking_order WHERE session_id = ? GROUP BY status`）

| 数据规模 | 热门场次行数 | 优化前：外键单列索引回表 + 临时表（P50 / P95） | 优化后：覆盖索引 `Using index` 无临时表（P50 / P95） | 性能提升（P50 / P95） |
| :--- | :---: | :---: | :---: | :---: |
| **1 万行** | `3,987` | `4.63 / 6.11` | **`0.91 / 1.54`** | `5.1x` / `4.0x` |
| **10 万行** | `39,972` | `62.15 / 72.38` | **`8.64 / 10.37`** | `7.2x` / `7.0x` |
| **100 万行** | `400,554` | **`572.18 / 638.98`** | **`69.35 / 71.10`** | **`8.3x` (`-87.9%`)** / **`9.0x` (`-88.9%`)** |

---

## 三、100 万行 `EXPLAIN ANALYZE` 实测执行计划对照

### 1. 深分页 OFFSET（优化前） vs 联合索引 + 游标分页（优化后）

**优化前（`mysql_before_1m.json` — `q1_user_status_offset`）**：
```text
EXPLAIN: type=ref, key=idx_booking_order_user_id, key_len=8, Extra="Using where; Backward index scan"

-> Limit/Offset: 20/21926 row(s)  (cost=11353 rows=20) (actual time=88.5..88.7 rows=20 loops=1)
    -> Filter: (booking_order.`status` = 1)  (cost=11353 rows=50316) (actual time=0.256..88.2 rows=21946 loops=1)
        -> Index lookup on booking_order using idx_booking_order_user_id (user_id=900001) (reverse)
           (cost=11353 rows=100632) (actual time=0.253..86.6 rows=40119 loops=1)
```
> 实际扫描回表 **`40,119`** 行，过滤出 `21,946` 行再丢弃前 `21,926` 行，耗时 `88.7 ms`。

**优化后（`mysql_after_1m.json` — `q2_user_status_cursor`）**：
```text
EXPLAIN: type=range, key=idx_booking_order_user_status_id, key_len=18, Extra="Using index condition; Backward index scan"

-> Limit: 20 row(s)  (cost=2478 rows=20) (actual time=0.196..0.2 rows=20 loops=1)
    -> Index range scan on booking_order using idx_booking_order_user_status_id
       over (user_id = 900001 AND status = 1 AND id < 201471) (reverse),
       with index condition: ((status = 1) and (user_id = 900001) and (id < 201471))
       (cost=2478 rows=5507) (actual time=0.196..0.198 rows=20 loops=1)
```
> 精准定位游标位置反向扫描，实际仅访问 **`20`** 行即停止，执行计划内耗时 **`0.20 ms`**。

### 2. 热门场次对账聚合（优化前 vs 优化后）

**优化前（`mysql_before_1m.json` — `q4_session_reconcile_agg`）**：
```text
EXPLAIN: type=ref, key=session_id, Extra="Using temporary"

-> Table scan on <temporary>  (actual time=624..624 rows=4 loops=1)
    -> Aggregate using temporary table  (actual time=624..624 rows=4 loops=1)
        -> Index lookup on booking_order using session_id (session_id=41)
           (cost=55893 rows=495718) (actual time=0.2..547 rows=400554 loops=1)
```

**优化后（`mysql_after_1m.json` — `q4_session_reconcile_agg`）**：
```text
EXPLAIN: type=ref, key=idx_booking_order_session_status_qty, Extra="Using index"

-> Group aggregate: count(0), sum(booking_order.quantity)  (cost=100474 rows=3) (actual time=3.87..174 rows=4 loops=1)
    -> Covering index lookup on booking_order using idx_booking_order_session_status_qty (session_id=41)
       (cost=50902 rows=495718) (actual time=0.0174..156 rows=400554 loops=1)
```
> 从回表 `400,554` 行 + `Using temporary` 临时表，转变为有序的纯覆盖索引流式分组聚合（`Group aggregate` + `Using index`，0 回表、0 临时表）。

---

## 四、工程权衡与实测边界观察

1. **写入开销权衡（索引并非越多越好，独立 CLI 计时记录）**：
   - 在 100 万行实库上执行 `0003` 在线加这两条索引，独立实测 CLI 总耗时 **`7.25s`**。
   - 对比增量写入 `90,000` 行脚本总耗时（含连接、批量提交与 `ANALYZE TABLE`，来自造数脚本 stdout 独立计时记录）：加索引前为 `3.15s`，加两条联合/覆盖索引后为 `4.00s`（批量写入端到端耗时增加约 **+27%**）。因此本次只建了直接服务核心查询与对账的 2 条索引，未盲目堆砌低频索引。
2. **无 `status` 条件的游标查询（`q5_user_all_cursor`）**：
   - 保留 `idx_booking_order_user_id` 后，无 `status` 条件的热点用户查询在 100 万档 P50 维持在 `0.60 ms`；但在 1万/10万档 MySQL 优化器选择了 `index_merge(idx_booking_order_user_id, PRIMARY) + Using filesort`（P50 `0.70 / 2.43 ms`），在 100 万档对热点用户选择了 `PRIMARY` 反向扫。这是单列索引在隐式主键范围条件下的真实优化器行为；由于不带状态深分页并非核心高并发写瓶颈，暂不额外增加 `(user_id, id)` 显式联合索引以控制写放大。
3. **大表批量删除后的 InnoDB Purge 干扰**：
   - 实验过程中发现（独立实测现象）：从 100 万行直接 `DELETE` 后立刻回测 1 万行数据时，残留的 InnoDB delete-mark 墓碑页会导致 `ANALYZE TABLE` 统计信息失真（估算 `rows=1`，误选 `idx_booking_order_status_expire`）。已在 `scripts/seed_scale_orders.py` 提供显式 `--optimize` 选项（仅限本地专用压测库，并校验本机地址、非生产环境与脚本前缀订单），在清理百万数据后按需执行 `OPTIMIZE TABLE booking_order`，降低残留删除页对低量级复测的干扰。

---

## 五、一键复现命令

> 复现输出默认写入临时目录 `tmp/`，避免覆盖仓库中已留档的 6 份原始基线 JSON。

```bash
# 1. 复现优化前（先确保迁移在 0002 版本）
uv run alembic downgrade 0002_hardening_constraints
uv run python scripts/seed_scale_orders.py --reset --optimize --target-rows 10000 --seed 42
uv run python scripts/bench_mysql_queries.py --stage before-10k --out tmp/mysql_before_10k.json
uv run python scripts/seed_scale_orders.py --target-rows 100000 --seed 42
uv run python scripts/bench_mysql_queries.py --stage before-100k --out tmp/mysql_before_100k.json
uv run python scripts/seed_scale_orders.py --target-rows 1000000 --seed 42
uv run python scripts/bench_mysql_queries.py --stage before-1m --out tmp/mysql_before_1m.json

# 2. 升级 0003 联合/覆盖索引并在同等 100 万数据原位复测
uv run alembic upgrade head
uv run python scripts/bench_mysql_queries.py --stage after-1m --out tmp/mysql_after_1m.json

# 3. 彻底清理并重建复测 1 万与 10 万档（显式 --optimize 回收 100 万行删除墓碑页）
uv run python scripts/seed_scale_orders.py --cleanup --optimize
uv run python scripts/seed_scale_orders.py --target-rows 10000 --seed 42
uv run python scripts/bench_mysql_queries.py --stage after-10k --out tmp/mysql_after_10k.json
uv run python scripts/seed_scale_orders.py --target-rows 100000 --seed 42
uv run python scripts/bench_mysql_queries.py --stage after-100k --out tmp/mysql_after_100k.json
uv run python scripts/seed_scale_orders.py --cleanup --optimize
```
