# 数据一致性、双端超时回补与故障注入对账报告（硬证据 4）

> 本报告记录高并发票务系统在 **支付超时自动关单、异常断连漏回补、预扣未入队与消费者进程崩溃** 四类真实异常场景下的双端一致性保障机制、对账补偿方案及 MySQL 8.4 + Redis 7.4 实库验收结果。

---

## 一、最终一致性等式与架构边界

本系统以 **MySQL 8.4 为最终真相源（Source of Truth）**，Redis 7.4 承担前置原子库存预扣与读缓存，双端严格遵守库存守恒等式：

- **进行中（含待支付订单）**：
  - `MySQL`: `total_stock == available_stock + pending_qty + paid_qty`
  - `MySQL`: 每个用户 `active_qty(PENDING_PAY + PAID) == user_session_quota.booked_qty <= per_user_limit`
  - `Redis`（队列排空后）: `redis.available_stock == mysql.available_stock` 且非零用户配额与 MySQL 逐用户一致
- **全部订单进入终态（`expect_no_pending=True`，即无待支付订单）**：
  - **MySQL 与 Redis 双端同时满足**：`total_stock == available_stock + paid_qty`（零超卖、零少卖）

---

## 二、双端回补与对账补偿实现

1. **取消订单与超时关单双端幂等回补**（[app/services/booking_service.py](../../app/services/booking_service.py)、[app/repositories/booking_repo.py](../../app/repositories/booking_repo.py)）
   - MySQL 通过状态机 CAS（`WHERE status = PENDING_PAY`）完成关单并同事务回补 `ticket_session.available_stock` 与 `user_session_quota.booked_qty`；
   - MySQL 事务提交后，通过 `StockLuaRepository.release_atomic` 在 Redis 侧执行幂等回补（由 `ticket:booking:released:{order_no}` 的 `SET NX EX` 保护，且受 `total_stock` 上界与 `booked >= qty` 约束，重复回补零副作用），随后按去重后的 `session_id` 失效读缓存；
   - Redis 回补异常逐笔捕获记录日志，不阻断 MySQL 已提交状态，也不中断其余订单关单，由对账补偿任务兜底修复。
2. **对账与故障补偿服务**（[app/services/reconciliation_service.py](../../app/services/reconciliation_service.py)、[scripts/reconcile_stock.py](../../scripts/reconcile_stock.py)）
   - 支持按场次执行四步闭环：**① 排空 Stream 积压与跨 Worker `XAUTOCLAIM` 接管滞留 PEL → ② 关闭当前场次超时订单 → ③ 校验 MySQL 内部守恒与逐用户配额 → ④ 对比并修复 Redis 库存、用户配额与孤立幂等键（`cleanup_orphan_idems`），最后回读双端复验**。
   - **安全门槛**：MySQL 自身校验不通过时禁止自动覆盖 Redis；修复前应暂停目标场次写入并先排空消息流，避免将在途预扣误判为孤立单。

---

## 三、真实故障注入实库验收结果（MySQL 8.4.0 + Redis 7.4.11）

集成测试位置：[tests/integration/test_consistency_reconciliation_db.py](../../tests/integration/test_consistency_reconciliation_db.py)（随全量套件 `RUN_DB_TESTS=1 uv run pytest -v` 88 项全通过）：

| 验收场景 | 注入的真实故障 / 条件 | 对账与补偿实测结果 | 最终守恒核验 |
| :--- | :--- | :--- | :--- |
| **1. 短窗口超时自动关单、双端回补与二次售卖** | 5 张票、超时窗口 `2s`；5 人通过 V2 抢光落库，仅 2 人支付，等待 `2.2s` 后触发关单 | 精准关闭 `3` 笔超时单（`CLOSED_TIMEOUT=3`），MySQL 与 Redis 余票同步回补至 `3`；新 3 名用户通过 V2 立即抢购并支付成功 | 双端 `total(5) == avail(0) + paid(5)`，`quota_mismatch=0` |
| **2. Redis 预扣成功但未入队（少卖故障）** | 正常成交 1 张后，跳过入队直接 `reserve_atomic(..., stream_key=None)` 制造 2 笔孤立预扣（Redis 扣库存、占限购、留 `idem_key`，Stream/MySQL 无记录） | 诊断模式精准报出 `redis_stock_diff_before=-2`、`redis_quota_mismatch_before=2`；修复模式重建 Redis 库存/配额并清理 `orphan_idems_cleaned=2`；原 2 个 `request_id` 重试 V2 下单全部成功并支付 | 双端 `total(3) == avail(0) + paid(3)`，零少卖、零幽灵幂等键 |
| **3. Consumer 写库中断（PEL 滞留）+ 取消订单时 Redis 断连漏回补** | 2 笔 V2 订单被 `worker-dead` 拉取后崩溃未 ACK（`pending_count=2`）；同时 1 笔已落库订单取消时注入 Redis `ConnectionError`（仅 MySQL 回补，Redis 少回补 1 张） | 执行 `reconcile_session(drain_first=True, repair=True)`：`XAUTOCLAIM` 跨 Worker 补单落库 `drained_orders=2`，识别并修复 Redis 差值 `-1` 与配额漂移 `1`；后续重复调用 `cancel_order` 不会多放一张票 | `pending_count=0`，`dlq_len=0`，双端 `total(3) == avail(1) + paid(2)` |

### 现场 CLI 对账实测输出（1,000 笔压测超时订单一键关单与双端校准）

```bash
# 1. 对场次 14 执行按场次超时关单 + Redis 双端校准 + 终态守恒核验
uv run python scripts/reconcile_stock.py --session-id 14 --close-expired --repair --expect-no-pending
# 输出：
# {"session_id": 14, "drained_orders": 0, "expired_closed": 1000, "mysql_total_stock": 1000,
#  "mysql_available_stock": 1000, "mysql_pending_qty": 0, "mysql_paid_qty": 0, "mysql_ok": true,
#  "redis_present_before": false, "redis_stock_diff_before": null, "redis_quota_mismatch_before": 0,
#  "repaired": true, "orphan_idems_cleaned": 0, "redis_available_stock_after": 1000, "ok": true, "failures": []}

# 2. 使用双端核验脚本交叉验证 MySQL 与 Redis 快照
uv run python scripts/verify_consistency.py --session-id 14 --check-redis --expect-no-pending
# 输出：
# {"session_id": 14, "total_stock": 1000, "available_stock": 1000, "per_user_limit": 1,
#  "orders": {"CLOSED_TIMEOUT": {"count": 1000, "qty": 1000}}, "pending_qty": 0, "paid_qty": 0,
#  "active_qty": 0, "sum_booked_qty": 0, "max_booked_qty": 0, "user_quota_mismatch_count": 0,
#  "user_over_limit_count": 0, "failures": [], "redis_available_stock": 1000,
#  "redis_quota_mismatch_count": 0, "ok": true}
```

---

## 四、一键复现命令

```bash
# 运行全部 3 项真实故障注入集成测试与 10 项对账单元测试
RUN_DB_TESTS=1 uv run pytest tests/unit/test_reconciliation.py tests/integration/test_consistency_reconciliation_db.py -v

# 对指定场次执行完整对账与补偿
uv run python scripts/reconcile_stock.py --session-id <SESSION_ID> --drain-stream --close-expired --repair --expect-no-pending
uv run python scripts/verify_consistency.py --session-id <SESSION_ID> --check-redis --expect-no-pending
```
