"""采集 MySQL 订单查询的执行计划、分页一致性和耗时。"""

import argparse
import json
import math
import statistics
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from scripts.seed_scale_orders import HOT_USER_ID, SPOT_CODE, connect, find_spot, session_ids

DETAIL = (
    "SELECT id, order_no, request_id, user_id, spot_id, session_id, quantity, amount_cents, "
    "status, expire_at, paid_at, closed_at, created_at FROM booking_order WHERE user_id = %s"
)
PAID = DETAIL + " AND status = 1"
COUNT = "SELECT COUNT(*) FROM booking_order WHERE user_id = %s"
FIELDS = ("table", "type", "possible_keys", "key", "key_len", "rows", "filtered", "Extra")


def anchor(cur, condition):
    cur.execute(COUNT + condition, (HOT_USER_ID,))
    count = cur.fetchone()[0]
    offset = max(0, int(count * 0.8) - 20)
    if not offset:
        # 首页没有前驱，用大于所有有符号 BIGINT 的值作为上界。
        return count, offset, 1 << 63
    cur.execute(
        "SELECT id FROM booking_order WHERE user_id = %s"
        + condition
        + " ORDER BY id DESC LIMIT 1 OFFSET %s",
        (HOT_USER_ID, offset - 1),
    )
    return count, offset, cur.fetchone()[0]


def measure(cur, sql, params, args):
    cur.execute("EXPLAIN " + sql, params)
    columns = [col[0] for col in cur.description]
    plan = []
    for row in cur.fetchall():
        fields = dict(zip(columns, row, strict=True))
        plan.append({key: fields.get(key) for key in FIELDS})
    cur.execute("EXPLAIN ANALYZE " + sql, params)
    analyze = "\n".join(row[0] for row in cur.fetchall())
    samples = []
    for i in range(args.warmup + args.runs):
        start = time.perf_counter()
        cur.execute(sql, params)
        rows = cur.fetchall()
        elapsed = (time.perf_counter() - start) * 1000
        if i >= args.warmup:
            samples.append(elapsed)
    return {
        "sql": sql,
        "params": params,
        "explain": plan,
        "explain_analyze": analyze,
        "rows_returned": len(rows),
        "p50_ms": statistics.median(samples),
        "p95_ms": sorted(samples)[math.ceil(0.95 * args.runs) - 1],
        "avg_ms": statistics.fmean(samples),
        "min_ms": min(samples),
        "max_ms": max(samples),
    }, rows


def benchmark(cur, args):
    spot = find_spot(cur, args.spot_code)
    if spot is None:
        raise ValueError("未找到压测景区，请先运行造数脚本")
    hot = session_ids(cur, spot)[0]
    cur.execute("SELECT COUNT(*) FROM booking_order WHERE spot_id = %s", (spot,))
    total = cur.fetchone()[0]
    # 用户接口跨景区查询，锚点也必须按相同范围定位。
    paid_count, offset, cursor_id = anchor(cur, " AND status = 1")
    all_count, all_offset, all_cursor_id = anchor(cur, "")
    cursor_page = " AND id < %s ORDER BY id DESC LIMIT 20"
    queries = {
        "q1_user_status_offset": (
            PAID + " ORDER BY id DESC LIMIT 20 OFFSET %s",
            (HOT_USER_ID, offset),
        ),
        "q2_user_status_cursor": (PAID + cursor_page, (HOT_USER_ID, cursor_id)),
        "q3_user_status_count": (COUNT + " AND status = 1", (HOT_USER_ID,)),
        "q4_session_reconcile_agg": (
            "SELECT status, COUNT(*), SUM(quantity) FROM booking_order "
            "WHERE session_id = %s GROUP BY status",
            (hot,),
        ),
        "q5_user_all_cursor": (DETAIL + cursor_page, (HOT_USER_ID, all_cursor_id)),
    }
    results = {}
    for name, (sql, params) in queries.items():
        result, rows = measure(cur, sql, params, args)
        if sql.startswith(DETAIL):
            result["ids"] = [row[0] for row in rows]
        results[name] = result
    first = results["q1_user_status_offset"]["ids"]
    second = results["q2_user_status_cursor"]["ids"]
    return {
        "stage": args.stage,
        "runs": args.runs,
        "warmup": args.warmup,
        "spot_code": args.spot_code,
        "spot_id": spot,
        "hot_session_id": hot,
        "hot_user_id": HOT_USER_ID,
        "total_scale_orders": total,
        "hot_user_paid_count": paid_count,
        "hot_user_all_count": all_count,
        "deep_offset": offset,
        "cursor_id": cursor_id,
        "all_offset": all_offset,
        "all_cursor_id": all_cursor_id,
        "offset_cursor_exact_match": len(first) == 20 and first == second,
        "queries": results,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--spot-code", default=SPOT_CODE)
    parser.add_argument("--runs", type=int, default=15)
    parser.add_argument("--warmup", type=int, default=2)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.runs < 1 or args.warmup < 0:
        parser.error("测速次数必须为正，预热次数不能为负")
    with connect() as db, db.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        report = benchmark(cur, args)
    output = json.dumps(report, ensure_ascii=False, indent=2, default=str)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(output + "\n", encoding="utf-8")
    print(output)
    if not report["offset_cursor_exact_match"]:
        raise SystemExit("OFFSET 与游标分页结果不一致")


if __name__ == "__main__":
    main()
