"""按目标总量增量生成 MySQL 压测订单。"""

import argparse
import json
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path

import pymysql
from sqlalchemy.engine.url import make_url

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.core.config import get_settings

SPOT_CODE = "SPOT_SCALE_BENCH"
SPOT_NAME = "MySQL 阶梯压测专用景区"
HOT_USER_ID = 900001
SLOTS = tuple(f"slot-{i}" for i in range(5))
PRICE = 8800
INSERT = """
INSERT INTO booking_order
    (order_no, request_id, user_id, spot_id, session_id, quantity, amount_cents,
     status, expire_at, paid_at, closed_at, created_at, updated_at)
VALUES """


ALLOWED_HOSTS = {"127.0.0.1", "localhost", "::1"}
ALLOWED_ENVS = {"dev", "test", "bench"}


def connect(allow_non_local: bool = False):
    settings = get_settings()
    raw = settings.database_url
    if not raw:
        raise ValueError("请配置 DATABASE_URL")
    url = make_url(raw)
    if url.get_backend_name() != "mysql" or not url.database:
        raise ValueError("DATABASE_URL 需指定 MySQL 数据库")
    if not allow_non_local:
        if (url.host or "").lower() not in ALLOWED_HOSTS:
            raise ValueError("仅允许连接本机测试数据库，如需放开请显式传入 --allow-non-local")
        if settings.app_env.lower() not in ALLOWED_ENVS:
            raise ValueError("仅允许在 dev/test/bench 环境运行造数脚本")
    return pymysql.connect(**url.translate_connect_args(username="user"), charset="utf8mb4")


def find_spot(cur, code):
    cur.execute("SELECT id, name FROM scenic_spot WHERE code = %s", (code,))
    row = cur.fetchone()
    if row and row[1] != SPOT_NAME:
        raise ValueError("该景区编码已被其他景区使用，请检查 --spot-code")
    return row[0] if row else None


def session_ids(cur, spot_id):
    cur.execute(
        "SELECT time_slot, id FROM ticket_session "
        "WHERE spot_id = %s AND session_date = '2099-02-01'",
        (spot_id,),
    )
    slots = dict(cur.fetchall())
    if not slots.keys() >= set(SLOTS):
        raise ValueError("压测场次不完整，请先运行造数脚本")
    return [slots[name] for name in SLOTS]


def ensure_sessions(cur, spot_id):
    cur.executemany(
        """INSERT INTO ticket_session
           (spot_id, session_date, time_slot, ticket_name, price_cents, total_stock,
            available_stock, per_user_limit, sale_start_at, sale_end_at)
           VALUES (%s, '2099-02-01', %s, '成人票', %s, 2000000, 2000000, 2000000,
                   '2099-01-01', '2099-02-01 23:59:59')
           ON DUPLICATE KEY UPDATE total_stock = 2000000, available_stock = 2000000,
                                   per_user_limit = 2000000""",
        [(spot_id, slot, PRICE) for slot in SLOTS],
    )
    return session_ids(cur, spot_id)


def order_values(seq, draw, spot_id, sessions):
    # 每条订单固定抽取五次，增量扩容时可精确跳过已有序号。
    slot = draw()
    session_id = sessions[0 if slot < 0.40 else 1 + int((slot - 0.40) / 0.15)]
    regular_user = 1000001 + int(draw() * 20000)
    user_id = HOT_USER_ID if draw() < 0.05 else regular_user
    p = draw()
    status = 1 if p < 0.55 else 2 if p < 0.80 else 3 if p < 0.95 else 0
    quantity = 1 + int(draw() * 4)
    created = datetime(2099, 1, 1) + timedelta(milliseconds=seq)
    updated = created + timedelta(seconds=300 if status == 2 else 60) if status else created
    return (
        f"SC{seq:012d}",
        f"scale-req-{seq:012d}",
        user_id,
        spot_id,
        session_id,
        quantity,
        PRICE * quantity,
        status,
        "2099-02-01 23:59:59",
        updated if status == 1 else None,
        updated if status in (2, 3) else None,
        created,
        updated,
    )


def seed(db, cur, args):
    spot_id = find_spot(cur, args.spot_code)
    if spot_id is not None and (args.reset or args.cleanup):
        cur.execute(
            "SELECT COUNT(*) FROM booking_order WHERE spot_id = %s "
            "AND (order_no NOT LIKE 'SC%%' OR request_id NOT LIKE 'scale-req-%%')",
            (spot_id,),
        )
        if cur.fetchone()[0] > 0:
            raise ValueError("目标压测景区混有非造数脚本生成的订单，已中止删除")
        deleted = cur.execute("DELETE FROM booking_order WHERE spot_id = %s", (spot_id,))
        cur.execute(
            "DELETE q FROM user_session_quota q JOIN ticket_session s ON s.id = q.session_id "
            "WHERE s.spot_id = %s",
            (spot_id,),
        )
        if args.cleanup:
            cur.execute("DELETE FROM ticket_session WHERE spot_id = %s", (spot_id,))
            cur.execute("DELETE FROM scenic_spot WHERE id = %s", (spot_id,))
        db.commit()
        # 仅在显式指定 --optimize 时重建物理页，避免无意触发整表维护开销。
        if args.optimize and deleted > 0:
            cur.execute("OPTIMIZE TABLE booking_order")
            cur.fetchall()
    if args.cleanup:
        db.commit()
        return None, None, 0, 0
    if spot_id is None:
        cur.execute(
            "INSERT INTO scenic_spot (code, name) VALUES (%s, %s)", (args.spot_code, SPOT_NAME)
        )
        spot_id = cur.lastrowid
    sessions = ensure_sessions(cur, spot_id)
    cur.execute("SELECT COUNT(*), MAX(order_no) FROM booking_order WHERE spot_id = %s", (spot_id,))
    count, last = cur.fetchone()
    seq = int(last[2:]) if last else 0
    draw = random.Random(args.seed).random
    for _ in range(seq * 5):
        draw()
    inserted = 0
    while count < args.target_rows:
        size = min(args.batch_size, args.target_rows - count)
        values = [order_values(i, draw, spot_id, sessions) for i in range(seq + 1, seq + size + 1)]
        # 显式构造多值占位符，避免 executemany 按语句长度拆批。
        row = "(" + ",".join(["%s"] * 13) + ")"
        cur.execute(INSERT + ",".join([row] * size), [v for record in values for v in record])
        db.commit()
        seq += size
        count += size
        inserted += size
        print(f"{count}/{args.target_rows}", file=sys.stderr)
    db.commit()
    cur.execute("ANALYZE TABLE booking_order")
    for _, _, level, message in cur.fetchall():
        if level == "error":
            raise RuntimeError(message)
    return spot_id, sessions[0], count, inserted


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-rows", type=int, default=10000)
    parser.add_argument("--batch-size", type=int, default=5000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--spot-code", default=SPOT_CODE)
    parser.add_argument(
        "--optimize", action="store_true", help="清理后执行 OPTIMIZE TABLE 回收删除页"
    )
    parser.add_argument("--allow-non-local", action="store_true", help="允许连接非本机测试库")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--reset", action="store_true")
    mode.add_argument("--cleanup", action="store_true")
    args = parser.parse_args()
    if args.target_rows < 0 or args.batch_size < 1:
        parser.error("目标行数不能为负，批大小必须为正")
    start = time.perf_counter()
    with connect(allow_non_local=args.allow_non_local) as db, db.cursor() as cur:
        spot, hot, total, inserted = seed(db, cur, args)
    print(
        json.dumps(
            {
                "spot_id": spot,
                "hot_session_id": hot,
                "hot_user_id": HOT_USER_ID,
                "total_scale_orders": total,
                "inserted_rows": inserted,
                "elapsed_seconds": round(time.perf_counter() - start, 3),
            }
        )
    )


if __name__ == "__main__":
    main()
