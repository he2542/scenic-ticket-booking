"""为订单分页和场次票数统计增加索引。"""

import sqlalchemy as sa

from alembic import op

revision = "0003_add_order_query_indexes"
down_revision = "0002_hardening_constraints"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index(
        "idx_booking_order_user_status_id", "booking_order", ["user_id", "status", "id"]
    )
    op.create_index(
        "idx_booking_order_session_status_qty",
        "booking_order",
        ["session_id", "status", "quantity"],
    )


def downgrade() -> None:
    # InnoDB 可能在创建覆盖索引时移除原隐式外键索引，回滚前按需恢复。
    bind = op.get_bind()
    if bind.dialect.name == "mysql":
        indexes = sa.inspect(bind).get_indexes("booking_order")
        if not any(
            index["name"] != "idx_booking_order_session_status_qty"
            and index["column_names"][:1] == ["session_id"]
            for index in indexes
        ):
            op.create_index("session_id", "booking_order", ["session_id"])
    op.drop_index("idx_booking_order_session_status_qty", table_name="booking_order")
    op.drop_index("idx_booking_order_user_status_id", table_name="booking_order")
