from enum import IntEnum


class OrderStatus(IntEnum):
    PENDING_PAY = 0
    PAID = 1
    CLOSED_TIMEOUT = 2
    CANCELLED = 3


def order_status_name(code: int) -> str:
    return OrderStatus(code).name


def parse_order_status(name: str) -> OrderStatus:
    try:
        return OrderStatus[name]
    except KeyError as exc:
        raise ValueError("订单状态无效") from exc
