from enum import IntEnum


class OrderStatus(IntEnum):
    PENDING_PAY = 0
    PAID = 1
    CLOSED_TIMEOUT = 2
    CANCELLED = 3


def order_status_name(code: int) -> str:
    return OrderStatus(code).name
