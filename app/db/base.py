from sqlalchemy import DateTime
from sqlalchemy.dialects import mysql
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    pass


DATETIME_MS = DateTime().with_variant(mysql.DATETIME(fsp=3), "mysql")
