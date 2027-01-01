"""测试 MySQL 助手：只操作 apitest_* 数据库与用户指定的表。"""
import re

import pymysql

_IDENT = re.compile(r"^[A-Za-z0-9_]+$")


def _ident(name: str) -> str:
    if not _IDENT.match(name):
        raise ValueError(f"非法标识符: {name!r}")
    return f"`{name}`"


class DB:
    def __init__(self, settings):
        self.settings = settings
        self.conn = pymysql.connect(
            host=settings.mysql_host,
            port=settings.mysql_port,
            user=settings.mysql_user,
            password=settings.mysql_password,
            charset="utf8mb4",
            autocommit=True,
            connect_timeout=8,
        )

    def close(self):
        try:
            self.conn.close()
        except Exception:
            pass

    def query(self, sql, params=None):
        with self.conn.cursor(pymysql.cursors.DictCursor) as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())

    def scalar(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            return row[0] if row else None

    def execute(self, sql, params=None):
        with self.conn.cursor() as cur:
            cur.execute(sql, params)
            return cur.rowcount

    def db_exists(self, name: str) -> bool:
        _ident(name)
        return bool(self.scalar("SELECT COUNT(*) FROM information_schema.SCHEMATA WHERE SCHEMA_NAME=%s", (name,)))

    def create_db(self, name: str):
        _ident(name)
        self.execute(f"CREATE DATABASE IF NOT EXISTS {_ident(name)} CHARACTER SET utf8mb4")

    def drop_db(self, name: str):
        _ident(name)
        self.execute(f"DROP DATABASE IF EXISTS {_ident(name)}")

    def create_table(self, db: str, table: str, columns_ddl: str):
        self.execute(f"CREATE TABLE {_ident(db)}.{_ident(table)} ({columns_ddl}) ENGINE=InnoDB")

    def insert_rows(self, db: str, table: str, rows, columns=None):
        if not rows:
            return
        if columns:
            cols = ", ".join(_ident(c) for c in columns)
            ph = ", ".join(["%s"] * len(columns))
            sql = f"INSERT INTO {_ident(db)}.{_ident(table)} ({cols}) VALUES ({ph})"
        else:
            ph = ", ".join(["%s"] * len(rows[0]))
            sql = f"INSERT INTO {_ident(db)}.{_ident(table)} VALUES ({ph})"
        with self.conn.cursor() as cur:
            cur.executemany(sql, rows)

    def insert(self, db: str, table: str, row: dict):
        cols = ", ".join(_ident(k) for k in row.keys())
        ph = ", ".join(["%s"] * len(row))
        sql = f"INSERT INTO {_ident(db)}.{_ident(table)} ({cols}) VALUES ({ph})"
        self.execute(sql, tuple(row.values()))

    def update(self, db: str, table: str, values: dict, where: str, params=()):
        sets = ", ".join(f"{_ident(k)}=%s" for k in values)
        sql = f"UPDATE {_ident(db)}.{_ident(table)} SET {sets} WHERE {where}"
        self.execute(sql, tuple(values.values()) + tuple(params))

    def delete(self, db: str, table: str, where: str, params=()):
        self.execute(f"DELETE FROM {_ident(db)}.{_ident(table)} WHERE {where}", params)

    def rows(self, db: str, table: str, order_by: str = "id"):
        order = ", ".join(_ident(c.strip()) for c in order_by.split(","))
        return self.query(f"SELECT * FROM {_ident(db)}.{_ident(table)} ORDER BY {order}")

    def count(self, db: str, table: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) FROM {_ident(db)}.{_ident(table)}") or 0)

    def table_exists(self, db: str, table: str) -> bool:
        return bool(
            self.scalar(
                "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s",
                (db, table),
            )
        )
