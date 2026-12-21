"""Python runner for the SQL conversion of import-into-mw-poc-checkin.ktr."""

from __future__ import annotations

import argparse
import os
import re
import sqlite3
from pathlib import Path
from typing import Any

SQL_FILE = Path(__file__).resolve().parent.parent / "sql" / "mw_poc_checkin.sql"
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


def load_transform_sql(target_table: str = "mw_poc_checkin") -> str:
    """Load mw_poc_checkin.sql and target the specified table name."""
    target = _validate_identifier(target_table)
    sql = SQL_FILE.read_text(encoding="utf-8")
    if target != "mw_poc_checkin":
        sql = sql.replace("INSERT INTO mw_poc_checkin", f"INSERT INTO {target}", 1)
    return sql


def _is_sqlite(conn: Any) -> bool:
    return isinstance(conn, sqlite3.Connection)


def run_mw_poc_checkin(
    conn: Any,
    target_table: str = "mw_poc_checkin",
    truncate: bool = True,
) -> int:
    """Execute the mw_poc_checkin SQL transform and return inserted row count."""
    target = _validate_identifier(target_table)
    sql = load_transform_sql(target)

    cursor = conn.cursor()
    try:
        if truncate:
            if _is_sqlite(conn):
                cursor.execute(f"DELETE FROM {target}")
            else:
                cursor.execute(f"TRUNCATE TABLE {target}")
        cursor.execute(sql)
        rowcount = cursor.rowcount
        conn.commit()
        return rowcount
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def _connect_from_args(args: argparse.Namespace) -> Any:
    if args.sqlite:
        return sqlite3.connect(args.sqlite)
    try:
        import pymysql
    except ImportError as exc:
        raise SystemExit(
            "pymysql is required for MySQL connections (install with `pip install pymysql`) "
            "or pass --sqlite <path>."
        ) from exc
    return pymysql.connect(
        host=args.mysql_host,
        port=args.mysql_port,
        database=args.mysql_db,
        user=args.mysql_user,
        password=args.mysql_password,
        charset="utf8mb4",
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the mw_poc_checkin SQL transform from Python."
    )
    parser.add_argument("--sqlite", help="Path to SQLite database file.")
    parser.add_argument(
        "--mysql-host", default=os.environ.get("WAREHOUSE_DB_HOST", "localhost")
    )
    parser.add_argument(
        "--mysql-port", type=int, default=int(os.environ.get("WAREHOUSE_DB_PORT", "3306"))
    )
    parser.add_argument("--mysql-db", default=os.environ.get("WAREHOUSE_DB_NAME", ""))
    parser.add_argument("--mysql-user", default=os.environ.get("WAREHOUSE_DB_USER", ""))
    parser.add_argument(
        "--mysql-password", default=os.environ.get("WAREHOUSE_DB_PASSWORD", "")
    )
    parser.add_argument("--target-table", default="mw_poc_checkin")
    parser.add_argument(
        "--no-truncate",
        action="store_true",
        help="Append rows without clearing target_table first.",
    )
    args = parser.parse_args(argv)

    conn = _connect_from_args(args)
    try:
        inserted = run_mw_poc_checkin(
            conn, target_table=args.target_table, truncate=not args.no_truncate
        )
        print(f"Loaded {inserted} rows into {args.target_table}")
        return 0
    finally:
        conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
