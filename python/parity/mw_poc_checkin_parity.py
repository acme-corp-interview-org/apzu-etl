"""Row-count and column-level parity verification for mw_poc_checkin."""

from __future__ import annotations

import argparse
import os
import re
import sqlite3
import xml.etree.ElementTree as ET
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from python.transforms.mw_poc_checkin import run_mw_poc_checkin

BUSINESS_COLUMNS = ("patient_id", "visit_date", "location", "creator")
SURROGATE_KEY = "poc_checkin_visit_id"
KTR_PATH = (
    Path(__file__).resolve().parents[2]
    / "jobs"
    / "pentaho"
    / "malawi"
    / "transforms"
    / "import-into-mw-poc-checkin.ktr"
)
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL identifier: {name!r}")
    return name


@dataclass(frozen=True)
class TableSummary:
    row_count: int
    distinct_patients: int
    non_null_counts: dict[str, int]
    min_visit_date: str | None
    max_visit_date: str | None


@dataclass(frozen=True)
class RowDiff:
    row: tuple[Any, ...]
    legacy_count: int
    new_count: int


@dataclass
class ParityResult:
    legacy_table: str
    new_table: str
    legacy_summary: TableSummary
    new_summary: TableSummary
    only_in_legacy: list[RowDiff] = field(default_factory=list)
    only_in_new: list[RowDiff] = field(default_factory=list)
    count_mismatches: list[RowDiff] = field(default_factory=list)

    @property
    def row_count_match(self) -> bool:
        return self.legacy_summary.row_count == self.new_summary.row_count

    @property
    def summary_match(self) -> bool:
        return self.legacy_summary == self.new_summary

    @property
    def passed(self) -> bool:
        return (
            self.summary_match
            and not self.only_in_legacy
            and not self.only_in_new
            and not self.count_mismatches
        )


def _normalize_value(value: Any) -> Any:
    if value is None:
        return None
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _fetch_summary(conn: Any, table: str) -> TableSummary:
    tbl = _validate_identifier(table)
    cursor = conn.cursor()
    try:
        cursor.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT patient_id),
                COUNT(patient_id),
                COUNT(visit_date),
                COUNT(location),
                COUNT(creator),
                MIN(visit_date),
                MAX(visit_date)
            FROM {tbl}
            """
        )
        row = cursor.fetchone()
    finally:
        cursor.close()

    return TableSummary(
        row_count=int(row[0]),
        distinct_patients=int(row[1]),
        non_null_counts={
            "patient_id": int(row[2]),
            "visit_date": int(row[3]),
            "location": int(row[4]),
            "creator": int(row[5]),
        },
        min_visit_date=_normalize_value(row[6]),
        max_visit_date=_normalize_value(row[7]),
    )


def _fetch_multiset(conn: Any, table: str) -> Counter[tuple[Any, ...]]:
    tbl = _validate_identifier(table)
    cols = ", ".join(BUSINESS_COLUMNS)
    cursor = conn.cursor()
    try:
        cursor.execute(f"SELECT {cols}, COUNT(*) FROM {tbl} GROUP BY {cols}")
        counts: Counter[tuple[Any, ...]] = Counter()
        for row in cursor.fetchall():
            key = tuple(_normalize_value(v) for v in row[:-1])
            counts[key] += int(row[-1])
        return counts
    finally:
        cursor.close()


def compare_tables(conn: Any, legacy_table: str, new_table: str) -> ParityResult:
    """Compare legacy and new mw_poc_checkin tables, excluding poc_checkin_visit_id."""
    legacy_summary = _fetch_summary(conn, legacy_table)
    new_summary = _fetch_summary(conn, new_table)
    legacy_rows = _fetch_multiset(conn, legacy_table)
    new_rows = _fetch_multiset(conn, new_table)

    only_in_legacy: list[RowDiff] = []
    only_in_new: list[RowDiff] = []
    count_mismatches: list[RowDiff] = []

    for row in sorted(set(legacy_rows) | set(new_rows), key=lambda r: tuple("" if v is None else str(v) for v in r)):
        lc = legacy_rows.get(row, 0)
        nc = new_rows.get(row, 0)
        if lc > 0 and nc == 0:
            only_in_legacy.append(RowDiff(row=row, legacy_count=lc, new_count=0))
        elif nc > 0 and lc == 0:
            only_in_new.append(RowDiff(row=row, legacy_count=0, new_count=nc))
        elif lc != nc:
            count_mismatches.append(RowDiff(row=row, legacy_count=lc, new_count=nc))

    return ParityResult(
        legacy_table=legacy_table,
        new_table=new_table,
        legacy_summary=legacy_summary,
        new_summary=new_summary,
        only_in_legacy=only_in_legacy,
        only_in_new=only_in_new,
        count_mismatches=count_mismatches,
    )


def format_report(result: ParityResult) -> str:
    status = "PASS" if result.passed else "FAIL"
    lines = [
        f"Parity Check: {status}",
        f"Excluded surrogate key: {SURROGATE_KEY}",
        f"Compared columns: {', '.join(BUSINESS_COLUMNS)}",
        f"Row counts: legacy={result.legacy_summary.row_count}, new={result.new_summary.row_count}",
        f"Distinct patients: legacy={result.legacy_summary.distinct_patients}, new={result.new_summary.distinct_patients}",
        f"Visit date range: legacy=[{result.legacy_summary.min_visit_date}, {result.legacy_summary.max_visit_date}], "
        f"new=[{result.new_summary.min_visit_date}, {result.new_summary.max_visit_date}]",
        f"Non-null counts: legacy={result.legacy_summary.non_null_counts}, new={result.new_summary.non_null_counts}",
        f"Column-level diff: only_in_legacy={len(result.only_in_legacy)}, "
        f"only_in_new={len(result.only_in_new)}, count_mismatches={len(result.count_mismatches)}",
    ]
    for label, diffs in (
        ("Only in legacy", result.only_in_legacy),
        ("Only in new", result.only_in_new),
        ("Duplicate count mismatch", result.count_mismatches),
    ):
        for diff in diffs[:10]:
            lines.append(
                f"  [{label}] {dict(zip(BUSINESS_COLUMNS, diff.row))} "
                f"(legacy={diff.legacy_count}, new={diff.new_count})"
            )
    return "\n".join(lines)


def extract_ktr_select_sql(ktr_path: Path = KTR_PATH) -> str:
    """Read the TableInput SQL directly from import-into-mw-poc-checkin.ktr."""
    root = ET.parse(ktr_path).getroot()
    for step in root.findall(".//step"):
        if step.findtext("type") == "TableInput":
            sql = step.findtext("sql")
            if sql:
                return sql.strip()
    raise RuntimeError(f"No TableInput SQL found in {ktr_path}")


def seed_synthetic_db(conn: sqlite3.Connection) -> None:
    """Create omrs_encounter + legacy/new mw_poc_checkin tables with synthetic rows."""
    conn.executescript(
        """
        CREATE TABLE omrs_encounter (
            encounter_id INT NOT NULL,
            uuid CHAR(38) NOT NULL,
            patient_id INT NOT NULL,
            encounter_type VARCHAR(255) NOT NULL,
            form VARCHAR(255),
            location VARCHAR(255),
            encounter_date DATE,
            encounter_time TIME,
            provider VARCHAR(255),
            provider_role VARCHAR(255),
            visit_id INT,
            age_years_at_encounter INT,
            age_months_at_encounter INT,
            date_created DATE,
            created_by VARCHAR(100)
        );

        CREATE TABLE mw_poc_checkin_legacy (
            poc_checkin_visit_id INTEGER PRIMARY KEY AUTOINCREMENT,
            patient_id INT NOT NULL,
            visit_date DATE DEFAULT NULL,
            location VARCHAR(255) DEFAULT NULL,
            creator VARCHAR(255) DEFAULT NULL
        );

        CREATE TABLE mw_poc_checkin_new (
            poc_checkin_visit_id INTEGER PRIMARY KEY AUTOINCREMENT,
            patient_id INT NOT NULL,
            visit_date DATE DEFAULT NULL,
            location VARCHAR(255) DEFAULT NULL,
            creator VARCHAR(255) DEFAULT NULL
        );
        """
    )

    # Synthetic encounters covering Upper/Lower Neno prefixed patient_ids (10*, 20*),
    # excluded encounter types, NULL columns, empty strings, and duplicate check-ins.
    synthetic_encounters = [
        (10001, "00000000-0000-0000-0000-000000000001", 101001, "Check-in", "Neno District Hospital", "2024-01-15", "clerk_a"),
        (10002, "00000000-0000-0000-0000-000000000002", 101002, "Check-in", "Dambe Health Center", "2024-02-20", "clerk_b"),
        (10003, "00000000-0000-0000-0000-000000000003", 201001, "Check-in", "Lisungwi Community Hospital", "2024-03-05", "clerk_c"),
        # Duplicate business tuple on a distinct encounter_id
        (10004, "00000000-0000-0000-0000-000000000004", 101001, "Check-in", "Neno District Hospital", "2024-01-15", "clerk_a"),
        # NULL values in nullable columns
        (10005, "00000000-0000-0000-0000-000000000005", 201002, "Check-in", None, "2024-04-01", None),
        (10006, "00000000-0000-0000-0000-000000000006", 201003, "Check-in", "Zalewa Health Center", None, ""),
        # Non-matching encounter types (must be excluded)
        (10007, "00000000-0000-0000-0000-000000000007", 101001, "ART_FOLLOWUP", "Neno District Hospital", "2024-01-15", "clinician_a"),
        (10008, "00000000-0000-0000-0000-000000000008", 201001, "NCD_INITIAL", "Lisungwi Community Hospital", "2024-03-05", "clinician_b"),
        (10009, "00000000-0000-0000-0000-000000000009", 101003, "Check-out", "Neno District Hospital", "2024-05-10", "clerk_a"),
    ]
    conn.executemany(
        """
        INSERT INTO omrs_encounter (
            encounter_id, uuid, patient_id, encounter_type,
            location, encounter_date, created_by
        ) VALUES (?, ?, ?, ?, ?, ?, ?)
        """,
        synthetic_encounters,
    )
    conn.commit()


def run_synthetic_parity() -> ParityResult:
    """Run legacy .ktr SQL vs Python SQL conversion on synthetic data and compare."""
    conn = sqlite3.connect(":memory:")
    try:
        seed_synthetic_db(conn)

        # Simulate legacy Pentaho TableInput -> TableOutput using the exact SQL from the .ktr,
        # inserting with an offset surrogate ID to verify poc_checkin_visit_id is ignored.
        ktr_sql = extract_ktr_select_sql()
        legacy_rows = conn.execute(ktr_sql).fetchall()
        conn.executemany(
            """
            INSERT INTO mw_poc_checkin_legacy (
                poc_checkin_visit_id, patient_id, visit_date, location, creator
            ) VALUES (?, ?, ?, ?, ?)
            """,
            [(5000 + idx, *row) for idx, row in enumerate(reversed(legacy_rows))],
        )
        conn.commit()

        # Run new Python SQL conversion into mw_poc_checkin_new
        run_mw_poc_checkin(conn, target_table="mw_poc_checkin_new", truncate=True)

        return compare_tables(conn, "mw_poc_checkin_legacy", "mw_poc_checkin_new")
    finally:
        conn.close()


def _connect_from_args(args: argparse.Namespace) -> Any:
    if args.sqlite:
        return sqlite3.connect(args.sqlite)
    try:
        import pymysql
    except ImportError as exc:
        raise SystemExit(
            "pymysql is required for MySQL connections or pass --synthetic / --sqlite <path>."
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
        description="Verify row-count and column-level parity for mw_poc_checkin."
    )
    parser.add_argument(
        "--synthetic",
        action="store_true",
        help="Run end-to-end synthetic parity check against the .ktr SQL in SQLite.",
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
    parser.add_argument("--legacy-table", default="mw_poc_checkin_legacy")
    parser.add_argument("--new-table", default="mw_poc_checkin_new")
    args = parser.parse_args(argv)

    if args.synthetic:
        result = run_synthetic_parity()
    else:
        conn = _connect_from_args(args)
        try:
            result = compare_tables(conn, args.legacy_table, args.new_table)
        finally:
            conn.close()

    print(format_report(result))
    return 0 if result.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
