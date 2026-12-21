"""Synthetic unit tests for mw_poc_checkin conversion and parity verification."""

from __future__ import annotations

import sqlite3
import unittest

from python.parity.mw_poc_checkin_parity import (
    compare_tables,
    run_synthetic_parity,
    seed_synthetic_db,
)
from python.transforms.mw_poc_checkin import run_mw_poc_checkin


class TestMwPocCheckin(unittest.TestCase):
    def test_synthetic_end_to_end_parity_passes(self) -> None:
        result = run_synthetic_parity()
        self.assertTrue(result.passed)
        self.assertEqual(result.legacy_summary.row_count, 6)
        self.assertEqual(result.new_summary.row_count, 6)
        self.assertEqual(result.legacy_summary.distinct_patients, 5)
        self.assertEqual(result.only_in_legacy, [])
        self.assertEqual(result.only_in_new, [])
        self.assertEqual(result.count_mismatches, [])

    def test_truncate_makes_rerun_idempotent(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            seed_synthetic_db(conn)
            first = run_mw_poc_checkin(conn, target_table="mw_poc_checkin_new", truncate=True)
            second = run_mw_poc_checkin(conn, target_table="mw_poc_checkin_new", truncate=True)
            self.assertEqual(first, 6)
            self.assertEqual(second, 6)
            count = conn.execute("SELECT COUNT(*) FROM mw_poc_checkin_new").fetchone()[0]
            self.assertEqual(count, 6)
        finally:
            conn.close()

    def test_parity_detects_value_and_null_vs_empty_mismatch(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            seed_synthetic_db(conn)
            run_mw_poc_checkin(conn, target_table="mw_poc_checkin_legacy", truncate=True)
            run_mw_poc_checkin(conn, target_table="mw_poc_checkin_new", truncate=True)

            # Mutate one row's creator from NULL to empty string
            conn.execute(
                "UPDATE mw_poc_checkin_new SET creator = '' WHERE patient_id = 201002"
            )
            conn.commit()

            result = compare_tables(conn, "mw_poc_checkin_legacy", "mw_poc_checkin_new")
            self.assertFalse(result.passed)
            self.assertTrue(result.row_count_match)
            self.assertEqual(len(result.only_in_legacy), 1)
            self.assertEqual(len(result.only_in_new), 1)
        finally:
            conn.close()

    def test_parity_detects_duplicate_count_mismatch(self) -> None:
        conn = sqlite3.connect(":memory:")
        try:
            seed_synthetic_db(conn)
            run_mw_poc_checkin(conn, target_table="mw_poc_checkin_legacy", truncate=True)
            run_mw_poc_checkin(conn, target_table="mw_poc_checkin_new", truncate=True)

            # Delete one copy of the duplicated (101001, 2024-01-15, ...) row
            conn.execute(
                """
                DELETE FROM mw_poc_checkin_new
                WHERE poc_checkin_visit_id = (
                    SELECT MIN(poc_checkin_visit_id)
                    FROM mw_poc_checkin_new
                    WHERE patient_id = 101001
                )
                """
            )
            conn.commit()

            result = compare_tables(conn, "mw_poc_checkin_legacy", "mw_poc_checkin_new")
            self.assertFalse(result.passed)
            self.assertFalse(result.row_count_match)
            self.assertEqual(len(result.count_mismatches), 1)
            self.assertEqual(result.count_mismatches[0].legacy_count, 2)
            self.assertEqual(result.count_mismatches[0].new_count, 1)
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
