"""
Data quality checks plugin for APZU ETL Airflow DAGs.

This module provides data quality validation functionality for the ETL pipeline,
ensuring data integrity and consistency across the warehouse tables.

Features:
- Row count validation
- Null value checks
- Referential integrity checks
- Data freshness validation
- Custom SQL-based checks
"""

import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Callable

from airflow.providers.common.sql.hooks.sql import DbApiHook


logger = logging.getLogger(__name__)


@dataclass
class DataQualityCheck:
    """Represents a data quality check."""
    name: str
    description: str
    sql: str
    expected_result: Any
    comparison: str = "equals"  # equals, greater_than, less_than, not_null
    severity: str = "warning"  # warning, error, critical
    
    def evaluate(self, actual_result: Any) -> bool:
        """Evaluate the check result."""
        if self.comparison == "equals":
            return actual_result == self.expected_result
        elif self.comparison == "greater_than":
            return actual_result > self.expected_result
        elif self.comparison == "less_than":
            return actual_result < self.expected_result
        elif self.comparison == "not_null":
            return actual_result is not None
        elif self.comparison == "is_zero":
            return actual_result == 0
        else:
            raise ValueError(f"Unknown comparison: {self.comparison}")


class DataQualityValidator:
    """Validates data quality for APZU ETL tables."""
    
    def __init__(self, conn_id: str):
        self.conn_id = conn_id
        self.checks: List[DataQualityCheck] = []
        self.results: List[Dict[str, Any]] = []
    
    def add_check(self, check: DataQualityCheck) -> None:
        """Add a data quality check."""
        self.checks.append(check)
    
    def add_row_count_check(
        self,
        table_name: str,
        min_rows: int = 0,
        severity: str = "warning",
    ) -> None:
        """Add a row count check for a table."""
        self.add_check(DataQualityCheck(
            name=f"row_count_{table_name}",
            description=f"Check that {table_name} has at least {min_rows} rows",
            sql=f"SELECT COUNT(*) FROM {table_name}",
            expected_result=min_rows,
            comparison="greater_than",
            severity=severity,
        ))
    
    def add_null_check(
        self,
        table_name: str,
        column_name: str,
        severity: str = "warning",
    ) -> None:
        """Add a null value check for a column."""
        self.add_check(DataQualityCheck(
            name=f"null_check_{table_name}_{column_name}",
            description=f"Check that {table_name}.{column_name} has no null values",
            sql=f"SELECT COUNT(*) FROM {table_name} WHERE {column_name} IS NULL",
            expected_result=0,
            comparison="is_zero",
            severity=severity,
        ))
    
    def add_unique_check(
        self,
        table_name: str,
        column_name: str,
        severity: str = "error",
    ) -> None:
        """Add a uniqueness check for a column."""
        self.add_check(DataQualityCheck(
            name=f"unique_check_{table_name}_{column_name}",
            description=f"Check that {table_name}.{column_name} has unique values",
            sql=f"""
                SELECT COUNT(*) FROM (
                    SELECT {column_name}, COUNT(*) as cnt 
                    FROM {table_name} 
                    GROUP BY {column_name} 
                    HAVING cnt > 1
                ) duplicates
            """,
            expected_result=0,
            comparison="is_zero",
            severity=severity,
        ))
    
    def add_referential_integrity_check(
        self,
        source_table: str,
        source_column: str,
        target_table: str,
        target_column: str,
        severity: str = "error",
    ) -> None:
        """Add a referential integrity check."""
        self.add_check(DataQualityCheck(
            name=f"fk_check_{source_table}_{source_column}",
            description=f"Check FK integrity: {source_table}.{source_column} -> {target_table}.{target_column}",
            sql=f"""
                SELECT COUNT(*) FROM {source_table} s
                LEFT JOIN {target_table} t ON s.{source_column} = t.{target_column}
                WHERE s.{source_column} IS NOT NULL AND t.{target_column} IS NULL
            """,
            expected_result=0,
            comparison="is_zero",
            severity=severity,
        ))
    
    def add_freshness_check(
        self,
        table_name: str,
        date_column: str,
        max_age_hours: int = 24,
        severity: str = "warning",
    ) -> None:
        """Add a data freshness check."""
        self.add_check(DataQualityCheck(
            name=f"freshness_check_{table_name}",
            description=f"Check that {table_name} has data from last {max_age_hours} hours",
            sql=f"""
                SELECT COUNT(*) FROM {table_name} 
                WHERE {date_column} >= DATE_SUB(NOW(), INTERVAL {max_age_hours} HOUR)
            """,
            expected_result=0,
            comparison="greater_than",
            severity=severity,
        ))
    
    def run_checks(self) -> List[Dict[str, Any]]:
        """Run all data quality checks."""
        from airflow.hooks.base import BaseHook
        
        hook = BaseHook.get_hook(self.conn_id)
        self.results = []
        
        for check in self.checks:
            result = {
                "name": check.name,
                "description": check.description,
                "severity": check.severity,
                "status": "unknown",
                "actual_result": None,
                "expected_result": check.expected_result,
                "error": None,
                "timestamp": datetime.now().isoformat(),
            }
            
            try:
                records = hook.get_records(check.sql)
                actual_result = records[0][0] if records else None
                result["actual_result"] = actual_result
                
                if check.evaluate(actual_result):
                    result["status"] = "passed"
                    logger.info(f"Check passed: {check.name}")
                else:
                    result["status"] = "failed"
                    logger.warning(f"Check failed: {check.name} (expected: {check.expected_result}, actual: {actual_result})")
                    
            except Exception as e:
                result["status"] = "error"
                result["error"] = str(e)
                logger.error(f"Check error: {check.name} - {e}")
            
            self.results.append(result)
        
        return self.results
    
    def get_summary(self) -> Dict[str, Any]:
        """Get a summary of check results."""
        passed = sum(1 for r in self.results if r["status"] == "passed")
        failed = sum(1 for r in self.results if r["status"] == "failed")
        errors = sum(1 for r in self.results if r["status"] == "error")
        
        critical_failures = [
            r for r in self.results 
            if r["status"] == "failed" and r["severity"] == "critical"
        ]
        
        return {
            "total_checks": len(self.results),
            "passed": passed,
            "failed": failed,
            "errors": errors,
            "critical_failures": len(critical_failures),
            "success_rate": passed / len(self.results) * 100 if self.results else 0,
            "timestamp": datetime.now().isoformat(),
        }
    
    def should_fail_pipeline(self) -> bool:
        """Determine if the pipeline should fail based on check results."""
        for result in self.results:
            if result["status"] == "failed" and result["severity"] in ["error", "critical"]:
                return True
        return False


def create_standard_checks(conn_id: str) -> DataQualityValidator:
    """Create standard data quality checks for APZU ETL."""
    validator = DataQualityValidator(conn_id)
    
    validator.add_row_count_check("mw_patient", min_rows=1, severity="error")
    validator.add_null_check("mw_patient", "patient_id", severity="error")
    validator.add_unique_check("mw_patient", "patient_id", severity="error")
    
    validator.add_row_count_check("mw_art_register", min_rows=0, severity="warning")
    validator.add_referential_integrity_check(
        "mw_art_register", "patient_id",
        "mw_patient", "patient_id",
        severity="error"
    )
    
    validator.add_row_count_check("mw_art_followup", min_rows=0, severity="warning")
    validator.add_referential_integrity_check(
        "mw_art_followup", "patient_id",
        "mw_patient", "patient_id",
        severity="error"
    )
    
    validator.add_row_count_check("mw_eid_register", min_rows=0, severity="warning")
    validator.add_referential_integrity_check(
        "mw_eid_register", "patient_id",
        "mw_patient", "patient_id",
        severity="error"
    )
    
    validator.add_row_count_check("mw_ncd_register", min_rows=0, severity="warning")
    validator.add_referential_integrity_check(
        "mw_ncd_register", "patient_id",
        "mw_patient", "patient_id",
        severity="error"
    )
    
    return validator


def run_data_quality_checks(conn_id: str, **context) -> Dict[str, Any]:
    """Airflow task callable to run data quality checks."""
    validator = create_standard_checks(conn_id)
    results = validator.run_checks()
    summary = validator.get_summary()
    
    logger.info(f"Data quality check summary: {summary}")
    
    if validator.should_fail_pipeline():
        raise ValueError(f"Data quality checks failed: {summary['failed']} failures, {summary['critical_failures']} critical")
    
    return summary
