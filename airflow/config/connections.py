"""
Airflow connection configurations for APZU ETL.
These replace the datasource YAML files from the legacy PETL system.
"""

from dataclasses import dataclass
from typing import Optional


@dataclass
class DatabaseConnection:
    """Database connection configuration."""
    conn_id: str
    host: str
    port: int
    database: str
    login: str
    password: str
    conn_type: str = "mysql"
    extra: Optional[dict] = None


UPPER_NENO_OPENMRS = DatabaseConnection(
    conn_id="upper_neno_openmrs",
    host="${UPPER_NENO_OPENMRS_HOST}",
    port=3306,
    database="${UPPER_NENO_OPENMRS_DB}",
    login="${UPPER_NENO_OPENMRS_USER}",
    password="${UPPER_NENO_OPENMRS_PASSWORD}",
    conn_type="mysql",
)

LOWER_NENO_OPENMRS = DatabaseConnection(
    conn_id="lower_neno_openmrs",
    host="${LOWER_NENO_OPENMRS_HOST}",
    port=3306,
    database="${LOWER_NENO_OPENMRS_DB}",
    login="${LOWER_NENO_OPENMRS_USER}",
    password="${LOWER_NENO_OPENMRS_PASSWORD}",
    conn_type="mysql",
)

UPPER_NENO_REPORTING = DatabaseConnection(
    conn_id="upper_neno_reporting",
    host="${UPPER_NENO_REPORTING_HOST}",
    port=3306,
    database="${UPPER_NENO_REPORTING_DB}",
    login="${UPPER_NENO_REPORTING_USER}",
    password="${UPPER_NENO_REPORTING_PASSWORD}",
    conn_type="mysql",
    extra={
        "autoReconnect": "true",
        "sessionVariables": "default_storage_engine=InnoDB",
        "useUnicode": "true",
        "characterEncoding": "UTF-8",
    },
)

LOWER_NENO_REPORTING = DatabaseConnection(
    conn_id="lower_neno_reporting",
    host="${LOWER_NENO_REPORTING_HOST}",
    port=3306,
    database="${LOWER_NENO_REPORTING_DB}",
    login="${LOWER_NENO_REPORTING_USER}",
    password="${LOWER_NENO_REPORTING_PASSWORD}",
    conn_type="mysql",
    extra={
        "autoReconnect": "true",
        "sessionVariables": "default_storage_engine=InnoDB",
        "useUnicode": "true",
        "characterEncoding": "UTF-8",
    },
)

CONSOLIDATED_REPORTING = DatabaseConnection(
    conn_id="consolidated_reporting",
    host="${CONSOLIDATED_REPORTING_HOST}",
    port=1433,
    database="${CONSOLIDATED_REPORTING_DB}",
    login="${CONSOLIDATED_REPORTING_USER}",
    password="${CONSOLIDATED_REPORTING_PASSWORD}",
    conn_type="mssql",
)

KEY_PREFIXES = {
    "upper_neno": 10,
    "lower_neno": 20,
}

ALL_CONNECTIONS = [
    UPPER_NENO_OPENMRS,
    LOWER_NENO_OPENMRS,
    UPPER_NENO_REPORTING,
    LOWER_NENO_REPORTING,
    CONSOLIDATED_REPORTING,
]
