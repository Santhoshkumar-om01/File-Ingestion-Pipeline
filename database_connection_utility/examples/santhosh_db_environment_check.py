"""Check database drivers available on the Airflow worker."""

import importlib
import json
import logging
from datetime import datetime, timedelta, timezone
from importlib.metadata import PackageNotFoundError, version
from platform import python_version

from airflow.sdk import DAG, task


with DAG(
    dag_id="santhosh_db_environment_check",
    description="Check database drivers without accessing credentials",
    schedule=None,
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["santhosh", "database", "diagnostics"],
) as dag:

    @task(
        retries=0,
        execution_timeout=timedelta(minutes=2),
        do_xcom_push=False,
    )
    def check_environment() -> None:
        report = {
            "python_version": python_version(),
            "drivers": {},
        }

        packages = (
            ("postgres_psycopg3", "psycopg", "psycopg"),
            ("postgres_psycopg2", "psycopg2", "psycopg2"),
            ("mysql_doris_starrocks", "pymysql", "PyMySQL"),
            ("sql_server", "pyodbc", "pyodbc"),
            ("oracle", "oracledb", "oracledb"),
            ("ssh", "paramiko", "paramiko"),
        )

        for label, module_name, distribution in packages:
            try:
                importlib.import_module(module_name)
            except Exception:
                report["drivers"][label] = {
                    "status": "unavailable_or_import_failed"
                }
                continue

            try:
                installed_version = version(distribution)
            except PackageNotFoundError:
                installed_version = "unknown"

            report["drivers"][label] = {
                "status": "import_ok",
                "version": installed_version,
            }

        try:
            import pyodbc

            report["microsoft_odbc_driver_18_available"] = (
                "ODBC Driver 18 for SQL Server" in pyodbc.drivers()
            )
        except Exception:
            report["microsoft_odbc_driver_18_available"] = (
                "unable_to_check"
            )

        logging.getLogger(__name__).info(
            "DB_ENVIRONMENT_REPORT %s",
            json.dumps(report, sort_keys=True),
        )

    check_environment()