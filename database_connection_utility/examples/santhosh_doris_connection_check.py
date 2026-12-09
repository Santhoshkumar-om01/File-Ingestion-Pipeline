"""Read-only Doris check using configuration from Airflow."""

import json
import logging
import ssl
from datetime import datetime, timedelta, timezone

from airflow.sdk import Connection, DAG, task


with DAG(
    dag_id="santhosh_doris_connection_check",
    description="Read-only Doris connection test using Airflow configuration",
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
    def check_connection() -> None:
        import pymysql
        from pymysql.constants import CLIENT

        stage = "Airflow connection lookup"
        tls_enabled = True
        db = None
        cursor = None
        failure = None

        class VerifiedConnection(pymysql.connections.Connection):
            def _request_authentication(self):
                nonlocal stage

                if (
                    tls_enabled
                    and not self.server_capabilities & CLIENT.SSL
                ):
                    stage = "server handshake: TLS is not advertised"
                    raise RuntimeError("TLS capability check failed")

                return super()._request_authentication()

        try:
            config = Connection.get("santhosh_common_doris_test")

            stage = "configuration validation"
            extra = json.loads(config.extra or "{}")

            if not isinstance(extra, dict):
                raise ValueError("Connection extras must be an object")

            common = extra.get("common_db", {})

            if not isinstance(common, dict):
                raise ValueError("common_db must be an object")

            tls_enabled = common.get("tls", True)

            if type(tls_enabled) is not bool:
                raise ValueError("tls must be a boolean")

            timeout = common.get("connect_timeout", 10)

            if type(timeout) is not int or not 1 <= timeout <= 300:
                raise ValueError("Invalid connection timeout")

            if not config.host or not config.login:
                raise ValueError("Host and login are required")

            port = config.port if config.port is not None else 9030

            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("Invalid database port")

            stage = "database connection"
            db = VerifiedConnection(
                host=config.host,
                port=port,
                user=config.login,
                password=config.password or "",
                database=config.schema or None,
                connect_timeout=timeout,
                read_timeout=timeout,
                write_timeout=timeout,
                ssl=(
                    ssl.create_default_context()
                    if tls_enabled
                    else None
                ),
                ssl_disabled=not tls_enabled,
                autocommit=False,
                local_infile=False,
            )

            stage = "read-only query"
            cursor = db.cursor()
            cursor.execute("SELECT 1")
            row = cursor.fetchone()

            if row is None or row[0] != 1:
                raise RuntimeError("Unexpected health-check result")

        except Exception as exc:
            error_type = type(exc).__name__
            error_code = None

            if isinstance(exc, pymysql.Error):
                if exc.args and type(exc.args[0]) is int:
                    error_code = exc.args[0]

            failure = (
                f"Doris check failed during {stage}. "
                f"Error type: {error_type}; code: {error_code}. "
                "Sensitive details are suppressed."
            )

        finally:
            for resource in (cursor, db):
                if resource is not None:
                    try:
                        resource.close()
                    except Exception:
                        if failure is None:
                            failure = (
                                "Doris check resource cleanup failed."
                            )

        if failure is not None:
            raise RuntimeError(failure) from None

        logging.getLogger(__name__).info(
            "DORIS_CONNECTION_CHECK: SELECT 1 succeeded; "
            "resources closed; TLS enabled: %s.",
            tls_enabled,
        )

    check_connection()