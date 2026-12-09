"""
### Module: cdc_operations.py
**Project:** MS SQL Server to Apache Doris CDC Pipeline  
**Author:** Santhosh Kumar  

---

#### Description
Core operational module containing execution logic for:
1. Pipeline state evaluation and Airflow branching (`check_pipeline_state`).
2. Baseline snapshot migration (`execute_full_sync`).
3. Log-based CDC extraction, transformation, and upsert (`execute_incremental_cdc`).
4. Source vs. target record parity validation (`reconcile_and_validate`).
5. Safe checkpoint advancement (`advance_checkpoint`).
"""

from datetime import datetime
import logging
from typing import Any, Dict, List, Optional
import pymssql
import pymysql
import pymysql.cursors

# 1. First Attempt (Airflow Root Context):
try:
    from dags.santhoshkumar.cdc_pipeline.src.config import (
        CDC_CAPTURE_INSTANCE,
        DORIS_CONFIG,
        MSSQL_CONFIG,
        PIPELINE_NAME,
        SOURCE_TABLE_NAME,
        SOURCE_TABLE_SCHEMA,
        STATE_TABLE,
        SYNC_COLUMNS,
        TARGET_TABLE,
    )
# 2. Second Attempt (Airflow DAGs Folder Context):
except ImportError:
    try:
        from santhoshkumar.cdc_pipeline.src.config import (
            CDC_CAPTURE_INSTANCE,
            DORIS_CONFIG,
            MSSQL_CONFIG,
            PIPELINE_NAME,
            SOURCE_TABLE_NAME,
            SOURCE_TABLE_SCHEMA,
            STATE_TABLE,
            SYNC_COLUMNS,
            TARGET_TABLE,
        )
# 3. Third Attempt (Local / Sub-folder Context):
    except ImportError:
        from src.config import (
            CDC_CAPTURE_INSTANCE,
            DORIS_CONFIG,
            MSSQL_CONFIG,
            PIPELINE_NAME,
            SOURCE_TABLE_NAME,
            SOURCE_TABLE_SCHEMA,
            STATE_TABLE,
            SYNC_COLUMNS,
            TARGET_TABLE,
        )

logger = logging.getLogger("airflow.task")


# -------------------------------------------------------------------------
# Connection Helpers
# -------------------------------------------------------------------------
def get_mssql_connection() -> pymssql.Connection:
    """Instantiates and returns a connection to Microsoft SQL Server."""
    return pymssql.connect(**MSSQL_CONFIG)


def get_doris_connection() -> pymysql.Connection:
    """Instantiates and returns a connection to Apache Doris using MySQL protocol."""
    doris_params = dict(DORIS_CONFIG)
    doris_params["cursorclass"] = pymysql.cursors.DictCursor
    return pymysql.connect(**doris_params)


# -------------------------------------------------------------------------
# Stage 1: Pipeline State Check & Airflow Branching
# -------------------------------------------------------------------------
def check_pipeline_state(**context: Any) -> str:
    """
    Inspects the state checkpoint table in Apache Doris.
    Returns:
        - 'full_sync_task' if no valid checkpoint exists (cold start).
        - 'incremental_cdc_task' if an existing checkpoint is present.
    """
    logger.info("Evaluating state checkpoint table: %s", STATE_TABLE)
    conn = get_doris_connection()
    try:
        with conn.cursor() as cursor:
            query = f"""
                SELECT sync_mode, last_processed_lsn, last_run_status
                FROM {STATE_TABLE}
                WHERE pipeline_name = %s
                ORDER BY updated_at DESC
                LIMIT 1
            """
            cursor.execute(query, (PIPELINE_NAME,))
            state = cursor.fetchone()

            if not state or state.get("last_processed_lsn") is None:
                logger.info("No prior LSN checkpoint detected. Routing to 'full_sync_task'.")
                return "full_sync_task"

            logger.info(
                "Existing checkpoint detected (LSN: %s, Mode: %s). Routing to 'incremental_cdc_task'.",
                state.get("last_processed_lsn"),
                state.get("sync_mode"),
            )
            return "incremental_cdc_task"
    finally:
        conn.close()


# -------------------------------------------------------------------------
# Stage 2: Initial / Baseline Full Synchronization
# -------------------------------------------------------------------------
def execute_full_sync(**context: Any) -> Dict[str, Any]:
    """
    Performs snapshot baseline ingestion from MS SQL source into Apache Doris.
    Captures the current max LSN to establish the baseline checkpoint.
    """
    logger.info("Executing snapshot synchronization from source table.")
    mssql_conn = get_mssql_connection()
    doris_conn = get_doris_connection()

    try:
        # Step 1: Capture current MS SQL Max LSN
        with mssql_conn.cursor(as_dict=True) as mssql_cursor:
            mssql_cursor.execute("SET NOCOUNT ON; SELECT sys.fn_cdc_get_max_lsn() AS max_lsn;")
            row = mssql_cursor.fetchone()
            raw_lsn = row["max_lsn"] if row else None
            max_lsn_hex = "0x" + raw_lsn.hex() if raw_lsn else None

            # Step 2: Extract all current source records
            cols_str = ", ".join(SYNC_COLUMNS)
            select_sql = f"SELECT {cols_str} FROM {SOURCE_TABLE_SCHEMA}.{SOURCE_TABLE_NAME};"
            mssql_cursor.execute(select_sql)
            records = mssql_cursor.fetchall()

        logger.info("Extracted %d records for initial snapshot baseline.", len(records))

        # Step 3: Upsert into Apache Doris
        if records:
            with doris_conn.cursor() as doris_cursor:
                cols_target = ", ".join(SYNC_COLUMNS + ["is_deleted", "target_synced_at"])
                placeholders = ", ".join(["%s"] * (len(SYNC_COLUMNS) + 2))
                insert_sql = f"""
                    INSERT INTO {TARGET_TABLE} ({cols_target})
                    VALUES ({placeholders});
                """
                payload = [
                    [rec.get(col) for col in SYNC_COLUMNS] + [0, datetime.now()]
                    for rec in records
                ]
                doris_cursor.executemany(insert_sql, payload)

        # Step 4: Stash metrics in XCom for the checkpoint task
        ti = context.get("task_instance")
        if ti:
            ti.xcom_push(key="new_lsn", value=max_lsn_hex)
            ti.xcom_push(key="records_processed", value=len(records))
            ti.xcom_push(key="sync_mode", value="FULL")

        return {"status": "SUCCESS", "records_processed": len(records), "max_lsn": max_lsn_hex}
    finally:
        mssql_conn.close()
        doris_conn.close()


# -------------------------------------------------------------------------
# Stage 3: Incremental CDC Synchronization
# -------------------------------------------------------------------------
def execute_incremental_cdc(**context: Any) -> Dict[str, Any]:
    """
    Extracts transactional log changes between last processed LSN and max LSN
    using SQL Server CDC functions, and applies upserts/deletions to Apache Doris.
    """
    logger.info("Executing incremental CDC change delta extraction.")
    mssql_conn = get_mssql_connection()
    doris_conn = get_doris_connection()

    try:
        # Step 1: Read previous LSN from Doris state
        with doris_conn.cursor() as doris_cursor:
            doris_cursor.execute(
                f"""
                SELECT last_processed_lsn 
                FROM {STATE_TABLE} 
                WHERE pipeline_name = %s 
                ORDER BY updated_at DESC 
                LIMIT 1;
                """,
                (PIPELINE_NAME,),
            )
            state_row = doris_cursor.fetchone()
            last_lsn = state_row.get("last_processed_lsn") if state_row else None

        if not last_lsn:
            raise ValueError("No baseline LSN found for incremental sync. Full sync required.")

        with mssql_conn.cursor(as_dict=True) as mssql_cursor:
            # Step 2: Get current max LSN
            mssql_cursor.execute("SET NOCOUNT ON; SELECT sys.fn_cdc_get_max_lsn() AS max_lsn;")
            max_lsn_row = mssql_cursor.fetchone()
            raw_max_lsn = max_lsn_row["max_lsn"] if max_lsn_row else None
            max_lsn_hex = "0x" + raw_max_lsn.hex() if raw_max_lsn else None

            # Step 3: Query SQL Server CDC table-valued net changes function
            # SET NOCOUNT ON prevents pymssql 'no resultset' error when 0 rows are returned
            cdc_query = f"""
                SET NOCOUNT ON;
                DECLARE @from_lsn binary(10) = sys.fn_cdc_increment_lsn(CONVERT(binary(10), %s, 1));
                DECLARE @to_lsn binary(10) = CONVERT(binary(10), %s, 1);

                IF @from_lsn IS NOT NULL AND @to_lsn IS NOT NULL AND @from_lsn <= @to_lsn
                BEGIN
                    SELECT __$operation, {', '.join(SYNC_COLUMNS)}
                    FROM cdc.fn_cdc_get_net_changes_{CDC_CAPTURE_INSTANCE}(@from_lsn, @to_lsn, 'all with mask');
                END
                ELSE
                BEGIN
                    -- Return an empty result set with matching schema if no new transactions exist
                    SELECT CAST(NULL AS int) AS __$operation, {', '.join([f'CAST(NULL AS VARCHAR(255)) AS {col}' for col in SYNC_COLUMNS])}
                    WHERE 1 = 0;
                END
            """
            mssql_cursor.execute(cdc_query, (last_lsn, max_lsn_hex))
            delta_records = mssql_cursor.fetchall() or []

        logger.info("Identified %d delta mutations to synchronize.", len(delta_records))

        # Step 4: Apply deltas to Apache Doris
        if delta_records:
            with doris_conn.cursor() as doris_cursor:
                cols_target = ", ".join(SYNC_COLUMNS + ["is_deleted", "target_synced_at"])
                placeholders = ", ".join(["%s"] * (len(SYNC_COLUMNS) + 2))
                upsert_sql = f"""
                    INSERT INTO {TARGET_TABLE} ({cols_target})
                    VALUES ({placeholders});
                """
                payload = []
                for rec in delta_records:
                    # Operation 1 = Delete; Operation 2 = Insert; Operation 4 = Update
                    is_deleted = 1 if rec.get("__$operation") == 1 else 0
                    row = [rec.get(col) for col in SYNC_COLUMNS] + [is_deleted, datetime.now()]
                    payload.append(row)

                doris_cursor.executemany(upsert_sql, payload)

        # Step 5: Push execution metadata to XCom
        target_lsn = max_lsn_hex if delta_records else last_lsn
        ti = context.get("task_instance")
        if ti:
            ti.xcom_push(key="new_lsn", value=target_lsn)
            ti.xcom_push(key="records_processed", value=len(delta_records))
            ti.xcom_push(key="sync_mode", value="INCREMENTAL")

        return {"status": "SUCCESS", "records_processed": len(delta_records), "advanced_lsn": target_lsn}
    finally:
        mssql_conn.close()
        doris_conn.close()


# -------------------------------------------------------------------------
# Stage 4: Reconciliation and Data Integrity Validation
# -------------------------------------------------------------------------
def reconcile_and_validate(**context: Any) -> Dict[str, Any]:
    """
    Performs record count validation across active source and target records.
    Ensures parity before LSN state checkpoint advancement is permitted.
    """
    logger.info("Executing post-sync reconciliation audit.")
    mssql_conn = get_mssql_connection()
    doris_conn = get_doris_connection()

    try:
        with mssql_conn.cursor(as_dict=True) as mssql_cursor:
            mssql_cursor.execute(f"SET NOCOUNT ON; SELECT COUNT(*) AS cnt FROM {SOURCE_TABLE_SCHEMA}.{SOURCE_TABLE_NAME};")
            source_count = mssql_cursor.fetchone()["cnt"]

        with doris_conn.cursor() as doris_cursor:
            doris_cursor.execute(f"SELECT COUNT(*) AS cnt FROM {TARGET_TABLE} WHERE is_deleted = 0;")
            target_count = doris_cursor.fetchone()["cnt"]

        logger.info("Audit Parity Check: Source Active Count=%d | Target Active Count=%d", source_count, target_count)

        if source_count != target_count:
            raise ValueError(
                 f"Reconciliation failed: Source ({source_count}) vs Target ({target_count})"
            )

        return {"source_active_count": source_count, "target_active_count": target_count}
    finally:
        mssql_conn.close()
        doris_conn.close()


# -------------------------------------------------------------------------
# Stage 5: State Checkpoint Advancement
# -------------------------------------------------------------------------
def advance_checkpoint(**context: Any) -> Dict[str, Any]:
    """
    Atomically updates the Doris checkpoint table with the new LSN high-water mark,
    records processed, and run status.
    """
    ti = context.get("task_instance")
    new_lsn = None
    records_processed = 0
    sync_mode = "INCREMENTAL"

    if ti:
        new_lsn = ti.xcom_pull(task_ids="incremental_cdc_task", key="new_lsn") or ti.xcom_pull(
            task_ids="full_sync_task", key="new_lsn"
        )
        records_processed = (
            ti.xcom_pull(task_ids="incremental_cdc_task", key="records_processed")
            if ti.xcom_pull(task_ids="incremental_cdc_task", key="records_processed") is not None
            else ti.xcom_pull(task_ids="full_sync_task", key="records_processed") or 0
        )
        sync_mode = ti.xcom_pull(task_ids="full_sync_task", key="sync_mode") or "INCREMENTAL"

    if not new_lsn:
        logger.info("No LSN advancement required for this execution run.")
        return {"status": "SKIPPED"}

    logger.info("Committing checkpoint state: LSN=%s, Records=%d", new_lsn, records_processed)
    conn = get_doris_connection()
    try:
        with conn.cursor() as cursor:
            checkpoint_sql = f"""
                INSERT INTO {STATE_TABLE} (
                    pipeline_name, sync_mode, last_processed_lsn, records_processed, last_run_status, updated_at
                ) VALUES (%s, %s, %s, %s, %s, NOW());
            """
            cursor.execute(checkpoint_sql, (PIPELINE_NAME, sync_mode, new_lsn, records_processed, "SUCCESS"))
        return {"status": "COMMITTED", "advanced_lsn": new_lsn}
    finally:
        conn.close()