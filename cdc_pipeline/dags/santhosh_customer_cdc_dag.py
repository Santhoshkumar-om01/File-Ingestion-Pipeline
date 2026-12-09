"""
### DAG: santhosh_customer_cdc_pipeline
**Author:** Santhosh Kumar
**Target Engine:** Apache Doris
**Source Engine:** Microsoft SQL Server (Native CDC)

---

#### Architecture Overview
This DAG orchestrates an enterprise-grade Change Data Capture (CDC) pipeline:
1. **Dynamic State Branching**: Evaluates the state table (`santhosh_cdc_pipeline_state`) to route between `FULL` baseline synchronization and log-based `INCREMENTAL` delta ingestion.
2. **Log-Based Delta Extraction**: Scopes transaction logs using SQL Server CDC functions bounded strictly by LSN checkpoints (`last_processed_lsn` to `max_lsn`).
3. **Idempotent Target Delivery**: Ingests mutated records into Apache Doris Unique Key tables, supporting native row replacement and soft deletions (`is_deleted = 1`).
4. **Data Reconciliation**: Validates row-level record parity between source and target engines.
5. **Atomic Checkpoint Advancement**: Updates the LSN high-water mark only after downstream validation succeeds.
6. **Automated Incident Alerting**: Dispatches automated email alerts on task failures without hardcoded credentials.
"""

from datetime import datetime, timedelta
import logging
import os
from pathlib import Path
import smtplib
import sys
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator

# -------------------------------------------------------------------------
# Dynamic Path Resolution & Multi-Context Imports
# -------------------------------------------------------------------------
current_file = Path(__file__).resolve()
pipeline_root = current_file.parent.parent
if str(pipeline_root) not in sys.path:
    sys.path.insert(0, str(pipeline_root))

# 1. First Attempt: Full path from the dags root
try:
    from santhoshkumar.cdc_pipeline.src.cdc_operations import (
        advance_checkpoint,
        check_pipeline_state,
        execute_full_sync,
        execute_incremental_cdc,
        reconcile_and_validate,
    )
# 2. Second Attempt: If the first fails, try relative to the pipeline root
except ImportError:
    try:
        from src.cdc_operations import (
            advance_checkpoint,
            check_pipeline_state,
            execute_full_sync,
            execute_incremental_cdc,
            reconcile_and_validate,
        )
# 3. Third Attempt: Direct module import
    except ImportError:
        from cdc_operations import (
            advance_checkpoint,
            check_pipeline_state,
            execute_full_sync,
            execute_incremental_cdc,
            reconcile_and_validate,
        )

logger = logging.getLogger("airflow.task")


# -------------------------------------------------------------------------
# Incident Response & Failure Alerting Callback (Decoupled Configuration)
# -------------------------------------------------------------------------
def task_failure_alert(context: dict) -> None:
    """
    Executes on task failure to capture execution metadata and dispatch
    incident notification emails using environment variables or Airflow Variables.
    """
    task_instance = context.get("task_instance")
    task_id = task_instance.task_id if task_instance else "Unknown Task"
    dag_id = context.get("dag").dag_id if context.get("dag") else "Unknown DAG"
    execution_date = context.get("logical_date") or context.get("execution_date")
    log_url = task_instance.log_url if task_instance else "N/A"
    exception = context.get("exception")

    # Read configuration dynamically without hardcoded values
    alert_email_str = os.getenv("CDC_ALERT_EMAIL") or Variable.get("cdc_alert_email", default_var="")
    if not alert_email_str:
        logger.info("No alert email configured in CDC_ALERT_EMAIL or Variable cdc_alert_email. Skipping email dispatch.")
        return

    recipients = [email.strip() for email in alert_email_str.split(",") if email.strip()]
    smtp_host = os.getenv("AIRFLOW__SMTP__SMTP_HOST", "localhost")
    smtp_port = int(os.getenv("AIRFLOW__SMTP__SMTP_PORT", "25"))
    smtp_user = os.getenv("AIRFLOW__SMTP__SMTP_USER", "")
    smtp_password = os.getenv("AIRFLOW__SMTP__SMTP_PASSWORD", "")
    smtp_mail_from = os.getenv("AIRFLOW__SMTP__SMTP_MAIL_FROM", "airflow-alerts@cdc-engine.internal")

    subject = f"[CRITICAL] Airflow Pipeline Failure: {dag_id} | Task: {task_id}"

    html_content = f"""
    <html>
        <body style="font-family: Arial, sans-serif; color: #333; line-height: 1.6;">
            <div style="background-color: #d9534f; color: white; padding: 15px; border-radius: 4px;">
                <h2 style="margin: 0;">Task Execution Alert: Pipeline Failure</h2>
            </div>
            <div style="padding: 15px; border: 1px solid #ddd; border-top: none; border-radius: 0 0 4px 4px;">
                <p>An upstream failure occurred during the CDC pipeline execution cycle:</p>
                <table style="width: 100%; border-collapse: collapse;">
                    <tr>
                        <td style="padding: 8px; font-weight: bold; width: 180px;">DAG ID:</td>
                        <td style="padding: 8px;"><code>{dag_id}</code></td>
                    </tr>
                    <tr>
                        <td style="padding: 8px; font-weight: bold;">Task ID:</td>
                        <td style="padding: 8px;"><strong style="color: #d9534f;">{task_id}</strong></td>
                    </tr>
                    <tr>
                        <td style="padding: 8px; font-weight: bold;">Execution Timestamp:</td>
                        <td style="padding: 8px;">{execution_date}</td>
                    </tr>
                    <tr>
                        <td style="padding: 8px; font-weight: bold;">Exception Caught:</td>
                        <td style="padding: 8px; background-color: #f9f2f4; color: #c7254e; font-family: monospace;">
                            {str(exception)}
                        </td>
                    </tr>
                </table>
                <div style="margin-top: 20px;">
                    <a href="{log_url}" style="background-color: #0275d8; color: white; padding: 10px 15px; text-decoration: none; border-radius: 4px; display: inline-block;">
                        Inspect Airflow Task Logs
                    </a>
                </div>
            </div>
            <p style="font-size: 11px; color: #777; margin-top: 15px;">
                Automated incident alert generated by Apache Airflow CDC Orchestration Engine.
            </p>
        </body>
    </html>
    """

    try:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = smtp_mail_from
        msg["To"] = ", ".join(recipients)
        msg.attach(MIMEText(html_content, "html"))

        with smtplib.SMTP(smtp_host, smtp_port, timeout=5) as server:
            if smtp_user and smtp_password:
                server.starttls()
                server.login(smtp_user, smtp_password)
            server.sendmail(smtp_mail_from, recipients, msg.as_string())
        logger.info("Incident notification email successfully dispatched to %s", recipients)
    except Exception as err:
        logger.warning("SMTP dispatch unconfigured or failed: %s", err)


# -------------------------------------------------------------------------
# Dynamic Default Task Configuration
# -------------------------------------------------------------------------
default_alert_recipient = os.getenv("CDC_ALERT_EMAIL") or Variable.get("cdc_alert_email", default_var="")
default_email_list = [e.strip() for e in default_alert_recipient.split(",") if e.strip()] if default_alert_recipient else []

default_args = {
    "owner": "santhosh",
    "depends_on_past": False,
    "email": default_email_list,
    "email_on_failure": bool(default_email_list),
    "email_on_retry": False,
    "on_failure_callback": task_failure_alert,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

# -------------------------------------------------------------------------
# DAG Definition & Pipeline Graph
# -------------------------------------------------------------------------
with DAG(
    dag_id="santhosh_customer_cdc_pipeline",
    default_args=default_args,
    description="MS SQL Native CDC to Apache Doris Pipeline",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["santhosh", "cdc", "mssql", "doris", "log-based"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(
        task_id="start_pipeline",
        doc_md="Initializes the CDC workflow execution cycle.",
    )

    branch = BranchPythonOperator(
        task_id="check_pipeline_state_branch",
        python_callable=check_pipeline_state,
        doc_md="Inspects `santhosh_cdc_pipeline_state` to determine whether to execute FULL sync or INCREMENTAL sync.",
    )

    full_sync = PythonOperator(
        task_id="full_sync_task",
        python_callable=execute_full_sync,
        doc_md="Performs snapshot-based baseline ingestion of all source records when target is uninitialized.",
    )

    incremental_cdc = PythonOperator(
        task_id="incremental_cdc_task",
        python_callable=execute_incremental_cdc,
        doc_md="Extracts transactional deltas via SQL Server CDC log functions and applies upserts/deletes to Doris.",
    )

    barrier = EmptyOperator(
        task_id="sync_completion_barrier",
        trigger_rule="none_failed_min_one_success",
        doc_md="Synchronization barrier ensuring downstream reconciliation executes regardless of branch taken.",
    )

    reconciliation = PythonOperator(
        task_id="reconcile_and_validate",
        python_callable=reconcile_and_validate,
        doc_md="Executes reconciliation queries comparing active row counts between MS SQL and Apache Doris.",
    )

    checkpoint = PythonOperator(
        task_id="advance_checkpoint",
        python_callable=advance_checkpoint,
        doc_md="Safely updates the high-water mark LSN and sync status in the Doris state checkpoint table.",
    )

    end = EmptyOperator(
        task_id="end_pipeline",
        doc_md="Marks the successful completion of the CDC synchronization pipeline.",
    )

    # Execution Topology
    start >> branch
    branch >> [full_sync, incremental_cdc]
    full_sync >> barrier
    incremental_cdc >> barrier
    barrier >> reconciliation >> checkpoint >> end