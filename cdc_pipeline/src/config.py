"""
### Module: config.py
**Project:** MS SQL Server to Apache Doris CDC Pipeline  
**Author:** Santhosh Kumar  

---

#### Description
Central configuration module managing database endpoints, credentials, and table 
metadata. Leverages environment variables with structured local fallbacks to ensure 
secure, environment-agnostic deployment across development and production Airflow runners.
"""

import os
from typing import Dict, Any

from airflow.sdk import Variable, BaseHook

# Source Database Configuration (Microsoft SQL Server) - from Airflow Connection
_mssql_conn = BaseHook.get_connection("santhosh_mssql_source")
MSSQL_CONFIG: Dict[str, Any] = {
    "server": _mssql_conn.host,
    "port": int(_mssql_conn.port),
    "user": _mssql_conn.login,
    "password": _mssql_conn.password,
    "database": _mssql_conn.schema,
    "as_dict": True,
}

# Target Data Warehouse Configuration (Apache Doris via MySQL protocol) - from Airflow Connection
_doris_conn = BaseHook.get_connection("santhosh_doris_target")
DORIS_DB_NAME = _doris_conn.schema
DORIS_CONFIG: Dict[str, Any] = {
    "host": _doris_conn.host,
    "port": int(_doris_conn.port),
    "user": _doris_conn.login,
    "password": _doris_conn.password or "",
    "database": DORIS_DB_NAME,
    "autocommit": True,
}

# -------------------------------------------------------------------------
# Pipeline Entity and Table Mappings
# -------------------------------------------------------------------------
PIPELINE_NAME = os.getenv("CDC_PIPELINE_NAME", "santhosh_customer_cdc_pipeline")

# Source Table Details
SOURCE_TABLE_SCHEMA = Variable.get("SOURCE_TABLE_SCHEMA", default="dbo")
SOURCE_TABLE_NAME = Variable.get("SOURCE_TABLE_NAME", default="santhosh_customers")
CDC_CAPTURE_INSTANCE = Variable.get("CDC_CAPTURE_INSTANCE", default="dbo_santhosh_customers")

# Target Warehouse Table Details
TARGET_TABLE = Variable.get("TARGET_TABLE", default=f"{DORIS_DB_NAME}.santhosh_target_customers")
STATE_TABLE = Variable.get("STATE_TABLE", default=f"{DORIS_DB_NAME}.santhosh_cdc_pipeline_state")

# Target Data Schema Attributes (Accommodates Schema Evolution - Scenario E)
# Target Data Schema Attributes (Accommodates Schema Evolution - Scenario E)
SYNC_COLUMNS = [
    "customer_id",
    "customer_name",
    "email",
    "city",
    "phone_number",
    "last_updated_time",
]