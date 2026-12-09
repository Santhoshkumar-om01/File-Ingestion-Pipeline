# MS SQL Server Native CDC to Apache Doris Pipeline

An end-to-end Change Data Capture (CDC) pipeline orchestrating near real-time synchronization of customer records from Microsoft SQL Server to Apache Doris using Apache Airflow.

---

## 1. Architecture & Design Overview

- **Source System**: Microsoft SQL Server (`santhosh_source_db.dbo.santhosh_customers`) utilizing native SQL Server CDC capture tables (`cdc.dbo_santhosh_customers_CT`).
- **Target Data Warehouse**: Apache Doris (`santhosh_cdc_db.santhosh_target_customers`) using the `UNIQUE KEY (customer_id)` storage model for deterministic upserts and soft-deletion tracking.
- **State Checkpoint Store**: Apache Doris table (`santhosh_cdc_db.santhosh_cdc_pipeline_state`) preserving Log Sequence Number (LSN) checkpoints, run execution mode, and transaction counters.
- **Orchestration Engine**: Apache Airflow (`santhosh_customer_cdc_pipeline`) executing branching DAG workflows to dynamically isolate initial cold-start snapshots from ongoing incremental delta ingestion.
- **Connectivity & Security**: Native Python database drivers (`pymssql` and `pymysql`) decoupled from hardcoded credentials via environment variables in `src/config.py`.

```text
┌────────────────────────────────────────────────────────┐
│            Microsoft SQL Server (Source)               │
│               dbo.santhosh_customers                   │
│          cdc.fn_cdc_get_net_changes_...                │
└───────────────────────────┬────────────────────────────┘
                            │
                            │ (LSN-Bounded Delta Extraction)
                            ▼
┌────────────────────────────────────────────────────────┐
│             Apache Airflow Orchestration               │
│            santhosh_customer_cdc_pipeline              │
│                                                        │
│           [ start_pipeline ]                           │
│                   │                                    │
│       [ check_pipeline_state_branch ]                  │
│             /            \                             │
│  [ full_sync_task ]    [ incremental_cdc_task ]        │
│             \            /                             │
│        [ sync_completion_barrier ]                     │
│                   │                                    │
│        [ reconcile_and_validate ]                      │
│                   │                                    │
│         [ advance_checkpoint ]                         │
│                   │                                    │
│            [ end_pipeline ]                            │
└───────────────────────────┬────────────────────────────┘
                            │
                            │ (MySQL Protocol Batched Upsert)
                            ▼
┌────────────────────────────────────────────────────────┐
│               Apache Doris (Target DW)                 │
│         santhosh_target_customers (Unique Key)         │
│              santhosh_cdc_pipeline_state               │
└────────────────────────────────────────────────────────┘
```
---

## 2. Project Structure

```
dags/santhoshkumar/cdc_pipeline/
├── dags/
│   └── santhosh_customer_cdc_dag.py      # Airflow DAG definition, callbacks & topology
├── src/
│   ├── __init__.py
│   ├── config.py                         # Environment variables, connection profiles & schema maps
│   └── cdc_operations.py                 # Extraction, Doris upsert, audit & LSN commit functions
├── sql/
│   ├── 01_init_mssql_source.sql          # MS SQL database, table, CDC enablement & seed DDL
│   ├── 02_init_doris_target.sql          # Apache Doris target table & state table DDL
│   └── 03_test_scenarios_validation.sql  # Validation scripts & mutation queries for scenarios A–E
└── README.md                             # Technical design, validation runs & production analysis
```
---

## 3. Full Sync vs. Delta Sync Reasoning

The pipeline uses dynamic branching via `check_pipeline_state_branch`:

- **Cold Start (Initial Sync)**: If `santhosh_cdc_pipeline_state` has no record or `last_processed_lsn IS NULL`, the DAG routes to `full_sync_task`. This extracts a complete table snapshot, captures `sys.fn_cdc_get_max_lsn()` as the baseline, and populates Doris with `is_deleted = 0`.
- **Ongoing State (Incremental CDC)**: Once an LSN is committed, all subsequent runs branch to `incremental_cdc_task`, extracting only net changes from `sys.fn_cdc_increment_lsn(last_processed_lsn)` up to `sys.fn_cdc_get_max_lsn()`.

---

## 4. Checkpoint & Progress Tracking Strategy

- **What is Tracked**: Pipeline identifier (`pipeline_name`), execution mode (`sync_mode`), processed records count (`records_processed`), run status (`last_run_status`), and exact binary LSN formatted as a hexadecimal string (`last_processed_lsn`).
- **Where it is Stored**: Directly in the target data warehouse (`santhosh_cdc_db.santhosh_cdc_pipeline_state`).
- **Safe Checkpoint Advancement**: The LSN high-water mark is committed in the dedicated `advance_checkpoint` task only after:
  1. Target data writes succeed without error.
  2. The `sync_completion_barrier` confirms task completion.
  3. The `reconcile_and_validate` task verifies active record count parity.

If an extraction or upsert failure occurs, the task aborts and retries. The checkpoint is not updated until the entire sequence completes, preventing missing transactions.

---

## 5. Test Scenarios & Verification Evidence

### Scenario A — Initial Synchronization (Snapshot)
- **Objective**: Ingest initial baseline dataset and establish state checkpoint.
- **Source Count**: 3 customer records (`customer_id`: 1, 2, 3).
- **Execution Path**: Airflow branched to `full_sync_task`; `incremental_cdc_task` was skipped.
- **Target Verification (`santhosh_target_customers`)**: Exactly 3 rows populated with `is_deleted = 0`.
- **State Checkpoint (`santhosh_cdc_pipeline_state`)**:
  - `sync_mode`: `FULL`
  - `last_processed_lsn`: `0x0000002b0000094e0003`
  - `records_processed`: 3
  - `last_run_status`: `SUCCESS`

---

### Scenario B — Incremental Changes (INSERT, UPDATE, DELETE)
- **Objective**: Verify capture of INSERT, UPDATE, and DELETE operations via SQL Server native CDC.
- **Mutations Executed on MS SQL Source**:
  1. **INSERT**: Customer `customer_id = 4` (`Deepa Nair`, `Kochi`).
  2. **UPDATE**: Customer `customer_id = 1` city updated to `Pune`, phone to `9999988888`.
  3. **DELETE**: Customer `customer_id = 2` deleted from source.
- **Execution Path**: Airflow evaluated checkpoint as existing; branched to `incremental_cdc_task`.
- **Target Verification (`santhosh_target_customers`)**:
  - Customer 1: Updated to `Pune` / `9999988888` (`is_deleted = 0`).
  - Customer 2: Retained with soft-delete indicator `is_deleted = 1`.
  - Customer 3: Unchanged (`is_deleted = 0`).
  - Customer 4: Upserted (`is_deleted = 0`).
- **State Checkpoint (`santhosh_cdc_pipeline_state`)**:
  - `last_processed_lsn`: Advanced to `0x0000002b000009ab0005`
  - `records_processed`: 3
  - `last_run_status`: `SUCCESS`

---

### Scenario C — Repeated Scheduled Runs (Zero Source Changes)
- **Objective**: Verify that DAG runs with zero source changes remain idempotent without duplicating rows or drifting checkpoints.
- **Mutations Executed**: None on MS SQL source table.
- **Execution Path**: Airflow triggered `incremental_cdc_task`.
- **Target Verification (`santhosh_target_customers`)**:
  - Row counts and column values remained identical with zero side effects.
- **State Checkpoint (`santhosh_cdc_pipeline_state`)**:
  - `records_processed`: 0
  - `last_run_status`: `SUCCESS`

---

### Scenario D — Failure and Retry Recovery
- **Objective**: Introduce a downstream write failure, confirm checkpoint containment, and recover cleanly upon retry.
- **Failure Simulation**:
  - Inserted new record (`customer_id = 5`, `Rohan Verma`, `Mumbai`) into source.
  - Renamed target table in Doris to `santhosh_target_customers_hold`.
- **Observed Behavior**:
  - `incremental_cdc_task` exhausted retries and transitioned to `Failed`.
  - Downstream `advance_checkpoint` halted in `Upstream Failed`, preventing premature LSN advancement.
- **Recovery & Verification**:
  - Restored target table name in Apache Doris.
  - Cleared `incremental_cdc_task` in Airflow UI; all tasks succeeded on rerun.
  - Customer 5 verified in target (`is_deleted = 0`) and checkpoint updated safely.

---

### Scenario E — Schema Change Evolution
- **Objective**: Introduce a new attribute at source, propagate to target warehouse, and verify end-to-end sync.
- **Actions Executed**:
  - Added column `country VARCHAR(50) DEFAULT 'India'` to MS SQL `santhosh_customers`.
  - Added column `country VARCHAR(50) DEFAULT 'India'` to Doris `santhosh_target_customers`.
  - Inserted Customer `customer_id = 6` (`Kavya Sharma`, `Bengaluru`, `country = 'India'`).
- **Execution Path**: Airflow triggered incremental CDC synchronization.
- **Target Verification (`santhosh_target_customers`)**:
  - Column `country` present across all target rows.
  - Customer 6 synced cleanly; checkpoint advanced to `0x0000002b00000d2b0003` with status `SUCCESS`.

  ---

  ## 6. Production Considerations & Engineering Rationale

- **High-Volume CDC Scaling**:
  - For high-throughput production workloads, replace single-query inserts with the Apache Doris Stream Load API (HTTP PUT) to load micro-batches in parallel.
  - Window large LSN ranges into fixed-size batches using SQL Server `TOP` clauses to prevent memory spikes in the Airflow worker container.

- **Transient Outages & Task Retries**:
  - Airflow tasks use `retries = 2` with 1-minute backoff.
  - Because checkpoint advancement is isolated downstream of target writes, transient network interruptions abort cleanly; the next retry resumes from the last committed LSN without data loss.

- **Concurrency & Overlapping Runs**:
  - Enforced `max_active_runs = 1` and `catchup = False` to prevent concurrent DAG runs from reading or advancing checkpoints simultaneously.

- **CDC Log Retention Limits**:
  - SQL Server CDC cleanup jobs prune records older than the retention threshold (default 3 days / 4320 minutes).
  - If a pipeline outage exceeds this retention window, `sys.fn_cdc_get_min_lsn()` moves ahead of `last_processed_lsn`. The state check detects this condition and raises an alert or triggers an automated baseline re-sync.

- **Monitoring and Incident Alerting**:
  - Automated failure notifications configured via `on_failure_callback` dispatch incident alerts containing the failed task ID, error traceback, and direct Airflow log URLs.

  ---

