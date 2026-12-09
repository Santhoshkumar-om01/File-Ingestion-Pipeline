-- =========================================================================
-- Project: MS SQL Native CDC to Apache Doris Pipeline
-- Author: Santhosh Kumar
-- Component: Apache Doris Target Database & State Table Initialization
-- =========================================================================

-- 1. Create Target Database
CREATE DATABASE IF NOT EXISTS santhosh_cdc_db;

USE santhosh_cdc_db;

-- 2. Create Target Customer Dimension Table (Unique Key Model)
CREATE TABLE IF NOT EXISTS santhosh_cdc_db.santhosh_target_customers (
    customer_id INT NOT NULL,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(100) NOT NULL,
    city VARCHAR(50) NOT NULL,
    phone_number VARCHAR(20) NOT NULL,
    country VARCHAR(50) DEFAULT 'India',
    is_deleted TINYINT NOT NULL DEFAULT 0,
    target_synced_at DATETIME NOT NULL
)
UNIQUE KEY(customer_id)
DISTRIBUTED BY HASH(customer_id) BUCKETS 3
PROPERTIES (
    "replication_num" = "1"
);

-- 3. Create Pipeline State Checkpoint Table (Unique Key Model)
CREATE TABLE IF NOT EXISTS santhosh_cdc_db.santhosh_cdc_pipeline_state (
    pipeline_name VARCHAR(100) NOT NULL,
    sync_mode VARCHAR(20) NOT NULL,
    last_processed_lsn VARCHAR(64) NOT NULL,
    records_processed INT NOT NULL DEFAULT 0,
    last_run_status VARCHAR(20) NOT NULL,
    updated_at DATETIME NOT NULL
)
UNIQUE KEY(pipeline_name)
DISTRIBUTED BY HASH(pipeline_name) BUCKETS 1
PROPERTIES (
    "replication_num" = "1"
);