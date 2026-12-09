-- =========================================================================
-- Project: MS SQL Native CDC to Apache Doris Pipeline
-- Author: Santhosh Kumar
-- Component: Test Scenarios A through E Validation Scripts
-- =========================================================================

-- -------------------------------------------------------------------------
-- Scenario A: Baseline State Verification (Doris)
-- -------------------------------------------------------------------------
SELECT customer_id, customer_name, email, city, phone_number, is_deleted, target_synced_at
FROM santhosh_cdc_db.santhosh_target_customers
ORDER BY customer_id;

SELECT pipeline_name, sync_mode, last_processed_lsn, records_processed, last_run_status, updated_at
FROM santhosh_cdc_db.santhosh_cdc_pipeline_state;

-- -------------------------------------------------------------------------
-- Scenario B: Delta Mutations (MS SQL Source)
-- -------------------------------------------------------------------------
USE santhosh_source_db;
GO

-- 1. INSERT Customer 4
INSERT INTO dbo.santhosh_customers (customer_id, customer_name, email, city, phone_number, last_updated_time, country)
VALUES (4, 'Deepa Nair', 'deepa.nair@example.com', 'Kochi', '9876543213', GETDATE(), 'India');
GO

-- 2. UPDATE Customer 1
UPDATE dbo.santhosh_customers
SET city = 'Pune',
    phone_number = '9999988888',
    last_updated_time = GETDATE()
WHERE customer_id = 1;
GO

-- 3. DELETE Customer 2 (Soft Delete downstream)
DELETE FROM dbo.santhosh_customers
WHERE customer_id = 2;
GO

-- -------------------------------------------------------------------------
-- Scenario D: Controlled Failure Simulation & Recovery (Doris)
-- -------------------------------------------------------------------------
-- Induce Task Failure
ALTER TABLE santhosh_cdc_db.santhosh_target_customers RENAME santhosh_target_customers_hold;

-- Restore Target Table for Task Retry
ALTER TABLE santhosh_cdc_db.santhosh_target_customers_hold RENAME santhosh_target_customers;

-- -------------------------------------------------------------------------
-- Scenario E: Schema Drift Execution (MS SQL & Doris)
-- -------------------------------------------------------------------------
-- MS SQL Source Alteration
USE santhosh_source_db;
GO
ALTER TABLE dbo.santhosh_customers
ADD country VARCHAR(50) NULL CONSTRAINT DF_santhosh_customers_country DEFAULT 'India';
GO

-- Insert record with expanded schema
INSERT INTO dbo.santhosh_customers (customer_id, customer_name, email, city, phone_number, last_updated_time, country)
VALUES (6, 'Kavya Sharma', 'kavya@example.com', 'Bengaluru', '9876543215', GETDATE(), 'India');
GO

-- Doris Target Alteration
ALTER TABLE santhosh_cdc_db.santhosh_target_customers 
ADD COLUMN country VARCHAR(50) DEFAULT 'India' AFTER phone_number;