-- =========================================================================
-- Project: MS SQL Native CDC to Apache Doris Pipeline
-- Author: Santhosh Kumar
-- Component: MS SQL Server Source Database Initialization
-- =========================================================================

USE master;
GO

-- 1. Create Source Database
IF NOT EXISTS (SELECT name FROM sys.databases WHERE name = 'santhosh_source_db')
BEGIN
    CREATE DATABASE santhosh_source_db;
END;
GO

USE santhosh_source_db;
GO

-- 2. Enable Native Change Data Capture (CDC) at Database Level
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'santhosh_source_db') = 0
BEGIN
    EXEC sys.sp_cdc_enable_db;
END;
GO

-- 3. Create Source Customers Table
IF OBJECT_ID('dbo.santhosh_customers', 'U') IS NOT NULL
    DROP TABLE dbo.santhosh_customers;
GO

CREATE TABLE dbo.santhosh_customers (
    customer_id INT NOT NULL PRIMARY KEY,
    customer_name VARCHAR(100) NOT NULL,
    email VARCHAR(100) NOT NULL,
    city VARCHAR(50) NOT NULL,
    phone_number VARCHAR(20) NOT NULL,
    last_updated_time DATETIME NOT NULL DEFAULT GETDATE(),
    country VARCHAR(50) DEFAULT 'India'
);
GO

-- 4. Enable Native CDC on the Customer Table
EXEC sys.sp_cdc_enable_table
    @source_schema = N'dbo',
    @source_name   = N'santhosh_customers',
    @role_name     = NULL,
    @supports_net_changes = 1;
GO

-- 5. Insert Baseline Seed Data (Scenario A)
INSERT INTO dbo.santhosh_customers 
    (customer_id, customer_name, email, city, phone_number, last_updated_time, country)
VALUES
    (1, 'Aarav Patel', 'aarav.patel@example.com', 'Ahmedabad', '9876543210', GETDATE(), 'India'),
    (2, 'Diya Sharma', 'diya.sharma@example.com', 'Delhi', '9876543211', GETDATE(), 'India'),
    (3, 'Vikram Singh', 'vikram.singh@example.com', 'Jaipur', '9876543212', GETDATE(), 'India');
GO