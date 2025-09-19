-- Snowflake setup script
-- Run this in your Snowflake environment

-- Create database and schema
CREATE DATABASE IF NOT EXISTS SAMPLE_DATA;
CREATE SCHEMA IF NOT EXISTS SAMPLE_DATA.PUBLIC;

-- Use the database and schema
USE DATABASE SAMPLE_DATA;
USE SCHEMA PUBLIC;

-- Create warehouse if not exists
CREATE WAREHOUSE IF NOT EXISTS COMPUTE_WH WITH
  WAREHOUSE_SIZE = 'X-SMALL'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

-- Grant necessary permissions
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE ACCOUNTADMIN;
GRANT ALL ON DATABASE SAMPLE_DATA TO ROLE ACCOUNTADMIN;
GRANT ALL ON SCHEMA SAMPLE_DATA.PUBLIC TO ROLE ACCOUNTADMIN;

-- Create monitoring views
CREATE OR REPLACE VIEW PIPELINE_MONITORING AS
SELECT 
    'CUSTOMERS' as table_name,
    COUNT(*) as record_count,
    MAX(ingestion_timestamp) as last_updated
FROM CUSTOMERS
UNION ALL
SELECT 
    'MOVIES' as table_name,
    COUNT(*) as record_count, 
    MAX(ingestion_timestamp) as last_updated
FROM MOVIES;

-- Create a simple data quality check
CREATE OR REPLACE VIEW DATA_QUALITY_CHECKS AS
SELECT 
    'CUSTOMERS' as table_name,
    'email_format' as check_name,
    COUNT(*) as total_records,
    SUM(CASE WHEN email LIKE '%@%.%' THEN 1 ELSE 0 END) as valid_records,
    (valid_records / total_records) * 100 as quality_percentage
FROM CUSTOMERS
UNION ALL
SELECT 
    'MOVIES' as table_name,
    'year_range' as check_name,
    COUNT(*) as total_records,
    SUM(CASE WHEN year BETWEEN 1900 AND 2024 THEN 1 ELSE 0 END) as valid_records,
    (valid_records / total_records) * 100 as quality_percentage
FROM MOVIES;