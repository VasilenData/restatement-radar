-- One-time setup, run as ACCOUNTADMIN in a Snowsight worksheet.
-- A capped X-Small warehouse, a database with a raw schema (SEC) and a model schema
-- (ANALYTICS), and a key-pair service user for dbt. No passwords leave the browser.
-- Replace <RSA_PUBLIC_KEY> with the body of your public key (no header lines).

CREATE RESOURCE MONITOR IF NOT EXISTS radar_monitor
  WITH CREDIT_QUOTA = 5
  TRIGGERS ON 80 PERCENT DO NOTIFY
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

CREATE WAREHOUSE IF NOT EXISTS radar_wh
  WAREHOUSE_SIZE = XSMALL
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE
  INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = radar_monitor;

CREATE DATABASE IF NOT EXISTS radar;
CREATE SCHEMA IF NOT EXISTS radar.sec;        -- raw SEC rows, loaded as text
CREATE SCHEMA IF NOT EXISTS radar.analytics;  -- dbt models

CREATE ROLE IF NOT EXISTS radar_role;
GRANT USAGE, OPERATE ON WAREHOUSE radar_wh TO ROLE radar_role;
GRANT USAGE ON DATABASE radar TO ROLE radar_role;
GRANT ALL ON SCHEMA radar.sec TO ROLE radar_role;
GRANT ALL ON SCHEMA radar.analytics TO ROLE radar_role;
GRANT CREATE SCHEMA ON DATABASE radar TO ROLE radar_role;  -- scratch schemas for prove_incremental.py
GRANT ROLE radar_role TO ROLE SYSADMIN;

CREATE USER IF NOT EXISTS radar_dbt
  TYPE = SERVICE
  DEFAULT_ROLE = radar_role
  DEFAULT_WAREHOUSE = radar_wh
  RSA_PUBLIC_KEY = '<RSA_PUBLIC_KEY>';
GRANT ROLE radar_role TO USER radar_dbt;
-- Query and credit history for the evidence file.
GRANT MONITOR ON WAREHOUSE radar_wh TO ROLE radar_role;
GRANT MONITOR USAGE ON ACCOUNT TO ROLE radar_role;
