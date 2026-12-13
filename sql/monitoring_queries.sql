-- Databricks SQL
SELECT * FROM dev_lakehouse.audit.pipeline_run_log ORDER BY logged_at DESC;
SELECT * FROM dev_lakehouse.audit.pipeline_run_log WHERE status='FAILED' ORDER BY logged_at DESC;
DESCRIBE HISTORY dev_lakehouse.silver.orders_state;
DESCRIBE DETAIL dev_lakehouse.gold.fact_sales;
-- Optional on dedicated development tables: OPTIMIZE dev_lakehouse.gold.fact_sales;
