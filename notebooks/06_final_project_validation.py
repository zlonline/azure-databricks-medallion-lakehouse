# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
# Run only after both synthetic batches in order. Replay batch_002 before repeating these checks.
from decimal import Decimal
assert spark.table(f"{catalog}.gold.fact_sales").count()==2
assert spark.sql(f"SELECT sum(revenue) FROM {catalog}.gold.fact_sales").first()[0]==Decimal("100.00")
assert spark.sql(f"SELECT count(*) FROM {catalog}.gold.dim_customer WHERE customer_id=101").first()[0]==2
assert spark.sql(f"SELECT count(*) FROM {catalog}.silver.orders_state WHERE order_id=502 AND operation='DELETE'").first()[0]==1
rows=spark.sql(f"SELECT f.order_id,c.city FROM {catalog}.gold.fact_sales f JOIN {catalog}.gold.dim_customer c ON f.customer_key=c.customer_key").collect()
assert {r.order_id:r.city for r in rows}=={501:"Toronto",503:"Whitby"}
print("Synthetic fixture acceptance passed")
