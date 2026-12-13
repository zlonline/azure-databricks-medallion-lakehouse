# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
from decimal import Decimal
def process():
    def check(query):
        if spark.sql(query).count(): raise ValueError("Validation failed")
    gold=f"{catalog}.gold"
    check(f"SELECT customer_id FROM {gold}.dim_customer WHERE is_current GROUP BY customer_id HAVING count(*)>1")
    check(f"SELECT customer_key FROM {gold}.dim_customer GROUP BY customer_key HAVING count(*)>1")
    check(f"SELECT * FROM {gold}.dim_customer WHERE end_date<=start_date OR is_current<>(end_date IS NULL)")
    check(f"SELECT order_id,order_line_id FROM {gold}.fact_sales GROUP BY order_id,order_line_id HAVING count(*)>1")
    queries=[f"SELECT SUM(quantity*unit_price) FROM {catalog}.silver.orders",f"SELECT SUM(revenue) FROM {gold}.fact_sales",f"SELECT SUM(total_revenue) FROM {gold}.agg_daily_sales",f"SELECT SUM(total_revenue) FROM {gold}.agg_monthly_sales"]
    sums=[spark.sql(q).first()[0] or Decimal("0") for q in queries]
    if len(set(sums))!=1: raise ValueError("Revenue mismatch")
    print("Reconciled revenue:",sums[0])
    return None,spark.table(f"{gold}.fact_sales").count(),0
audited("final_validation",process)
