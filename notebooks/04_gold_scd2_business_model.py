# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
def process():
    # Rebuild dimension history from durable accepted events, including deletes.
    # Contract: at most one effective date per customer version; date order must follow version order.
    e=spark.table(f"{catalog}.silver.customers_events")
    vw=Window.partitionBy("customer_id").orderBy("event_version")
    e=e.withColumn("prev_date",F.lag("effective_date").over(vw))
    if e.filter(F.col("prev_date")>=F.col("effective_date")).count(): raise ValueError("Non-increasing customer effective dates")
    e=e.withColumn("prev_city",F.lag("city").over(vw)).withColumn("prev_region",F.lag("region").over(vw)).withColumn("prev_op",F.lag("operation").over(vw))
    changed=e.filter(F.col("prev_op").isNull() | (F.col("operation")=="DELETE") | (F.col("prev_op")=="DELETE") | ~F.col("city").eqNullSafe(F.col("prev_city")) | ~F.col("region").eqNullSafe(F.col("prev_region")))
    timeline=changed.withColumn("end_date",F.lead("effective_date").over(vw))
    dim=timeline.filter("operation <> 'DELETE'").select(F.sha2(F.concat_ws(":",F.col("customer_id"),F.col("event_version")),256).alias("customer_key"),"customer_id","city","region",F.col("effective_date").alias("start_date"),"end_date",F.col("end_date").isNull().alias("is_current"))
    orders=spark.table(f"{catalog}.silver.orders")
    products=spark.table(f"{catalog}.silver.products").select(F.col("product_id").alias("product_key"),"product_id","product_name")
    dates=orders.select(F.col("order_date").alias("full_date")).distinct().withColumn("date_key",F.date_format("full_date","yyyyMMdd").cast("int")).withColumn("year",F.year("full_date")).withColumn("month",F.month("full_date"))
    o=orders.alias("o"); c=dim.alias("c")
    joined=o.join(c,(F.col("o.customer_id")==F.col("c.customer_id")) & (F.col("o.order_date")>=F.col("c.start_date")) & (F.col("c.end_date").isNull() | (F.col("o.order_date")<F.col("c.end_date"))),"left")
    fact=joined.select("o.order_id","o.order_line_id","o.product_id","o.order_date","o.quantity","o.unit_price","c.customer_key").join(products.select("product_id","product_key"),"product_id","left").join(dates,F.col("order_date")==F.col("full_date"),"left").drop("full_date","year","month").withColumn("revenue",F.col("quantity")*F.col("unit_price"))
    if fact.count()!=orders.count() or fact.filter("customer_key IS NULL OR product_key IS NULL OR date_key IS NULL").count(): raise ValueError("Missing or ambiguous dimension join")
    if fact.groupBy("order_id","order_line_id").count().filter("count > 1").count(): raise ValueError("Duplicate fact grain")
    daily=fact.groupBy("order_date").agg(F.sum("revenue").alias("total_revenue"),F.countDistinct("order_id").alias("total_orders"))
    monthly=fact.groupBy(F.year("order_date").alias("sales_year"),F.month("order_date").alias("sales_month")).agg(F.sum("revenue").alias("total_revenue"),F.countDistinct("order_id").alias("total_orders"))
    # Rebuildable snapshots. Multi-table writes are not atomic; do not publish until final validation.
    for name,df in [("dim_customer",dim),("dim_product",products),("dim_date",dates),("fact_sales",fact),("agg_daily_sales",daily),("agg_monthly_sales",monthly)]:
        df.write.format("delta").mode("overwrite").saveAsTable(f"{catalog}.gold.{name}")
    return orders.count(),fact.count(),0
audited("gold_transformation",process)
