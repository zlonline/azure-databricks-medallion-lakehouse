# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
def process():
    total=accepted=rejected=0
    for entity,contract in CONTRACTS.items():
        raw=spark.table(f"{catalog}.bronze.{entity}").filter(F.col("batch_id")==batch_id)
        typed=raw.select(*[F.expr(f"try_cast(`{c}` as {t})").alias(c) for c,t in contract.items()],"batch_id","payload_hash")
        condition=F.col("operation").isin("INSERT","UPDATE","DELETE") & (F.col("event_version")>0)
        for key in KEYS[entity]: condition=condition & F.col(key).isNotNull()
        if entity=="customers": condition=condition & F.col("effective_date").isNotNull() & ((F.col("operation")=="DELETE") | (F.col("city").isNotNull() & F.col("region").isNotNull()))
        if entity=="products": condition=condition & ((F.col("operation")=="DELETE") | F.col("product_name").isNotNull())
        if entity=="orders": condition=condition & ((F.col("operation")=="DELETE") | (F.col("customer_id").isNotNull() & F.col("product_id").isNotNull() & F.col("order_date").isNotNull() & (F.col("quantity")>0) & (F.col("unit_price")>=0)))
        condition=F.coalesce(condition,F.lit(False))
        bad=raw.join(typed.filter(~condition).select("batch_id","payload_hash"),["batch_id","payload_hash"]).withColumn("reason",F.lit("INVALID_EVENT"))
        good=typed.filter(condition)
        if good.groupBy(*KEYS[entity],"event_version").count().filter("count > 1").count(): raise ValueError("Conflicting event versions in batch")
        total+=raw.count(); accepted+=good.count(); rejected+=bad.count()
        merge_insert_only(bad,f"{catalog}.silver.{entity}_quarantine",["batch_id","payload_hash"])
        merge_insert_only(good,f"{catalog}.silver.{entity}_staging",["batch_id","payload_hash"])
    if rejected and dbutils.widgets.get("fail_on_reject")=="true": raise ValueError(f"Rejected events: {rejected}")
    return total,accepted,rejected
audited("silver_validation",process)
