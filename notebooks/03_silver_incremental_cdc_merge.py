# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
def process():
    total=0
    for entity in CONTRACTS:
        keys=KEYS[entity]; source=spark.table(f"{catalog}.silver.{entity}_staging").filter(F.col("batch_id")==batch_id)
        history=f"{catalog}.silver.{entity}_events"
        event_keys=keys+["event_version"]
        # Reject a reused event version with a different payload, even across batches.
        if spark.catalog.tableExists(history):
            old=spark.table(history)
            if source.alias("s").join(old.alias("t"),event_keys).filter(F.col("s.payload_hash")!=F.col("t.payload_hash")).count(): raise ValueError("Conflicting historical event version")
        merge_insert_only(source,history,event_keys)
        latest=source.withColumn("rn",F.row_number().over(Window.partitionBy(*keys).orderBy(F.desc("event_version")))).filter("rn=1").drop("rn")
        target=f"{catalog}.silver.{entity}_state"
        if not spark.catalog.tableExists(target): latest.limit(0).write.format("delta").saveAsTable(target)
        condition=" AND ".join(f"t.{k}=s.{k}" for k in keys)
        DeltaTable.forName(spark,target).alias("t").merge(latest.alias("s"),condition).whenMatchedUpdateAll(condition="s.event_version > t.event_version").whenNotMatchedInsertAll().execute()
        # Tombstones remain in state so late INSERT cannot resurrect deleted rows.
        spark.sql(f"CREATE OR REPLACE VIEW {catalog}.silver.{entity} AS SELECT * FROM {target} WHERE operation <> 'DELETE'")
        total+=source.count()
        spark.sql(f"DESCRIBE HISTORY {target} LIMIT 2").show(truncate=False)
    return total,None,0
audited("silver_cdc_merge",process)
