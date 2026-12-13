# Databricks notebook source
# MAGIC %run ./00_common_audit_utils
# COMMAND ----------
def process():
    total=0
    assert raw_path
    for entity,contract in CONTRACTS.items():
        path=f"{raw_path.rstrip('/')}/{entity}.csv" if input_format=="csv" else f"{raw_path.rstrip('/')}/{entity}"
        reader=spark.read.format(input_format)
        if input_format=="csv": reader=reader.option("header",True).option("mode","FAILFAST")
        raw=reader.load(path)
        if set(raw.columns)!=set(contract): raise ValueError(f"Unexpected schema for {entity}")
        data=raw.select(*[F.col(c).cast("string").alias(c) for c in contract])
        data=data.withColumn("batch_id",F.lit(batch_id)).withColumn("source_file",F.lit(path)).withColumn("payload_hash",F.sha2(F.to_json(F.struct(*contract),options={"ignoreNullFields":"false"}),256)).withColumn("ingested_at",F.current_timestamp())
        total+=data.count()
        merge_insert_only(data.dropDuplicates(["batch_id","payload_hash"]),f"{catalog}.bronze.{entity}",["batch_id","payload_hash"])
    return total,None,0
audited("bronze_ingestion",process)
