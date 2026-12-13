# Databricks notebook source
import re
from datetime import datetime, timezone
from uuid import uuid4
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable
for k,v in {"catalog":"dev_lakehouse","batch_id":"","raw_path":"","input_format":"csv","run_id":"manual","adf_run_id":"manual","fail_on_reject":"true"}.items():
    dbutils.widgets.text(k,v)
catalog=dbutils.widgets.get("catalog")
batch_id=dbutils.widgets.get("batch_id")
raw_path=dbutils.widgets.get("raw_path")
input_format=dbutils.widgets.get("input_format")
run_id=dbutils.widgets.get("run_id")
adf_run_id=dbutils.widgets.get("adf_run_id")
assert re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*",catalog) and batch_id
assert input_format in ("csv","parquet")
for layer in ("bronze","silver","gold","audit"):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{layer}")
audit=f"{catalog}.audit.pipeline_run_log"
spark.sql(f"CREATE TABLE IF NOT EXISTS {audit} (run_id STRING, batch_id STRING, adf_run_id STRING, task_name STRING, attempt_id STRING, start_time TIMESTAMP, end_time TIMESTAMP, source_count BIGINT, target_count BIGINT, rejected_count BIGINT, status STRING, error_message STRING, logged_at TIMESTAMP) USING DELTA")
CONTRACTS={"customers": {"customer_id":"bigint","city":"string","region":"string","operation":"string","event_version":"bigint","effective_date":"date"},"products":{"product_id":"bigint","product_name":"string","operation":"string","event_version":"bigint"},"orders":{"order_id":"bigint","order_line_id":"bigint","customer_id":"bigint","product_id":"bigint","order_date":"date","quantity":"int","unit_price":"decimal(12,2)","operation":"string","event_version":"bigint"}}
KEYS={"customers":["customer_id"],"products":["product_id"],"orders":["order_id","order_line_id"]}
def log(task,attempt,start,status,counts=(None,None,None),error=None):
    now=datetime.now(timezone.utc)
    schema=spark.table(audit).schema
    spark.createDataFrame([(run_id,batch_id,adf_run_id,task,attempt,start,None if status=="RUNNING" else now,*counts,status,error,now)],schema).write.mode("append").saveAsTable(audit)
def audited(task,fn):
    attempt=str(uuid4()); start=datetime.now(timezone.utc)
    log(task,attempt,start,"RUNNING")
    try:
        counts=fn(); log(task,attempt,start,"SUCCESS",counts)
    except Exception as e:
        try: log(task,attempt,start,"FAILED",error=type(e).__name__)
        except Exception: print("Audit write failed; consult native job history")
        raise

def merge_insert_only(df,table,keys):
    if not spark.catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)
    condition=" AND ".join(f"t.{k} = s.{k}" for k in keys)
    DeltaTable.forName(spark,table).alias("t").merge(df.alias("s"),condition).whenNotMatchedInsertAll().execute()
