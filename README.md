# End-to-End Azure Databricks Medallion Lakehouse

An independent cloud data engineering portfolio implementation for retail analytics. It connects SQL Server event feeds, Azure Data Factory (ADF), ADLS Gen2 and Azure Databricks using Bronze, Silver and Gold layers. The repository includes a synthetic-data route that can be run without SQL Server or ADF, plus a documented cloud integration design.

![Architecture](architecture/architecture_diagram.png)

## Business objective
Maintain trustworthy order-level revenue and historical customer geography while supporting incremental changes, replay, and operational troubleshooting.

## Technology stack
SQL Server, ADF, ADLS Gen2, Azure Databricks, PySpark, Delta Lake, Unity Catalog, Lakeflow Jobs, SQL.

## Design highlights
- ADF bounded watermark extraction from an append-only demonstration event feed; transactional raw-batch registration and source watermark advancement.
- Bronze preserves contract values and ingestion metadata; exact payloads are deduplicated within each batch.
- Silver validates schemas, quarantines invalid events and applies version-aware Delta MERGE. Durable event history and tombstones prevent stale changes from resurrecting deleted records.
- Gold reconstructs SCD Type 2 customer history with stable version-derived surrogate keys and half-open date ranges. Facts resolve the customer version effective on the order date.
- Daily and monthly aggregations use decimal revenue and order-line grain. Final validation reconciles Silver and Gold totals.
- ADF coordinates cross-system work; the Databricks Job runs dependent notebooks. Audit logs track attempts and failures.

![Star schema](architecture/star_schema.png)

![Workflow](architecture/workflow_diagram.png)

## Quick start: synthetic data
See [deployment guide](docs/deployment.md). Import notebooks into one workspace directory, upload both sample batch folders to a Unity Catalog volume, and run notebooks 01–05 in sequence for batch_001 then batch_002. Set the same batch ID and raw path on every task. Replay batch_002 to test idempotency; run notebook 06 for fixture acceptance. Expected final revenue is 100.00, with two order lines and historical customer attribution to Toronto and Whitby.

## Cloud integration
SQL scripts create demonstration event feeds and a watermark control procedure. The ADF JSON is an explicitly non-deployable configuration blueprint: recreate or export the actual ADF resources using the deployment guide. The Jobs API JSON is a configurable example requiring real workspace paths and compute. No cloud resources or credentials are embedded.

## Repository map
- `notebooks/`: common utilities, Bronze, Silver validation, CDC, Gold, final checks.
- `sql/`: source contracts, sample events, watermark and monitoring scripts.
- `adf/`, `workflows/`, `config/`: integration configuration examples.
- `data/`: synthetic two-batch fixture.
- `architecture/`: diagrams; `docs/`: design, deployment, tests, recovery and interview preparation.

## Verification status
This is a reconstructed reference implementation, not a verified export of a live Azure deployment. Python syntax and offline fixture checks are performed during packaging. Databricks execution, ADF integration, permissions, failure recovery and optimization benchmarks remain unverified until run in a configured workspace. See [test report](docs/test_results.md).

## Limitations
The append-only event feed simulates CDC; native SQL Server CDC requires a separate LSN-based extractor and retention strategy. Timestamp extraction assumes committed, monotonically visible source events; production requires a consistent capture boundary. Bronze preserves logical payloads rather than byte-identical files. Gold uses rebuildable snapshots, not atomic multi-table publishing or incremental SCD2 MERGE; stop downstream consumers until validation succeeds. One customer effective date per version is supported, with non-increasing dates rejected. Product deletion with existing facts requires a business policy; missing product references fail validation. Single-writer execution is assumed. Native job monitoring is required for hard crashes where audit logging cannot execute.
