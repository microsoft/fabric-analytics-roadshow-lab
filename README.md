<img src="https://github.com/microsoft/fabric-analytics-roadshow-lab/blob/main/assets/images/spark/analytics.png?raw=true"
     width="80"
     align="left"
     style="margin-right:0px; padding-top:20px;" />

<h1 style="border-bottom: none; padding-bottom: 0; margin-bottom: 0;">
  Fabric Analytics Roadshow Lab
</h1>

A hands-on workshop that builds a streaming lakehouse and dimensional warehouse for the fictitious _McMillan Industrial Group_ using Microsoft Fabric. You will trigger a production-style Spark pipeline, explore streaming data as it lands in the lakehouse, shape it into a gold warehouse model with T-SQL, and then build an agent to explore the data.

## Agenda (approx.)
> [!IMPORTANT]
>
> | Start–End | Duration | Focus |
> | --- | --- | --- |
> | 00:00–00:15 | 15m | Kickoff, goals, lab installation |
> | 00:15–01:15 | 60m | Module 1: Processing streaming data with Fabric Spark |
> | 01:15–01:30 | 15m | Break |
> | 01:30–02:30 | 60m | Module 2: Building a dimensional model with Fabric Data Warehouse |
> | 02:30–02:45 | 15m | Break |
> | 02:45–03:15 | 30m | Module 3: Creating a data agent |
> | 03:15–04:00 | 45m | Wrap-up and Q&A |

## Install the Lab in Fabric (Notebook, 2 cells)
**Step 1: Create a Fabric Notebook**

In your Fabric workspace, create a new Notebook (PySpark or Python runtime).

**Step 2: Run installer**

Copy, paste, and the run the below in a Notebook cell.

```python
%pip install fabric-jumpstart --quiet
```

```python
import fabric_jumpstart
fabric_jumpstart.install('analytics-roadshow-lab')
```

> [!NOTE]
>
> It will take approximately 8 minutes to install all lab content into your workspace. You will see a success message once done.

## Spark runtime and libraries

The lab uses **Fabric Runtime 2.0** (Spark 4.1, Delta Lake 4.2, Python 3.13) with the Native Execution Engine enabled. The `stream_bronze_and_silver` Spark job uses the installed `streaming_env` environment. Keep `1_process_data` on **Workspace default**, without attaching `streaming_env`, so the notebook can use starter pools. Configure the workspace default runtime as 2.0 before running the notebook.

The environment bundles these libraries:

| Library | Version | Reason |
| --- | --- | --- |
| ArcFlow | 0.1.8 | Supports Spark and Delta versions `>=3.5,<5` and `>=3.2,<5`, respectively. The previous 0.1.2 wheel restricted Spark to `<3.6` and Delta to `<3.3`. |
| LakeGen | 0.1.9 | Retained to preserve the lab's generator APIs and data contracts. |

ArcFlow was built from [upstream commit `f3f3f72c692ce174b30115bd334798dd48865c5f`](https://github.com/mwc360/ArcFlow/commit/f3f3f72c692ce174b30115bd334798dd48865c5f) using `python -m pip wheel --no-deps .`. The bundled `arcflow-0.1.8-py3-none-any.whl` has SHA-256:

```text
c350c03affe01f8fa61da1e45d12b7f172dcd001c0d3d08a9dec3a6932301094
```

`--no-deps` applies only to building the wheel; Fabric must still resolve and publish its dependencies. Do not install replacement `pyspark` or `delta-spark` packages over Fabric's runtime. The job explicitly disables ArcFlow's new automatic Spark configuration and event-driven chaining defaults to retain the lab's existing continuous-stream behavior.

**Upgrading an existing installation:** Stop the streaming job and notebook sessions. In `streaming_env`, select Runtime 2.0, remove the ArcFlow 0.1.2 wheel, upload the bundled 0.1.8 wheel, and retain LakeGen 0.1.9. Save and **Publish**, wait for library publication to succeed, and confirm the Spark job is attached to this environment. Set `1_process_data` back to **Workspace default** and configure the workspace default runtime as 2.0 before restarting it. An environment can show successfully published settings while its libraries are still pending; verify the library publish status too.

Validate existing data and checkpoints in an isolated copy before upgrading an active lab. Do not delete checkpoints to work around an upgrade failure or enable new Delta 4-only table features: the same tables must remain readable by the SQL endpoint and warehouse. Keep a compatible data/checkpoint backup if rollback is required.

### Compatibility regression

Use an isolated, schema-enabled Fabric lakehouse and a separate validation notebook attached to the published `streaming_env` environment for this test only; keep the lab's `1_process_data` notebook on **Workspace default**. Run the contents of `workspace\analytics-roadshow-lab\stream_bronze_and_silver.SparkJobDefinition\Libs\pipeline_config.py`, followed by `tests\runtime_compatibility.py`, then:

```python
results = run_regression(spark, tables)
print(results["checkpoint_restart"], results["customer_upsert"])
```

The harness processes fixed Parquet and nested JSON fixtures through the real ArcFlow pipeline. It checks schemas, business values, timestamp/boolean conversion, keyed updates, and restarting unchanged checkpoints without replay. Each invocation creates uniquely named schemas and paths; it does not reset existing tables or checkpoints. For a Runtime 1.3 comparison, run the same harness in a separate environment with the original ArcFlow 0.1.2 and LakeGen 0.1.9 wheels, then compare the returned `initial` schemas and rows.

## What You Will Build
- **Landing → Bronze → Silver**: Structured Streaming pipelines that ingest JSON/Parquet files, add audit metadata, and flatten nested shipment payloads.
- **Gold (Warehouse)**: Dimensional model with schemas `dim` and `fact`, type 1/2-ready dimensions, and fact tables for orders and shipments, loaded via stored procedures and incremental watermarks.
- **Data Pipeline** (optional): Refresh your gold model via calling stored procedures orchestrated via a Data Factory Pipeline.
- **Data Agent**: An agent that can answer questions over the warehouse with curated context and few-shots.

## Scenario
McMillan Industrial Group manufactures and distributes industrial equipment. The lab data simulates customers, orders, items, shipments, and scan events generated continuously by field devices and warehouse systems. You will turn this streaming raw data into analytics-ready gold tables.

## Lab Flow
1) **Start the streaming job** to generate synthetic data and hydrate Landing/Bronze/Silver.
2) **Explore data in Spark**: preview landing files, flatten nested shipment JSON, and observe exactly-once incremental processing.
3) **Model in the warehouse**: create schemas and tables, load with MERGE-based stored procedures driven by an `etl_tracking` watermark table, and verify row counts.
3) **Orchestrate**: run a pipeline and monitor for completion.
4) **Build an agent**: create a Data Agent to provide powerful context and quickly answer questions about your data.

## Skills Practiced
- Streaming ingestion with Spark Structured Streaming and Delta Lake on Fabric.
- Medallion architecture design (Landing, Bronze, Silver, Gold).
- Dimensional modeling with surrogate keys and SCD-ready dimensions.
- Incremental ETL using MERGE and watermarking.
- Data Agent creation and tuning.
