"""
ArcFlow Spark Job Definition - Main Entry Point

This file is the entry point for Microsoft Fabric Spark Job Definition.

DEPLOYMENT INSTRUCTIONS:
========================

1. Build the wheel:
   $ uv build
   
2. In Fabric Workspace:
   - Go to Environment settings
   - Upload: dist/arcflow-0.1.8-py3-none-any.whl
   - Add to environment libraries
   
3. Create Spark Job Definition:
   - Main file: Upload this file (main.py)
   - Reference files: Upload pipeline_config.py, singleton_lock.py
   - Environment: Select environment with arcflow wheel
   - Reference Lakehouse: Select the Lakehouse where data should be written
   
4. Configure (in pipeline_config.py):
   - Define your tables
   - Define dimensions
   - Register DataFrame transformation functions with the `@register_zone_transfomer` decorator
   
5. Run the Spark Job Definition with --max-runtime-seconds 7200 for the lab.
   Omit the argument or use 0 for an unlimited run.

CONFIGURATION:
==============
- Edit pipeline_config.py to define tables and transformations
- All default paths are in arcflow.config.ArcFlowDefaults
- Override config below in get_pipeline_config() as needed

"""
from arcflow import Controller
from lakegen.generators.mcmillan_industrial_group import McMillanDataGen
import notebookutils
from pyspark.sql import SparkSession
from pipeline_config import tables
from singleton_lock import SingletonJobLock

import argparse
from contextlib import ExitStack
import logging
import math
import sys
import time

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler(sys.stdout)]
)

logger = logging.getLogger(__name__)


def parse_runtime_seconds(argv=None):
    parser = argparse.ArgumentParser(description="Stream lab data into Bronze and Silver.")
    parser.add_argument("--max-runtime-seconds", type=float, default=0,
                        help="Begin graceful shutdown after this many seconds (0: unlimited).")
    seconds = parser.parse_args(argv).max_runtime_seconds
    if not math.isfinite(seconds) or seconds < 0:
        parser.error("--max-runtime-seconds must be a finite, non-negative number")
    return seconds


def wait_until_deadline(streams, deadline):
    queries = streams.active
    while True:
        remaining = deadline - time.monotonic()
        # Spark waits in milliseconds. Even after startup exhausts the budget,
        # check once for failures Spark recorded while registering the queries.
        timeout = max(0.001, min(remaining, 86400)) if queries else 0.001
        if streams.awaitAnyTermination(timeout):
            streams.resetTerminated()
            active = []
            for query in queries:
                if query.isActive:
                    active.append(query)
                else:
                    # availableNow queries finish normally; surface any failure
                    # that raced with resetTerminated instead of discarding it.
                    query.awaitTermination()
            queries = active
        if not queries or time.monotonic() >= deadline:
            return


def stop_streams(controller):
    # ArcFlow logs individual stop errors and clears the query list. Retain
    # the handles so an active or failed stream cannot look like success.
    queries = list(controller.stream_manager.queries)
    controller.stop_all()
    for query in queries:
        if query.isActive:
            raise RuntimeError(f"Streaming query {query.name!r} did not stop")
        query.awaitTermination()


def run(max_runtime_seconds):
    deadline = time.monotonic() + max_runtime_seconds if max_runtime_seconds else None
    logger.info("Runtime limit: %s", f"{max_runtime_seconds:g} seconds" if deadline is not None else "unlimited")
    spark = (SparkSession
          .builder
          .appName("sjdsampleapp") 
          .config('spark.databricks.delta.autoCompact.enabled', True)
          .config('spark.microsoft.delta.targetFileSize.adaptive.enabled', True)
          .config('spark.microsoft.delta.optimize.fileLevelTarget.enabled', True)
          .config('spark.microsoft.delta.snapshot.driverMode.enabled', True)
          .config('spark.databricks.delta.properties.defaults.enableDeletionVectors', True)
          .config('spark.databricks.delta.optimizeWrite.enabled', True) # OW enabled since it's streaming micro batches
          .config('spark.native.enabled', True)
          .getOrCreate())
    
    with ExitStack() as cleanup:
        cleanup.callback(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")

        default_workspace_id = notebookutils.runtime.context['currentWorkspaceId']
        default_lakehouse_id = notebookutils.runtime.context['defaultLakehouseId']
        onelake_endpoint = spark.sparkContext._jsc.hadoopConfiguration().get("trident.onelake.endpoint").split('//')[1]
        lakehouse_uri = f"abfss://{default_workspace_id}@{onelake_endpoint}/{default_lakehouse_id}"
        lock_path = f"{lakehouse_uri}/Files/.locks/stream_bronze_and_silver.lock"
        job_lock = SingletonJobLock(lock_path=lock_path)
        if not job_lock.acquire():
            logger.error(
                "Could not acquire the job lock at %s. If the file remains, remove it manually "
                "only after confirming the previous run has stopped.", lock_path,
            )
            sys.exit(1)
        cleanup.callback(job_lock.release)

        config = {
            'streaming_enabled': True,
            'checkpoint_uri': "Files/checkpoints",
            'archive_uri': "Files/archive",
            'landing_uri': "Files/landing",
            'trigger_interval': '1 seconds', # default if not set at table level
            'event_driven_chaining': False,
            'autoset_spark_configs': False,
            'await_termination': deadline is None,
        }
        controller = Controller(spark=spark, config=config, table_registry=tables)
        cleanup.callback(stop_streams, controller)

        if deadline is None or time.monotonic() < deadline:
            logger.info("Starting LakeGen: McMillanDataGen")
            data_gen = McMillanDataGen(
                target_folder_uri=f"{lakehouse_uri}/Files/landing/",
                output_type_map={
                    "shipment": "json",
                    "shipment_scan_event": "json",
                    "route": "parquet",
                    "servicelevel": "parquet",
                    "facility": "parquet",
                    "exceptiontype": "parquet",
                    "item": "parquet",
                    "customer": "parquet",
                    "order": "parquet",
                },
                max_events_per_second=10000,
                concurrenct_threads=1
            )
            cleanup.callback(data_gen.stop, timeout=None)
            data_gen.start(verbose=False)

        if deadline is None or time.monotonic() < deadline:
            logger.info("Starting full ELT pipeline...")
            controller.run_full_pipeline(zones=['bronze', 'silver'])
            if deadline is not None:
                wait_until_deadline(spark.streams, deadline)

        if deadline is not None and time.monotonic() >= deadline:
            logger.info("Runtime limit reached; stopping the producer and streams.")


if __name__ == "__main__":
    run(parse_runtime_seconds())