"""Run in a Fabric notebook with the lab's pipeline_config.py loaded as `tables`.

Use an isolated, schema-enabled lakehouse and call run_regression(spark, tables).
Each invocation uses new schemas and checkpoint paths; no existing data is reset.
"""

import copy
import uuid

from arcflow import Controller
from pyspark.sql.types import BooleanType, TimestampType


def run_regression(spark, tables):
    run_id = "upgrade_" + uuid.uuid4().hex[:12]
    bronze, silver = run_id + "_bronze", run_id + "_silver"
    root = "Files/upgrade-validation/" + run_id
    timestamp = "2026-01-15T12:00:00Z"
    metadata = {
        "enqueuedTime": timestamp,
        "producer": "runtime-compatibility",
        "recordType": "shipment",
        "schemaVersion": "1.0",
    }
    fixtures = {
        "item": {
            "ItemId": "item-1", "SKU": "SKU-1", "Description": "Test item",
            "IsSDOFCertified": "true", "OrganizationId": 1, "GeneratedAt": timestamp,
        },
        "shipment": {
            "_meta": metadata,
            "data": [{
                "ShipmentId": "shipment-1", "OrderId": "order-1",
                "CustomerId": "customer-1", "OrderLineList": [1, 2],
                "ShipDate": timestamp, "CommittedDeliveryDate": timestamp,
                "GeneratedAt": timestamp, "DeclaredValue": 123.5,
                "IsFragile": True, "IsHazardous": False, "OrganizationId": 1,
            }],
        },
        "shipment_scan_event": {
            "_meta": metadata,
            "data": [{
                "EventId": "event-1", "ShipmentId": "shipment-1",
                "EventType": "Delivered", "EventTimestamp": timestamp,
                "GeneratedAt": timestamp, "OrganizationId": 1,
                "AdditionalData": {"review": "The package arrived on time."},
            }],
        },
        "order": {
            "OrderId": "order-1", "OrderNumber": "ORDER-1",
            "CustomerId": "customer-1", "OrderDate": "2026-01-15",
            "OrganizationId": 1, "GeneratedAt": timestamp,
            "OrderLines": [
                {"ItemId": "item-1", "LineNumber": 1, "Quantity": 2, "UnitPrice": 10.0},
                {"ItemId": "item-2", "LineNumber": 2, "Quantity": 3, "UnitPrice": 20.0},
            ],
        },
        "customer": {
            "CustomerId": "customer-1", "CustomerName": "Before update",
            "OrganizationId": 1, "GeneratedAt": timestamp,
            "DeliveryAddress": {
                "Address": "1 Test Street", "City": "Test City", "Country": "US",
                "Latitude": 40.0, "Longitude": -75.0, "State": "PA", "ZipCode": "19000",
            },
            "BillingAddress": {"Address": "2 Test Street", "City": "Billing City", "Country": "US", "State": "PA"},
        },
    }
    registry = {}
    for name, row in fixtures.items():
        flow = copy.deepcopy(tables[name])
        flow.source_uri = root + "/landing/" + name
        flow.trigger_mode = "availableNow"
        flow.clean_source = False
        flow.zones = {
            bronze: copy.deepcopy(flow.zones["bronze"]),
            silver: copy.deepcopy(flow.zones["silver"]),
        }
        registry[name] = flow
        frame = spark.createDataFrame([row], flow.schema)
        frame.coalesce(1).write.format(flow.format).mode("errorifexists").save(flow.source_uri)

    config = {
        "streaming_enabled": True,
        "checkpoint_uri": root + "/checkpoints",
        "archive_uri": root + "/archive",
        "landing_uri": root + "/landing",
        "event_driven_chaining": False,
        "autoset_spark_configs": False,
        "await_termination": False,
    }

    def run_stages():
        controller = Controller(spark=spark, config=config, table_registry=registry)
        try:
            for zone in (bronze, silver):
                queries = controller.run_zone_pipeline(zone)
                for query in queries:
                    if not query.awaitTermination(240):
                        raise TimeoutError("Fixture stream did not finish: " + query.name)
                    if query.exception() is not None:
                        raise RuntimeError(str(query.exception()))
        finally:
            controller.stop_all()

    def snapshot():
        result = {}
        for name in registry:
            frame = spark.table(f"`{silver}`.`{name}`")
            result[name] = {
                "schema": frame.schema.jsonValue(),
                "rows": sorted(frame.drop("_processing_timestamp").toJSON().collect()),
                "count": frame.count(),
            }
        return result

    run_stages()
    initial = snapshot()
    for name in registry:
        expected = 2 if name == "order" else 1
        assert initial[name]["count"] == expected, (name, initial[name])
        frame = spark.table(f"`{silver}`.`{name}`")
        assert isinstance(frame.schema["generated_at"].dataType, TimestampType), name
        assert isinstance(frame.schema["_processing_timestamp"].dataType, TimestampType), name
        assert frame.filter("_processing_timestamp IS NULL").count() == 0, name
        assert frame.select("organization_id").first()[0] == 1, name
    item = spark.table(f"`{silver}`.item")
    assert isinstance(item.schema["is_sdofcertified"].dataType, BooleanType)
    assert item.select("is_sdofcertified").first()[0] is True
    event = spark.table(f"`{silver}`.shipment_scan_event").first()
    assert event.delivery_review == "The package arrived on time."
    assert event.event_type == "Delivered"
    shipment = spark.table(f"`{silver}`.shipment")
    assert "_meta" not in shipment.columns and "data" not in shipment.columns
    assert shipment.select("declared_value").first()[0] == 123.5
    assert sorted(row.line_number for row in spark.table(f"`{silver}`.`order`").collect()) == [1, 2]
    customer = spark.table(f"`{silver}`.customer").first()
    assert customer.delivery_city == "Test City" and customer.billing_city == "Billing City"

    run_stages()
    assert snapshot() == initial, "Restarting existing checkpoints replayed or changed input"

    updated = dict(fixtures["customer"], CustomerName="After update")
    flow = registry["customer"]
    spark.createDataFrame([updated], flow.schema).coalesce(1).write.mode("append").parquet(flow.source_uri)
    run_stages()
    customer = spark.table(f"`{silver}`.customer")
    assert customer.count() == 1, "Keyed update appended a duplicate customer"
    assert customer.first().customer_name == "After update"
    assert spark.table(f"`{bronze}`.customer").count() == 2

    detail = spark.sql(f"DESCRIBE DETAIL `{silver}`.shipment_scan_event").first().asDict()
    return {
        "spark": spark.version,
        "schemas": {"bronze": bronze, "silver": silver},
        "initial": initial,
        "checkpoint_restart": "passed",
        "customer_upsert": "passed",
        "delta_protocol": {key: detail[key] for key in ("minReaderVersion", "minWriterVersion", "tableFeatures")},
    }
