#!/usr/bin/env python3
"""
Run a demonstration of the Actions pipeline using sample events.

This script creates a simple pipeline with sample events (no Kafka required)
to demonstrate the event filtering and action execution flow.

Usage:
    python scripts/demo.py
    python scripts/demo.py --config config/examples/hello_world.yaml
"""

import argparse
import logging
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.actions.hello_world_action import HelloWorldAction
from src.events.event_envelope import EventEnvelope
from src.events.event_registry import (
    ENTITY_CHANGE_EVENT_V1,
    METADATA_CHANGE_LOG_EVENT_V1,
    EntityChangeEvent,
    MetadataChangeLogEvent,
)
from src.pipeline.pipeline import Pipeline
from src.sources.kafka_event_source import KafkaEventSource
from src.transforms.filter_transformer import FilterTransformer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# Sample events for demonstration
SAMPLE_EVENTS = [
    EventEnvelope(
        event_type=ENTITY_CHANGE_EVENT_V1,
        event=EntityChangeEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.users,PROD)",
            category="TAG",
            operation="ADD",
            modifier="urn:li:tag:pii",
        ),
        meta={"source": "demo"},
    ),
    EventEnvelope(
        event_type=METADATA_CHANGE_LOG_EVENT_V1,
        event=MetadataChangeLogEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,warehouse.analytics.revenue,PROD)",
            change_type="UPSERT",
            aspect_name="ownership",
            aspect={
                "owners": [
                    {"owner": "urn:li:corpuser:jdoe", "type": "DATAOWNER"}
                ]
            },
        ),
        meta={"source": "demo"},
    ),
    EventEnvelope(
        event_type=ENTITY_CHANGE_EVENT_V1,
        event=EntityChangeEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:bigquery,project.dataset.table,PROD)",
            category="DEPRECATION",
            operation="MODIFY",
            modifier="deprecated",
        ),
        meta={"source": "demo"},
    ),
    EventEnvelope(
        event_type=ENTITY_CHANGE_EVENT_V1,
        event=EntityChangeEvent(
            entity_type="dashboard",
            entity_urn="urn:li:dashboard:(looker,dashboards.1)",
            category="OWNER",
            operation="ADD",
            modifier="urn:li:corpuser:alice",
        ),
        meta={"source": "demo"},
    ),
]


def run_demo_no_filter() -> None:
    """Run all sample events through a HelloWorld action without filtering."""
    print("\n" + "=" * 60)
    print("Demo 1: Process ALL events (no filter)")
    print("=" * 60 + "\n")

    action = HelloWorldAction.create({})

    for event in SAMPLE_EVENTS:
        print(f"--- Processing event: {event.event_type} ---")
        action.act(event)
        print()


def run_demo_with_filter() -> None:
    """Run sample events through a filter that only passes TAG events."""
    print("\n" + "=" * 60)
    print("Demo 2: Filter for TAG category events only")
    print("=" * 60 + "\n")

    filter_transformer = FilterTransformer.create({
        "event_type": ENTITY_CHANGE_EVENT_V1,
        "event": {"category": "TAG"},
    })
    action = HelloWorldAction.create({})

    passed = 0
    filtered = 0
    for event in SAMPLE_EVENTS:
        result = filter_transformer.transform(event)
        if result is not None:
            print(f"[PASS] {event.event_type} - {event.event.as_dict().get('category', 'N/A')}")
            action.act(result)
            passed += 1
        else:
            print(f"[FILTERED] {event.event_type} - {event.event.as_dict().get('category', 'N/A')}")
            filtered += 1
        print()

    print(f"Results: {passed} passed, {filtered} filtered out of {len(SAMPLE_EVENTS)} total")


def run_demo_multi_type_filter() -> None:
    """Demonstrate filtering with multiple event types."""
    print("\n" + "=" * 60)
    print("Demo 3: Accept multiple event types")
    print("=" * 60 + "\n")

    filter_transformer = FilterTransformer.create({
        "event_type": [ENTITY_CHANGE_EVENT_V1, METADATA_CHANGE_LOG_EVENT_V1],
    })
    action = HelloWorldAction.create({"to_upper": True})

    for event in SAMPLE_EVENTS:
        result = filter_transformer.transform(event)
        if result is not None:
            print(f"[PASS] {event.event_type}")
            action.act(result)
        else:
            print(f"[FILTERED] {event.event_type}")
        print()


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--demo",
        type=int,
        choices=[1, 2, 3],
        help="Run a specific demo (1=no filter, 2=TAG filter, 3=multi-type).",
    )
    args = parser.parse_args()

    print("DataHub Metadata Actions Pipeline - Demo")
    print("=" * 60)

    if args.demo == 1:
        run_demo_no_filter()
    elif args.demo == 2:
        run_demo_with_filter()
    elif args.demo == 3:
        run_demo_multi_type_filter()
    else:
        run_demo_no_filter()
        run_demo_with_filter()
        run_demo_multi_type_filter()

    print("\nDemo completed.")


if __name__ == "__main__":
    main()
