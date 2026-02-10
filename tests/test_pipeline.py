"""Tests for the core pipeline components."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.actions.hello_world_action import HelloWorldAction
from src.events.event_envelope import EventEnvelope
from src.events.event_registry import (
    ENTITY_CHANGE_EVENT_V1,
    METADATA_CHANGE_LOG_EVENT_V1,
    EntityChangeEvent,
    MetadataChangeLogEvent,
    event_registry,
)
from src.pipeline.pipeline_config import (
    ActionConfig,
    FailureMode,
    FilterConfig,
    PipelineConfig,
    PipelineOptions,
    SourceConfig,
)
from src.transforms.filter_transformer import FilterTransformer


# --- Event tests ---


class TestEntityChangeEvent:
    def test_roundtrip_json(self):
        event = EntityChangeEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.users,PROD)",
            category="TAG",
            operation="ADD",
            modifier="urn:li:tag:pii",
        )
        json_str = event.as_json()
        restored = EntityChangeEvent.from_json(json_str)
        assert restored.entity_type == "dataset"
        assert restored.category == "TAG"
        assert restored.operation == "ADD"
        assert restored.modifier == "urn:li:tag:pii"

    def test_as_dict(self):
        event = EntityChangeEvent(
            entity_type="dashboard",
            entity_urn="urn:li:dashboard:(looker,1)",
            category="OWNER",
            operation="ADD",
        )
        d = event.as_dict()
        assert d["entityType"] == "dashboard"
        assert d["category"] == "OWNER"


class TestMetadataChangeLogEvent:
    def test_roundtrip_json(self):
        event = MetadataChangeLogEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,db.table,PROD)",
            change_type="UPSERT",
            aspect_name="ownership",
            aspect={"owners": [{"owner": "urn:li:corpuser:jdoe"}]},
        )
        json_str = event.as_json()
        restored = MetadataChangeLogEvent.from_json(json_str)
        assert restored.entity_type == "dataset"
        assert restored.change_type == "UPSERT"
        assert restored.aspect_name == "ownership"
        assert restored.aspect["owners"][0]["owner"] == "urn:li:corpuser:jdoe"


class TestEventEnvelope:
    def test_roundtrip_json(self):
        event = EntityChangeEvent(
            entity_type="dataset",
            entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.users,PROD)",
            category="TAG",
            operation="ADD",
        )
        envelope = EventEnvelope(
            event_type=ENTITY_CHANGE_EVENT_V1,
            event=event,
            meta={"partition": 0, "offset": 42},
        )
        json_str = envelope.as_json()
        restored = EventEnvelope.from_json(json_str)
        assert restored.event_type == ENTITY_CHANGE_EVENT_V1
        assert restored.meta["partition"] == 0

    def test_event_registry_lookup(self):
        assert event_registry.get(ENTITY_CHANGE_EVENT_V1) is EntityChangeEvent
        assert event_registry.get(METADATA_CHANGE_LOG_EVENT_V1) is MetadataChangeLogEvent
        assert event_registry.get("nonexistent") is None


# --- Filter transformer tests ---


class TestFilterTransformer:
    def _make_entity_event(self, category: str = "TAG") -> EventEnvelope:
        return EventEnvelope(
            event_type=ENTITY_CHANGE_EVENT_V1,
            event=EntityChangeEvent(
                entity_type="dataset",
                entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)",
                category=category,
                operation="ADD",
            ),
            meta={},
        )

    def _make_mcl_event(self, aspect_name: str = "ownership") -> EventEnvelope:
        return EventEnvelope(
            event_type=METADATA_CHANGE_LOG_EVENT_V1,
            event=MetadataChangeLogEvent(
                entity_type="dataset",
                entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)",
                change_type="UPSERT",
                aspect_name=aspect_name,
            ),
            meta={},
        )

    def test_pass_matching_event_type(self):
        transformer = FilterTransformer.create({"event_type": ENTITY_CHANGE_EVENT_V1})
        result = transformer.transform(self._make_entity_event())
        assert result is not None

    def test_filter_non_matching_event_type(self):
        transformer = FilterTransformer.create({"event_type": METADATA_CHANGE_LOG_EVENT_V1})
        result = transformer.transform(self._make_entity_event())
        assert result is None

    def test_multi_type_any_match(self):
        transformer = FilterTransformer.create({
            "event_type": [ENTITY_CHANGE_EVENT_V1, METADATA_CHANGE_LOG_EVENT_V1],
        })
        assert transformer.transform(self._make_entity_event()) is not None
        assert transformer.transform(self._make_mcl_event()) is not None

    def test_body_filter_match(self):
        transformer = FilterTransformer.create({
            "event_type": ENTITY_CHANGE_EVENT_V1,
            "event": {"category": "TAG"},
        })
        assert transformer.transform(self._make_entity_event("TAG")) is not None

    def test_body_filter_no_match(self):
        transformer = FilterTransformer.create({
            "event_type": ENTITY_CHANGE_EVENT_V1,
            "event": {"category": "OWNER"},
        })
        assert transformer.transform(self._make_entity_event("TAG")) is None


# --- Config tests ---


class TestPipelineConfig:
    def test_from_dict_minimal(self):
        config = PipelineConfig.from_dict({
            "name": "test",
            "source": {"type": "kafka"},
            "action": {"type": "hello_world"},
        })
        assert config.name == "test"
        assert config.source.type == "kafka"
        assert config.action.type == "hello_world"
        assert config.enabled is True
        assert config.filter is None

    def test_from_dict_full(self):
        config = PipelineConfig.from_dict({
            "name": "full_test",
            "enabled": True,
            "source": {"type": "kafka", "config": {"connection": {"bootstrap": "broker:9092"}}},
            "filter": {"event_type": "EntityChangeEvent_v1", "event": {"category": "TAG"}},
            "action": {"type": "webhook", "config": {"url": "https://example.com"}},
            "options": {"retry_count": 3, "failure_mode": "THROW"},
        })
        assert config.name == "full_test"
        assert config.filter is not None
        assert config.filter.event_type == "EntityChangeEvent_v1"
        assert config.options.retry_count == 3
        assert config.options.failure_mode == FailureMode.THROW


# --- Action tests ---


class TestHelloWorldAction:
    def test_create_default(self):
        action = HelloWorldAction.create({})
        assert action.config.to_upper is False

    def test_act_prints_event(self, capsys):
        action = HelloWorldAction.create({})
        event = EventEnvelope(
            event_type=ENTITY_CHANGE_EVENT_V1,
            event=EntityChangeEvent(
                entity_type="dataset",
                entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.table,PROD)",
                category="TAG",
                operation="ADD",
            ),
            meta={},
        )
        action.act(event)
        captured = capsys.readouterr()
        assert "Hello World!" in captured.out
        assert "TAG" in captured.out


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
