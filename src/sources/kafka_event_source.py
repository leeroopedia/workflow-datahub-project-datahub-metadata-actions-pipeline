"""Kafka-based event source that consumes metadata change events from DataHub Kafka topics."""

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, Generator, Iterable, List, Optional

from src.events.event_envelope import EventEnvelope
from src.events.event_registry import (
    ENTITY_CHANGE_EVENT_V1,
    METADATA_CHANGE_LOG_EVENT_V1,
    EntityChangeEvent,
    MetadataChangeLogEvent,
    event_registry,
)
from src.sources.event_source import EventSource

logger = logging.getLogger(__name__)

# Default Kafka topics for DataHub metadata events
DEFAULT_MCL_VERSIONED_TOPIC = "MetadataChangeLog_Versioned_v1"
DEFAULT_MCL_TIMESERIES_TOPIC = "MetadataChangeLog_Timeseries_v1"
DEFAULT_PLATFORM_EVENT_TOPIC = "PlatformEvent_v1"

DEFAULT_CONSUMER_GROUP = "datahub-actions"
DEFAULT_POLL_TIMEOUT = 5.0


@dataclass
class KafkaEventSourceConfig:
    """
    Configuration for the Kafka event source.

    Attributes:
        connection: Kafka connection settings.
        topic_routes: Mapping of logical topic names to actual Kafka topic names.
        consumer_group: Kafka consumer group ID. Defaults to pipeline name.
    """

    connection: Dict[str, Any] = field(default_factory=lambda: {
        "bootstrap": "localhost:9092",
        "schema_registry_url": "http://localhost:8081",
    })
    topic_routes: Dict[str, str] = field(default_factory=lambda: {
        "mcl_versioned": DEFAULT_MCL_VERSIONED_TOPIC,
        "mcl_timeseries": DEFAULT_MCL_TIMESERIES_TOPIC,
        "platform_event": DEFAULT_PLATFORM_EVENT_TOPIC,
    })
    consumer_group: Optional[str] = None
    poll_timeout_seconds: float = DEFAULT_POLL_TIMEOUT

    @classmethod
    def from_dict(cls, config: Dict[str, Any]) -> "KafkaEventSourceConfig":
        """Create a KafkaEventSourceConfig from a dictionary."""
        return cls(
            connection=config.get("connection", {
                "bootstrap": "localhost:9092",
                "schema_registry_url": "http://localhost:8081",
            }),
            topic_routes=config.get("topic_routes", {
                "mcl_versioned": DEFAULT_MCL_VERSIONED_TOPIC,
                "mcl_timeseries": DEFAULT_MCL_TIMESERIES_TOPIC,
                "platform_event": DEFAULT_PLATFORM_EVENT_TOPIC,
            }),
            consumer_group=config.get("consumer_group"),
            poll_timeout_seconds=config.get("poll_timeout_seconds", DEFAULT_POLL_TIMEOUT),
        )


class KafkaEventSource(EventSource):
    """
    Event source that consumes metadata change events from DataHub Kafka topics.

    Subscribes to MetadataChangeLog and PlatformEvent topics and deserializes
    incoming messages into EventEnvelope objects for the pipeline to process.

    In production, this uses confluent_kafka's DeserializingConsumer with Avro
    schema registry. This implementation provides a reference architecture that
    can work with plain JSON messages for demonstration purposes.

    Topics consumed:
        - MetadataChangeLog_Versioned_v1: Versioned aspect changes
        - MetadataChangeLog_Timeseries_v1: Timeseries aspect changes
        - PlatformEvent_v1: Platform-level events (EntityChangeEvent, etc.)
    """

    def __init__(self, config: KafkaEventSourceConfig) -> None:
        self.config = config
        self._consumer: Any = None
        self._closed = False

    @classmethod
    def create(cls, config_dict: dict) -> "KafkaEventSource":
        config = KafkaEventSourceConfig.from_dict(config_dict or {})
        return cls(config)

    def _init_consumer(self) -> None:
        """
        Initialize the Kafka consumer.

        In production, this creates a confluent_kafka.DeserializingConsumer
        with Avro deserialization via the Schema Registry. For this reference
        implementation, we use a lightweight consumer or a mock.
        """
        try:
            from confluent_kafka import Consumer

            bootstrap = self.config.connection.get("bootstrap", "localhost:9092")
            group_id = self.config.consumer_group or DEFAULT_CONSUMER_GROUP

            self._consumer = Consumer({
                "bootstrap.servers": bootstrap,
                "group.id": group_id,
                "auto.offset.reset": "latest",
                "enable.auto.commit": False,
            })

            topics = list(self.config.topic_routes.values())
            self._consumer.subscribe(topics)
            logger.info(
                "Kafka consumer initialized. Subscribed to topics: %s", topics
            )

        except ImportError:
            logger.warning(
                "confluent_kafka not installed. "
                "Install with: pip install confluent-kafka. "
                "Using mock consumer for demonstration."
            )
            self._consumer = None

    def events(self) -> Iterable[EventEnvelope]:
        """
        Yield EventEnvelopes from Kafka messages.

        Continuously polls the Kafka topics and deserializes messages into
        the appropriate event types based on the source topic.
        """
        self._init_consumer()

        if self._consumer is None:
            logger.info(
                "No Kafka consumer available. "
                "Yielding sample events for demonstration."
            )
            yield from self._generate_sample_events()
            return

        logger.info("Starting Kafka event consumption loop...")
        while not self._closed:
            try:
                msg = self._consumer.poll(timeout=self.config.poll_timeout_seconds)
                if msg is None:
                    continue
                if msg.error():
                    logger.error("Kafka consumer error: %s", msg.error())
                    continue

                envelope = self._deserialize_message(msg)
                if envelope is not None:
                    yield envelope

            except Exception:
                logger.exception("Error polling Kafka consumer")

    def _deserialize_message(self, msg: Any) -> Optional[EventEnvelope]:
        """Deserialize a Kafka message into an EventEnvelope."""
        try:
            topic = msg.topic()
            value = msg.value()

            if isinstance(value, bytes):
                value = json.loads(value.decode("utf-8"))
            elif isinstance(value, str):
                value = json.loads(value)

            meta = {
                "topic": topic,
                "partition": msg.partition(),
                "offset": msg.offset(),
            }

            # Route based on topic
            platform_event_topic = self.config.topic_routes.get(
                "platform_event", DEFAULT_PLATFORM_EVENT_TOPIC
            )
            if topic == platform_event_topic:
                event = EntityChangeEvent.from_json(json.dumps(value))
                return EventEnvelope(
                    event_type=ENTITY_CHANGE_EVENT_V1,
                    event=event,
                    meta=meta,
                )
            else:
                event = MetadataChangeLogEvent.from_json(json.dumps(value))
                return EventEnvelope(
                    event_type=METADATA_CHANGE_LOG_EVENT_V1,
                    event=event,
                    meta=meta,
                )

        except Exception:
            logger.exception("Failed to deserialize Kafka message")
            return None

    def _generate_sample_events(self) -> Generator[EventEnvelope, None, None]:
        """Generate sample events for demonstration when Kafka is not available."""
        sample_events = [
            EventEnvelope(
                event_type=ENTITY_CHANGE_EVENT_V1,
                event=EntityChangeEvent(
                    entity_type="dataset",
                    entity_urn="urn:li:dataset:(urn:li:dataPlatform:mysql,db.users,PROD)",
                    category="TAG",
                    operation="ADD",
                    modifier="urn:li:tag:pii",
                ),
                meta={"source": "sample"},
            ),
            EventEnvelope(
                event_type=METADATA_CHANGE_LOG_EVENT_V1,
                event=MetadataChangeLogEvent(
                    entity_type="dataset",
                    entity_urn="urn:li:dataset:(urn:li:dataPlatform:snowflake,warehouse.analytics.revenue,PROD)",
                    change_type="UPSERT",
                    aspect_name="ownership",
                    aspect={"owners": [{"owner": "urn:li:corpuser:jdoe", "type": "DATAOWNER"}]},
                ),
                meta={"source": "sample"},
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
                meta={"source": "sample"},
            ),
        ]
        for event in sample_events:
            yield event

    def ack(self, event: EventEnvelope, processed: bool = True) -> None:
        """Commit the Kafka offset for the acknowledged event."""
        if self._consumer is not None and processed:
            try:
                self._consumer.commit(asynchronous=False)
            except Exception:
                logger.exception("Failed to commit Kafka offset")

    def close(self) -> None:
        """Close the Kafka consumer."""
        self._closed = True
        if self._consumer is not None:
            try:
                self._consumer.close()
            except Exception:
                logger.exception("Error closing Kafka consumer")
            self._consumer = None
