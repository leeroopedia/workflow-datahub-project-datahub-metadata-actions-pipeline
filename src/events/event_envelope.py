"""EventEnvelope wraps a metadata event with type information and metadata."""

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Dict

from src.events.event import Event

logger = logging.getLogger(__name__)


@dataclass
class EventEnvelope:
    """
    Container for a metadata change event with its type and metadata.

    Attributes:
        event_type: Identifier for the event type (e.g., 'EntityChangeEvent_v1').
        event: The actual event object.
        meta: Arbitrary metadata about the event (e.g., Kafka partition/offset).
    """

    event_type: str
    event: Event
    meta: Dict[str, Any] = field(default_factory=dict)

    def as_json(self) -> str:
        """Serialize the envelope (type, event, meta) to a JSON string."""
        meta_json = "null"
        try:
            if self.meta is not None:
                meta_json = json.dumps(self.meta)
        except Exception:
            logger.warning(
                "Failed to serialize meta field to JSON. Ignoring it during serialization."
            )
        return (
            f'{{"event_type": "{self.event_type}", '
            f'"event": {self.event.as_json()}, '
            f'"meta": {meta_json}}}'
        )

    @classmethod
    def from_json(cls, json_str: str) -> "EventEnvelope":
        """Deserialize an EventEnvelope from a JSON string."""
        from src.events.event_registry import event_registry

        json_obj = json.loads(json_str)
        event_type = json_obj["event_type"]
        event_class = event_registry.get(event_type)
        if event_class is None:
            raise ValueError(f"Unknown event type: {event_type}")
        event = event_class.from_json(json.dumps(json_obj["event"]))
        meta = json_obj.get("meta", {})
        return EventEnvelope(event_type=event_type, event=event, meta=meta)
