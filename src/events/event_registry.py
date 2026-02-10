"""Event type registry and concrete event implementations."""

import json
from typing import Any, Dict, Optional, Type

from src.events.event import Event

# Standard event type identifiers
ENTITY_CHANGE_EVENT_V1 = "EntityChangeEvent_v1"
METADATA_CHANGE_LOG_EVENT_V1 = "MetadataChangeLogEvent_v1"


class EntityChangeEvent(Event):
    """
    Represents an entity-level change in DataHub.

    Entity change events are high-level notifications about metadata operations
    such as tag additions, ownership changes, deprecations, etc.

    Attributes:
        entity_type: The type of entity (e.g., 'dataset', 'dashboard').
        entity_urn: The URN of the affected entity.
        category: The change category (e.g., 'TAG', 'OWNER', 'GLOSSARY_TERM').
        operation: The operation performed (e.g., 'ADD', 'REMOVE').
        modifier: Additional context about the change.
        parameters: Arbitrary parameters associated with the change.
        audit_stamp: Audit information (actor, timestamp).
    """

    def __init__(
        self,
        entity_type: str,
        entity_urn: str,
        category: str,
        operation: str,
        modifier: Optional[str] = None,
        parameters: Optional[Dict[str, Any]] = None,
        audit_stamp: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.entity_type = entity_type
        self.entity_urn = entity_urn
        self.category = category
        self.operation = operation
        self.modifier = modifier
        self.parameters = parameters or {}
        self.audit_stamp = audit_stamp or {}

    def as_json(self) -> str:
        return json.dumps(self.as_dict())

    def as_dict(self) -> Dict[str, Any]:
        return {
            "entityType": self.entity_type,
            "entityUrn": self.entity_urn,
            "category": self.category,
            "operation": self.operation,
            "modifier": self.modifier,
            "parameters": self.parameters,
            "auditStamp": self.audit_stamp,
        }

    @classmethod
    def from_json(cls, json_str: str) -> "EntityChangeEvent":
        data = json.loads(json_str)
        return cls(
            entity_type=data.get("entityType", ""),
            entity_urn=data.get("entityUrn", ""),
            category=data.get("category", ""),
            operation=data.get("operation", ""),
            modifier=data.get("modifier"),
            parameters=data.get("parameters", {}),
            audit_stamp=data.get("auditStamp", {}),
        )


class MetadataChangeLogEvent(Event):
    """
    Represents a raw metadata change log (MCL) event from DataHub.

    MCL events contain low-level details about aspect-level changes to entities,
    including the previous and new aspect values.

    Attributes:
        entity_type: The type of entity.
        entity_urn: The URN of the affected entity.
        change_type: The type of change (UPSERT, DELETE, etc.).
        aspect_name: The name of the changed aspect.
        aspect: The new aspect value (as dict).
        previous_aspect: The previous aspect value (as dict), if available.
        system_metadata: System metadata associated with the change.
    """

    def __init__(
        self,
        entity_type: str,
        entity_urn: str,
        change_type: str,
        aspect_name: str,
        aspect: Optional[Dict[str, Any]] = None,
        previous_aspect: Optional[Dict[str, Any]] = None,
        system_metadata: Optional[Dict[str, Any]] = None,
    ) -> None:
        self.entity_type = entity_type
        self.entity_urn = entity_urn
        self.change_type = change_type
        self.aspect_name = aspect_name
        self.aspect = aspect
        self.previous_aspect = previous_aspect
        self.system_metadata = system_metadata

    def as_json(self) -> str:
        return json.dumps(self.as_dict())

    def as_dict(self) -> Dict[str, Any]:
        return {
            "entityType": self.entity_type,
            "entityUrn": self.entity_urn,
            "changeType": self.change_type,
            "aspectName": self.aspect_name,
            "aspect": self.aspect,
            "previousAspect": self.previous_aspect,
            "systemMetadata": self.system_metadata,
        }

    @classmethod
    def from_json(cls, json_str: str) -> "MetadataChangeLogEvent":
        data = json.loads(json_str)
        return cls(
            entity_type=data.get("entityType", ""),
            entity_urn=data.get("entityUrn", ""),
            change_type=data.get("changeType", ""),
            aspect_name=data.get("aspectName", ""),
            aspect=data.get("aspect"),
            previous_aspect=data.get("previousAspect"),
            system_metadata=data.get("systemMetadata"),
        )


class EventRegistry:
    """Registry mapping event type names to their concrete Event classes."""

    def __init__(self) -> None:
        self._registry: Dict[str, Type[Event]] = {}

    def register(self, event_type: str, event_class: Type[Event]) -> None:
        """Register an event type with its class."""
        self._registry[event_type] = event_class

    def get(self, event_type: str) -> Optional[Type[Event]]:
        """Look up the event class for a given type name."""
        return self._registry.get(event_type)

    def list_types(self) -> list:
        """Return all registered event type names."""
        return list(self._registry.keys())


# Global event registry with standard event types pre-registered
event_registry = EventRegistry()
event_registry.register(ENTITY_CHANGE_EVENT_V1, EntityChangeEvent)
event_registry.register(METADATA_CHANGE_LOG_EVENT_V1, MetadataChangeLogEvent)
