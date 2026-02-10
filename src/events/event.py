"""Base Event class for all DataHub metadata events."""

import json
from abc import ABCMeta, abstractmethod
from typing import Any, Dict


class Event(metaclass=ABCMeta):
    """
    Abstract base class representing a DataHub metadata event.

    All concrete event types (EntityChangeEvent, MetadataChangeLogEvent, etc.)
    extend this class and provide JSON serialization support.
    """

    @abstractmethod
    def as_json(self) -> str:
        """Serialize the event to a JSON string."""

    @classmethod
    @abstractmethod
    def from_json(cls, json_str: str) -> "Event":
        """Deserialize an event from a JSON string."""

    @abstractmethod
    def as_dict(self) -> Dict[str, Any]:
        """Return the event as a dictionary."""
