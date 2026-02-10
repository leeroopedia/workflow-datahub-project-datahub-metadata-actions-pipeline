"""Built-in filter transformer that selects events by type and body content."""

import json
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Union

from src.events.event_envelope import EventEnvelope
from src.transforms.transformer import Transformer

logger = logging.getLogger(__name__)


@dataclass
class FilterTransformerConfig:
    """
    Configuration for the filter transformer.

    Attributes:
        event_type: Event type(s) to accept. Can be a single string or a list
                    of strings. Only events matching one of these types pass through.
        event: Optional nested dictionary for body-level matching. Keys and values
               in this dict are matched against the event body.
    """

    event_type: Union[str, List[str]]
    event: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, config: Dict[str, Any]) -> "FilterTransformerConfig":
        return cls(
            event_type=config["event_type"],
            event=config.get("event"),
        )


class FilterTransformer(Transformer):
    """
    Filters events by type and optionally by body content.

    This transformer implements the standard DataHub Actions filter that selects
    events based on their event_type and optionally on specific fields within the
    event body. Events that don't match are dropped (transform returns None).

    Matching semantics:
        - event_type: Exact match (string) or any-match (list of strings).
        - event body: Recursive key-value matching. Dicts are matched recursively,
          lists use ANY semantics, scalars use equality.
    """

    def __init__(self, config: FilterTransformerConfig) -> None:
        self.config = config

    @classmethod
    def create(cls, config_dict: dict) -> "FilterTransformer":
        config = FilterTransformerConfig.from_dict(config_dict)
        return cls(config)

    def transform(self, env_event: EventEnvelope) -> Optional[EventEnvelope]:
        """Filter the event based on type and optional body matching."""
        logger.debug("Filtering event of type: %s", env_event.event_type)

        # Match event type
        if not self._matches(self.config.event_type, env_event.event_type):
            return None

        # Match event body fields
        if self.config.event is not None:
            body = json.loads(env_event.event.as_json())
            for key, val in self.config.event.items():
                if not self._matches(val, body.get(key)):
                    return None

        return env_event

    def _matches(self, match_val: Any, match_val_to: Any) -> bool:
        """Recursively match a filter value against an actual value."""
        if isinstance(match_val, dict):
            return self._matches_dict(match_val, match_val_to)
        if isinstance(match_val, list):
            return self._matches_list(match_val, match_val_to)
        return match_val == match_val_to

    def _matches_list(self, match_filters: List, match_with: Any) -> bool:
        """Match using ANY semantics: passes if the value matches any filter."""
        if not isinstance(match_with, str):
            return False
        for f in match_filters:
            if f == match_with:
                return True
        return False

    def _matches_dict(self, match_filters: Dict[str, Any], match_with: Any) -> bool:
        """Recursively match dict keys/values."""
        if isinstance(match_with, str):
            try:
                match_with = json.loads(match_with)
            except (ValueError, json.JSONDecodeError):
                pass
        if not isinstance(match_with, dict):
            return False
        for key, val in match_filters.items():
            if not self._matches(val, match_with.get(key)):
                return False
        return True
