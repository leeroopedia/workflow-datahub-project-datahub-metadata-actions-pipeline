"""Abstract base class for event transformers in the Actions pipeline."""

from abc import ABCMeta, abstractmethod
from typing import Optional

from src.events.event_envelope import EventEnvelope


class Transformer(metaclass=ABCMeta):
    """
    Base class for event transformers.

    A Transformer filters and/or modifies events emitted from an EventSource
    before forwarding them to the configured Action. Transformers can be chained
    to form a multi-stage processing pipeline.

    Returning None from transform() filters the event (prevents it from reaching
    the action). Returning an EventEnvelope passes it through.
    """

    @classmethod
    @abstractmethod
    def create(cls, config_dict: dict) -> "Transformer":
        """Factory method to create a Transformer from a config dict."""

    @abstractmethod
    def transform(self, event: EventEnvelope) -> Optional[EventEnvelope]:
        """
        Transform or filter a single event.

        Args:
            event: The incoming event envelope.

        Returns:
            The (possibly modified) event envelope, or None if the event
            should be filtered out.
        """
