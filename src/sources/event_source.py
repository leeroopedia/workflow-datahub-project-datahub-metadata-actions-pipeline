"""Abstract base class for all event sources in the Actions pipeline."""

from abc import ABCMeta, abstractmethod
from typing import Dict, Iterable

from src.events.event_envelope import EventEnvelope


class EventSource(metaclass=ABCMeta):
    """
    Base class for DataHub event sources.

    An event source produces a stream of EventEnvelopes from a backing system
    (e.g., Kafka). The pipeline consumes events from the source, processes them,
    and acknowledges successful processing via the ack() method.

    Implementations should provide at-least-once delivery semantics.
    """

    @classmethod
    @abstractmethod
    def create(cls, config_dict: dict) -> "EventSource":
        """Factory method to create an EventSource from a config dict."""

    @abstractmethod
    def events(self) -> Iterable[EventEnvelope]:
        """
        Return an iterable of EventEnvelopes.

        Typically implemented as a Python generator that yields events
        continuously from the backing message system.
        """

    @abstractmethod
    def ack(self, event: EventEnvelope, processed: bool = True) -> None:
        """
        Acknowledge the processing of an event.

        Args:
            event: The event being acknowledged.
            processed: True if the event was processed successfully, False otherwise.
        """

    @abstractmethod
    def close(self) -> None:
        """Clean up resources held by this source."""
