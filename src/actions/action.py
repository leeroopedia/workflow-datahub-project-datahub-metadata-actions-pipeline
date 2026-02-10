"""Abstract base class for all action plugins in the Actions pipeline."""

from abc import ABCMeta, abstractmethod

from src.events.event_envelope import EventEnvelope


class Action(metaclass=ABCMeta):
    """
    Base class for DataHub Actions.

    An Action is a component that performs a specific operation (notification,
    auditing, synchronization, etc.) when a matching metadata change event
    is received from the pipeline.

    Subclasses must implement:
        - create(): Factory method for constructing from a config dict.
        - act(): The handler invoked for each matching event.
        - close(): Cleanup logic when the pipeline shuts down.
    """

    @classmethod
    @abstractmethod
    def create(cls, config_dict: dict) -> "Action":
        """Factory method to create an Action from a config dict."""

    @abstractmethod
    def act(self, event: EventEnvelope) -> None:
        """
        Execute the action for a given event.

        Args:
            event: The event envelope containing the metadata change event.
        """

    @abstractmethod
    def close(self) -> None:
        """Release any resources held by this action."""
