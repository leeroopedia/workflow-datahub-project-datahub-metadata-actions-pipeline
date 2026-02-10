"""Hello World action that prints received events to the console."""

import json
import logging
from dataclasses import dataclass
from typing import Optional

from src.actions.action import Action
from src.events.event_envelope import EventEnvelope

logger = logging.getLogger(__name__)


@dataclass
class HelloWorldConfig:
    """Configuration for the HelloWorld action."""

    to_upper: bool = False

    @classmethod
    def from_dict(cls, config: dict) -> "HelloWorldConfig":
        return cls(to_upper=config.get("to_upper", False))


class HelloWorldAction(Action):
    """
    A demonstration action that prints received events to stdout.

    This is the simplest possible action, useful for testing that the pipeline
    is correctly receiving and filtering events. It logs each event as formatted
    JSON, optionally uppercased.

    Config:
        to_upper: If true, prints the JSON in uppercase. Defaults to false.
    """

    def __init__(self, config: HelloWorldConfig) -> None:
        self.config = config

    @classmethod
    def create(cls, config_dict: dict) -> "HelloWorldAction":
        config = HelloWorldConfig.from_dict(config_dict or {})
        return cls(config)

    def act(self, event: EventEnvelope) -> None:
        """Print the event as formatted JSON."""
        message = json.dumps(json.loads(event.as_json()), indent=4)
        if self.config.to_upper:
            message = message.upper()
        print(f"Hello World! Received event:\n{message}")

    def close(self) -> None:
        pass
