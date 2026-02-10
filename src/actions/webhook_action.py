"""Webhook action that sends event payloads to an HTTP endpoint."""

import json
import logging
from dataclasses import dataclass, field
from typing import Dict, Optional
from urllib.request import Request, urlopen
from urllib.error import URLError

from src.actions.action import Action
from src.events.event_envelope import EventEnvelope

logger = logging.getLogger(__name__)


@dataclass
class WebhookConfig:
    """
    Configuration for the Webhook action.

    Attributes:
        url: The HTTP endpoint to POST event payloads to.
        headers: Additional HTTP headers to include in the request.
        timeout_seconds: Request timeout in seconds.
    """

    url: str = ""
    headers: Dict[str, str] = field(default_factory=dict)
    timeout_seconds: int = 10

    @classmethod
    def from_dict(cls, config: dict) -> "WebhookConfig":
        return cls(
            url=config.get("url", ""),
            headers=config.get("headers", {}),
            timeout_seconds=config.get("timeout_seconds", 10),
        )


class WebhookAction(Action):
    """
    Action that sends metadata change events to an HTTP webhook endpoint.

    This action POSTs the full event JSON payload to a configured URL whenever
    a matching event is received. Useful for integrating DataHub metadata changes
    with external systems like Slack, PagerDuty, or custom notification services.

    Config:
        url: Target webhook URL (required).
        headers: Extra HTTP headers (e.g., Authorization).
        timeout_seconds: HTTP request timeout (default: 10).
    """

    def __init__(self, config: WebhookConfig) -> None:
        self.config = config

    @classmethod
    def create(cls, config_dict: dict) -> "WebhookAction":
        config = WebhookConfig.from_dict(config_dict or {})
        if not config.url:
            raise ValueError("WebhookAction requires a 'url' in its config.")
        return cls(config)

    def act(self, event: EventEnvelope) -> None:
        """POST the event payload to the configured webhook URL."""
        payload = event.as_json().encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            **self.config.headers,
        }

        request = Request(
            self.config.url,
            data=payload,
            headers=headers,
            method="POST",
        )

        try:
            with urlopen(request, timeout=self.config.timeout_seconds) as response:
                status = response.status
                logger.info(
                    "Webhook delivered event to %s (status=%d, event_type=%s)",
                    self.config.url,
                    status,
                    event.event_type,
                )
        except URLError as e:
            logger.error(
                "Failed to deliver event to webhook %s: %s",
                self.config.url,
                e,
            )
            raise

    def close(self) -> None:
        pass
