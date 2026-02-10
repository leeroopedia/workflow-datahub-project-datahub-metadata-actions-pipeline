"""Configuration models for the Actions pipeline, matching the YAML schema."""

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional, Union


class FailureMode(Enum):
    """Determines pipeline behavior when event processing fails after retries."""

    THROW = "THROW"       # Stop the pipeline on failure
    CONTINUE = "CONTINUE"  # Log the failure and continue processing


@dataclass
class SourceConfig:
    """Event source configuration."""

    type: str = "kafka"
    config: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "SourceConfig":
        return cls(type=data.get("type", "kafka"), config=data.get("config"))


@dataclass
class TransformConfig:
    """Transformer configuration."""

    type: str = ""
    config: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "TransformConfig":
        return cls(type=data.get("type", ""), config=data.get("config"))


@dataclass
class FilterConfig:
    """Event filter configuration."""

    event_type: Union[str, List[str]] = ""
    event: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "FilterConfig":
        return cls(
            event_type=data.get("event_type", ""),
            event=data.get("event"),
        )


@dataclass
class ActionConfig:
    """Action plugin configuration."""

    type: str = ""
    config: Optional[Dict[str, Any]] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "ActionConfig":
        return cls(type=data.get("type", ""), config=data.get("config"))


@dataclass
class PipelineOptions:
    """Options controlling pipeline execution behavior."""

    retry_count: int = 0
    failure_mode: FailureMode = FailureMode.CONTINUE
    failed_events_dir: str = "/tmp/logs/datahub/actions"

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PipelineOptions":
        failure_mode_str = data.get("failure_mode", "CONTINUE")
        return cls(
            retry_count=data.get("retry_count", 0),
            failure_mode=FailureMode(failure_mode_str),
            failed_events_dir=data.get("failed_events_dir", "/tmp/logs/datahub/actions"),
        )


@dataclass
class PipelineConfig:
    """
    Complete pipeline configuration matching the YAML file structure.

    A pipeline config defines:
        - name: Unique pipeline identifier (also used as Kafka consumer group).
        - source: Where events come from (e.g., Kafka).
        - filter: Optional event type and body filtering.
        - transform: Optional chain of transformers.
        - action: What to do when matching events arrive.
        - options: Retry, failure mode, and dead-letter queue settings.
    """

    name: str = ""
    enabled: bool = True
    source: SourceConfig = field(default_factory=SourceConfig)
    filter: Optional[FilterConfig] = None
    transform: Optional[List[TransformConfig]] = None
    action: ActionConfig = field(default_factory=ActionConfig)
    options: Optional[PipelineOptions] = None

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "PipelineConfig":
        """Parse a pipeline config from a dictionary (loaded from YAML)."""
        source = SourceConfig.from_dict(data.get("source", {}))
        action = ActionConfig.from_dict(data.get("action", {}))

        filter_cfg = None
        if "filter" in data and data["filter"] is not None:
            filter_cfg = FilterConfig.from_dict(data["filter"])

        transforms = None
        if "transform" in data and data["transform"] is not None:
            transforms = [TransformConfig.from_dict(t) for t in data["transform"]]

        options = None
        if "options" in data and data["options"] is not None:
            options = PipelineOptions.from_dict(data["options"])

        return cls(
            name=data.get("name", ""),
            enabled=data.get("enabled", True),
            source=source,
            filter=filter_cfg,
            transform=transforms,
            action=action,
            options=options,
        )
