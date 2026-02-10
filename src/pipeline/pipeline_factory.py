"""Factory functions that wire up pipeline components from configuration."""

import logging
from typing import Dict, Type

from src.actions.action import Action
from src.actions.hello_world_action import HelloWorldAction
from src.actions.webhook_action import WebhookAction
from src.pipeline.pipeline_config import PipelineConfig
from src.sources.event_source import EventSource
from src.sources.kafka_event_source import KafkaEventSource
from src.transforms.filter_transformer import FilterTransformer
from src.transforms.transformer import Transformer

logger = logging.getLogger(__name__)

# Registry of built-in source types
SOURCE_REGISTRY: Dict[str, Type[EventSource]] = {
    "kafka": KafkaEventSource,
}

# Registry of built-in action types
ACTION_REGISTRY: Dict[str, Type[Action]] = {
    "hello_world": HelloWorldAction,
    "webhook": WebhookAction,
}

# Registry of built-in transformer types
TRANSFORMER_REGISTRY: Dict[str, Type[Transformer]] = {
    "filter": FilterTransformer,
}


def build_pipeline(config_dict: dict) -> "Pipeline":
    """
    Build a Pipeline instance from a configuration dictionary.

    Resolves source, transformer, and action types from their respective
    registries and wires them together into a Pipeline.

    Args:
        config_dict: Configuration dictionary parsed from YAML.

    Returns:
        A fully configured Pipeline ready to run.
    """
    from src.pipeline.pipeline import Pipeline

    config = PipelineConfig.from_dict(config_dict)

    if not config.enabled:
        raise ValueError(f"Pipeline '{config.name}' is disabled.")

    # Build source
    source_cls = SOURCE_REGISTRY.get(config.source.type)
    if source_cls is None:
        raise ValueError(
            f"Unknown source type: '{config.source.type}'. "
            f"Available: {list(SOURCE_REGISTRY.keys())}"
        )
    source = source_cls.create(config.source.config or {})

    # Build transformer chain
    transforms = []

    # Add filter as the first transformer if configured
    if config.filter is not None:
        filter_config = {
            "event_type": config.filter.event_type,
        }
        if config.filter.event is not None:
            filter_config["event"] = config.filter.event
        transforms.append(FilterTransformer.create(filter_config))

    # Add additional transformers
    if config.transform is not None:
        for transform_cfg in config.transform:
            transformer_cls = TRANSFORMER_REGISTRY.get(transform_cfg.type)
            if transformer_cls is None:
                raise ValueError(
                    f"Unknown transformer type: '{transform_cfg.type}'. "
                    f"Available: {list(TRANSFORMER_REGISTRY.keys())}"
                )
            transforms.append(transformer_cls.create(transform_cfg.config or {}))

    # Build action
    action_cls = ACTION_REGISTRY.get(config.action.type)
    if action_cls is None:
        raise ValueError(
            f"Unknown action type: '{config.action.type}'. "
            f"Available: {list(ACTION_REGISTRY.keys())}"
        )
    action = action_cls.create(config.action.config or {})

    # Build options
    options = config.options
    retry_count = options.retry_count if options else 0
    failure_mode = options.failure_mode if options else None
    failed_events_dir = options.failed_events_dir if options else None

    return Pipeline(
        name=config.name,
        source=source,
        transforms=transforms,
        action=action,
        retry_count=retry_count,
        failure_mode=failure_mode,
        failed_events_dir=failed_events_dir,
    )
