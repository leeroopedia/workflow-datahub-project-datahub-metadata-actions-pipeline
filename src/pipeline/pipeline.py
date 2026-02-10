"""Core Pipeline class that orchestrates event source -> transformers -> action."""

import logging
import os
from typing import List, Optional

from src.actions.action import Action
from src.events.event_envelope import EventEnvelope
from src.pipeline.pipeline_config import FailureMode, PipelineConfig
from src.sources.event_source import EventSource
from src.transforms.transformer import Transformer

logger = logging.getLogger(__name__)

DEFAULT_RETRY_COUNT = 0
DEFAULT_FAILED_EVENTS_DIR = "/tmp/logs/datahub/actions"
DEFAULT_FAILED_EVENTS_FILE_NAME = "failed_events.log"
DEFAULT_FAILURE_MODE = FailureMode.CONTINUE


class PipelineException(Exception):
    """Raised when the pipeline encounters an unrecoverable error."""


class PipelineStats:
    """Tracks basic processing statistics for a pipeline run."""

    def __init__(self) -> None:
        self.events_processed: int = 0
        self.events_filtered: int = 0
        self.events_failed: int = 0
        self.action_successes: int = 0
        self.action_errors: int = 0

    def summary(self) -> str:
        return (
            f"processed={self.events_processed}, "
            f"filtered={self.events_filtered}, "
            f"failed={self.events_failed}, "
            f"action_successes={self.action_successes}, "
            f"action_errors={self.action_errors}"
        )


class Pipeline:
    """
    Orchestrates a single DataHub Actions pipeline.

    Responsibilities:
        1. Source events from an EventSource (e.g., Kafka).
        2. Apply a chain of Transformers (including filters).
        3. Invoke the configured Action for each surviving event.
        4. Acknowledge event processing with the source.

    Supports configurable retries, failure modes (THROW vs CONTINUE),
    and a dead-letter file for failed events.
    """

    def __init__(
        self,
        name: str,
        source: EventSource,
        transforms: List[Transformer],
        action: Action,
        retry_count: int = DEFAULT_RETRY_COUNT,
        failure_mode: FailureMode = DEFAULT_FAILURE_MODE,
        failed_events_dir: str = DEFAULT_FAILED_EVENTS_DIR,
    ) -> None:
        self.name = name
        self.source = source
        self.transforms = transforms
        self.action = action
        self._retry_count = retry_count
        self._failure_mode = failure_mode
        self._failed_events_dir = failed_events_dir
        self._shutdown = False
        self._stats = PipelineStats()
        self._failed_events_fd = None

        self._init_failed_events_dir()

    @classmethod
    def create(cls, config_dict: dict) -> "Pipeline":
        """
        Factory method: build a Pipeline from a config dictionary.

        This wires up the source, filter, transformers, and action from
        the config, mirroring the YAML file structure.
        """
        from src.pipeline.pipeline_factory import build_pipeline

        return build_pipeline(config_dict)

    def run(self) -> None:
        """
        Run the pipeline synchronously (blocking).

        Continuously polls the event source, applies transformers, invokes
        the action, and acknowledges each event. Runs until stop() is called
        or a THROW-mode failure occurs.
        """
        logger.info("Pipeline '%s' starting...", self.name)

        for enveloped_event in self.source.events():
            if self._shutdown:
                break

            self._stats.events_processed += 1
            processed = self._process_event(enveloped_event)
            self._ack_event(enveloped_event, processed if processed is not None else True)

        logger.info(
            "Pipeline '%s' stopped. Stats: %s", self.name, self._stats.summary()
        )

    def stop(self) -> None:
        """Signal the pipeline to stop processing events."""
        logger.info("Stopping pipeline '%s'...", self.name)
        self._shutdown = True
        if self._failed_events_fd is not None:
            self._failed_events_fd.close()
        self.source.close()
        self.action.close()

    def _process_event(self, enveloped_event: EventEnvelope) -> Optional[bool]:
        """Process one event with retry logic."""
        curr_attempt = 1
        max_attempts = self._retry_count + 1

        while curr_attempt <= max_attempts:
            try:
                transformed = self._execute_transformers(enveloped_event)
                if transformed is not None:
                    self._execute_action(transformed)
                else:
                    self._stats.events_filtered += 1
                return True

            except Exception:
                logger.exception(
                    "Error processing event (attempt %d/%d, type=%s, pipeline=%s)",
                    curr_attempt,
                    max_attempts,
                    enveloped_event.event_type,
                    self.name,
                )
                curr_attempt += 1

        # All retries exhausted
        self._stats.events_failed += 1
        self._handle_failure(enveloped_event)
        return False

    def _execute_transformers(
        self, enveloped_event: EventEnvelope
    ) -> Optional[EventEnvelope]:
        """Apply the transformer chain. Returns None if the event is filtered."""
        current = enveloped_event
        for transformer in self.transforms:
            result = transformer.transform(current)
            if result is None:
                return None
            current = result
        return current

    def _execute_action(self, enveloped_event: EventEnvelope) -> None:
        """Invoke the action for a single event."""
        try:
            self.action.act(enveloped_event)
            self._stats.action_successes += 1
        except Exception as e:
            self._stats.action_errors += 1
            raise PipelineException(
                f"Action {type(self.action).__name__} failed"
            ) from e

    def _ack_event(self, enveloped_event: EventEnvelope, processed: bool) -> None:
        """Acknowledge event processing with the source."""
        try:
            self.source.ack(enveloped_event, processed)
        except Exception:
            logger.exception(
                "Failed to ack event (type=%s, pipeline=%s)",
                enveloped_event.event_type,
                self.name,
            )

    def _handle_failure(self, enveloped_event: EventEnvelope) -> None:
        """Handle a failed event based on the configured failure mode."""
        self._append_failed_event(enveloped_event)
        if self._failure_mode == FailureMode.THROW:
            raise PipelineException(
                f"Pipeline '{self.name}' failed after {self._retry_count} retries."
            )

    def _append_failed_event(self, enveloped_event: EventEnvelope) -> None:
        """Write a failed event to the dead-letter log file."""
        if self._failed_events_fd is not None:
            try:
                self._failed_events_fd.write(enveloped_event.as_json() + "\n")
                self._failed_events_fd.flush()
            except Exception:
                logger.exception("Failed to write event to dead-letter log")

    def _init_failed_events_dir(self) -> None:
        """Create the directory for failed event logs."""
        safe_name = self.name.replace(" ", "_").replace("/", "_")
        dir_path = os.path.join(self._failed_events_dir, safe_name)
        try:
            os.makedirs(dir_path, exist_ok=True)
            file_path = os.path.join(dir_path, DEFAULT_FAILED_EVENTS_FILE_NAME)
            self._failed_events_fd = open(file_path, "a")
        except Exception as e:
            logger.warning(
                "Could not create failed events log at %s: %s", dir_path, e
            )
