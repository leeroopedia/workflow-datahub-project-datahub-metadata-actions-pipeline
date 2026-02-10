"""Manages concurrent execution of multiple action pipelines."""

import logging
import threading
from dataclasses import dataclass
from typing import Dict, Optional

from src.pipeline.pipeline import Pipeline

logger = logging.getLogger(__name__)


@dataclass
class PipelineSpec:
    """Tracks a running pipeline and its execution thread."""

    name: str
    pipeline: Pipeline
    thread: threading.Thread


class PipelineManager:
    """
    Manages the lifecycle of multiple concurrent action pipelines.

    Each pipeline runs in its own thread. The manager provides methods to
    start, stop, and inspect running pipelines.
    """

    def __init__(self) -> None:
        self._pipelines: Dict[str, PipelineSpec] = {}

    def start_pipeline(self, name: str, pipeline: Pipeline) -> None:
        """
        Start a pipeline in a new daemon thread.

        Args:
            name: Unique name for this pipeline.
            pipeline: The Pipeline instance to run.
        """
        if name in self._pipelines:
            raise ValueError(f"Pipeline '{name}' is already running.")

        def run_pipeline() -> None:
            try:
                pipeline.run()
            except Exception:
                logger.exception("Pipeline '%s' failed with an exception.", name)

        thread = threading.Thread(
            target=run_pipeline,
            name=f"pipeline-{name}",
            daemon=True,
        )

        self._pipelines[name] = PipelineSpec(
            name=name,
            pipeline=pipeline,
            thread=thread,
        )

        thread.start()
        logger.info("Pipeline '%s' started in thread '%s'.", name, thread.name)

    def stop_pipeline(self, name: str) -> None:
        """
        Stop a running pipeline by name.

        Args:
            name: The name of the pipeline to stop.
        """
        spec = self._pipelines.get(name)
        if spec is None:
            logger.warning("Pipeline '%s' not found.", name)
            return

        spec.pipeline.stop()
        spec.thread.join(timeout=10)
        del self._pipelines[name]
        logger.info("Pipeline '%s' stopped.", name)

    def stop_all(self) -> None:
        """Stop all running pipelines."""
        names = list(self._pipelines.keys())
        for name in names:
            self.stop_pipeline(name)
        logger.info("All pipelines stopped.")

    def list_pipelines(self) -> list:
        """Return the names of all running pipelines."""
        return list(self._pipelines.keys())

    def is_running(self, name: str) -> bool:
        """Check if a pipeline is currently running."""
        spec = self._pipelines.get(name)
        return spec is not None and spec.thread.is_alive()
