#!/usr/bin/env python3
"""
Run one or more DataHub Actions pipelines.

This is the main entry point for the Metadata Actions Pipeline. It loads
YAML configuration files, builds the pipeline components, and runs them
as long-lived processes consuming events from Kafka.

Usage:
    python scripts/run_pipeline.py --config config/examples/hello_world.yaml
    python scripts/run_pipeline.py -c config1.yaml -c config2.yaml
    python scripts/run_pipeline.py --config config/examples/hello_world.yaml --debug

Multiple --config / -c flags can be provided to run several pipelines
concurrently (each in its own thread).
"""

import argparse
import logging
import signal
import sys
import time
from pathlib import Path
from typing import List

# Ensure the project root is on sys.path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.pipeline.pipeline import Pipeline
from src.pipeline.pipeline_manager import PipelineManager
from src.utils.config_loader import is_pipeline_enabled, load_config_file

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

manager = PipelineManager()


def handle_shutdown(signum: int, frame) -> None:
    """Gracefully stop all running pipelines on SIGINT/SIGTERM."""
    logger.info("Shutdown signal received. Stopping all pipelines...")
    manager.stop_all()
    sys.exit(0)


signal.signal(signal.SIGINT, handle_shutdown)
signal.signal(signal.SIGTERM, handle_shutdown)


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "-c",
        "--config",
        required=True,
        action="append",
        dest="configs",
        help="Path to a pipeline YAML config file. Can be specified multiple times.",
    )
    parser.add_argument(
        "--debug",
        action="store_true",
        default=False,
        help="Enable debug-level logging.",
    )
    args = parser.parse_args()

    if args.debug:
        logging.getLogger().setLevel(logging.DEBUG)

    # Load and validate configs
    pipelines: List[Pipeline] = []
    for config_path in args.configs:
        try:
            config_dict = load_config_file(config_path)
        except Exception as e:
            logger.error("Failed to load config '%s': %s", config_path, e)
            if len(args.configs) == 1:
                sys.exit(1)
            continue

        if not is_pipeline_enabled(config_dict):
            logger.warning(
                "Pipeline '%s' is disabled. Skipping.",
                config_dict.get("name", config_path),
            )
            continue

        try:
            pipeline = Pipeline.create(config_dict)
            pipelines.append(pipeline)
        except Exception as e:
            logger.error(
                "Failed to create pipeline from '%s': %s", config_path, e
            )
            if len(args.configs) == 1:
                sys.exit(1)

    if not pipelines:
        logger.error(
            "No valid pipelines were created from %d config(s). "
            "Ensure at least one pipeline is enabled and properly configured.",
            len(args.configs),
        )
        sys.exit(1)

    # Start all pipelines
    for pipeline in pipelines:
        manager.start_pipeline(pipeline.name, pipeline)
        logger.info("Pipeline '%s' is now running.", pipeline.name)

    logger.info(
        "All %d pipeline(s) started. Press Ctrl+C to stop.", len(pipelines)
    )

    # Block the main thread
    while True:
        time.sleep(5)


if __name__ == "__main__":
    main()
