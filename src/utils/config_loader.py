"""Load and validate pipeline YAML configuration files."""

import logging
import os
from pathlib import Path
from typing import Any, Dict

import yaml

logger = logging.getLogger(__name__)


def load_config_file(config_path: str) -> Dict[str, Any]:
    """
    Load a YAML pipeline configuration file.

    Supports environment variable expansion using ${VAR} or ${VAR:-default}
    syntax within string values.

    Args:
        config_path: Path to the YAML configuration file.

    Returns:
        Parsed configuration dictionary.

    Raises:
        FileNotFoundError: If the config file does not exist.
        yaml.YAMLError: If the file is not valid YAML.
    """
    path = Path(config_path)
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {config_path}")

    logger.info("Loading pipeline config from: %s", config_path)

    with open(path) as f:
        raw_config = yaml.safe_load(f)

    if not isinstance(raw_config, dict):
        raise ValueError(f"Expected a YAML mapping at top level, got: {type(raw_config)}")

    # Expand environment variables in string values
    return _expand_env_vars(raw_config)


def _expand_env_vars(obj: Any) -> Any:
    """Recursively expand ${VAR} and ${VAR:-default} in string values."""
    if isinstance(obj, str):
        return _expand_string(obj)
    elif isinstance(obj, dict):
        return {k: _expand_env_vars(v) for k, v in obj.items()}
    elif isinstance(obj, list):
        return [_expand_env_vars(item) for item in obj]
    return obj


def _expand_string(value: str) -> str:
    """Expand environment variables in a single string value."""
    if "${" not in value:
        return value

    result = value
    import re

    for match in re.finditer(r"\$\{([^}]+)\}", value):
        expr = match.group(1)
        if ":-" in expr:
            var_name, default = expr.split(":-", 1)
            replacement = os.environ.get(var_name.strip(), default)
        else:
            var_name = expr.strip()
            replacement = os.environ.get(var_name)
            if replacement is None:
                logger.warning("Unresolved environment variable: ${%s}", var_name)
                continue
        result = result.replace(match.group(0), replacement)

    return result


def is_pipeline_enabled(config: Dict[str, Any]) -> bool:
    """Check whether a pipeline config is enabled."""
    enabled = config.get("enabled", True)
    return enabled is not False and enabled != "false"
