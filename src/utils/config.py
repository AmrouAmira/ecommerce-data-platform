"""
Central Configuration & Environment Management Module (Jour 17)

Provides unified configuration access across all pipeline stages:
- Reads config/config.yaml
- Resolves environment variable interpolation (${VAR:-default})
- Resolves absolute project root and data directory paths
- Exposes structured getters for paths, database, spark, and streaming parameters
"""

import os
from pathlib import Path
import re
from typing import Any, Dict, Optional
import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


def _expand_env_vars(val: Any) -> Any:
    """Recursively expand environment variables formatted as ${VAR:-default} or ${VAR}."""
    if isinstance(val, str):
        pattern = re.compile(r"\$\{([A-Za-z0-9_]+)(?::-([^}]*))?\}")
        def replace(match):
            env_var = match.group(1)
            default = match.group(2) if match.group(2) is not None else ""
            return os.getenv(env_var, default)
        return pattern.sub(replace, val)
    elif isinstance(val, dict):
        return {k: _expand_env_vars(v) for k, v in val.items()}
    elif isinstance(val, list):
        return [_expand_env_vars(v) for v in val]
    return val


def get_config(config_path: Optional[str] = None) -> Dict[str, Any]:
    """
    Load project configuration with environment variable interpolation and fallback defaults.
    """
    cfg_file = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    if not cfg_file.is_absolute():
        cfg_file = PROJECT_ROOT / cfg_file

    config_dict = {}
    if cfg_file.exists():
        with open(cfg_file, "r", encoding="utf-8") as f:
            raw_cfg = yaml.safe_load(f) or {}
            config_dict = _expand_env_vars(raw_cfg)

    # Defaults
    paths = config_dict.setdefault("paths", {})
    paths.setdefault("raw_data_dir", "data/raw")
    paths.setdefault("bronze_data_dir", "data/bronze")
    paths.setdefault("silver_data_dir", "data/silver")
    paths.setdefault("rejects_data_dir", "data/silver/rejects")
    paths.setdefault("gold_data_dir", "data/gold")
    paths.setdefault("streaming_raw_dir", "data/streaming/events_raw")
    paths.setdefault("streaming_aggregated_dir", "data/streaming/events_aggregated")
    paths.setdefault("streaming_checkpoints_dir", "data/streaming/checkpoints")

    db = config_dict.setdefault("database", {})
    db.setdefault("host", os.getenv("POSTGRES_HOST", "localhost"))
    db.setdefault("port", int(os.getenv("POSTGRES_PORT", "5432")))
    db.setdefault("name", os.getenv("POSTGRES_DB", "ecommerce"))
    db.setdefault("user", os.getenv("POSTGRES_USER", "postgres"))
    db.setdefault("password", os.getenv("POSTGRES_PASSWORD", "postgres"))
    db.setdefault("schema_file", "sql/schema.sql")
    db.setdefault("sqlite_fallback_file", "ecommerce.db")

    return config_dict


def get_path(path_key: str, config_path: Optional[str] = None) -> Path:
    """Retrieve an absolute filesystem Path for a configured directory key."""
    cfg = get_config(config_path)
    rel_path = cfg.get("paths", {}).get(path_key, f"data/{path_key}")
    path_obj = Path(rel_path)
    if not path_obj.is_absolute():
        path_obj = PROJECT_ROOT / path_obj
    return path_obj
