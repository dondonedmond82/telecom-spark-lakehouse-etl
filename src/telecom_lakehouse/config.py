"""Pipeline configuration (YAML file + environment variable overrides)."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

import yaml

DEFAULT_CONFIG_FILE = Path("conf/pipeline.yaml")


@dataclass
class Config:
    lakehouse_root: str = "./lakehouse"
    landing_root: str = "./landing"
    table_format: str = "delta"
    shuffle_partitions: int = 8
    timezone: str = "Africa/Bangui"
    salt_env_var: str = "LAKEHOUSE_PII_SALT"
    max_error_rate: float = 0.05
    optimize: bool = True
    zorder: dict[str, list[str]] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.table_format not in ("delta", "parquet"):
            raise ValueError("table_format must be 'delta' or 'parquet'")
        if not 0 <= self.max_error_rate <= 1:
            raise ValueError("max_error_rate must be between 0 and 1")


def _abs(path: str) -> str:
    """Make local paths absolute; leave cloud URIs (abfss://, s3a://, dbfs:/) as they are."""
    if "://" in path or path.startswith("dbfs:"):
        return path.rstrip("/")
    return str(Path(path).resolve())


def load_config(path: str | Path | None = None, **overrides) -> Config:
    """Read the YAML file (if present), then apply environment variables, then overrides."""
    data: dict = {}
    file = Path(path) if path else DEFAULT_CONFIG_FILE
    if file.exists():
        with open(file, encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
    elif path:
        raise FileNotFoundError(f"Config file not found: {file}")

    lake = data.get("lakehouse", {})
    spark = data.get("spark", {})
    opt = data.get("optimize", {})
    values = {
        "lakehouse_root": os.environ.get("LAKEHOUSE_ROOT", lake.get("root", "./lakehouse")),
        "landing_root": os.environ.get("LANDING_ROOT", lake.get("landing", "./landing")),
        "table_format": os.environ.get("LAKEHOUSE_FORMAT", lake.get("format", "delta")),
        "shuffle_partitions": int(spark.get("shuffle_partitions", 8)),
        "timezone": spark.get("timezone", "Africa/Bangui"),
        "salt_env_var": data.get("governance", {}).get("salt_env_var", "LAKEHOUSE_PII_SALT"),
        "max_error_rate": float(data.get("quality", {}).get("max_error_rate", 0.05)),
        "optimize": bool(opt.get("enabled", True)),
        "zorder": opt.get("zorder", {}) or {},
    }
    values.update({k: v for k, v in overrides.items() if v is not None})
    values["lakehouse_root"] = _abs(values["lakehouse_root"])
    values["landing_root"] = _abs(values["landing_root"])
    return Config(**values)
