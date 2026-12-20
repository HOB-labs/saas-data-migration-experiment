"""Shared locations for downloaded source datasets.

All adapters use the same cache so a dataset is downloaded once and can be
loaded by either the BigQuery or Snowflake target.  Set MIGRATION_DATA_ROOT to
store the cache outside the repository when desired.
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
_configured_root = Path(os.environ.get("MIGRATION_DATA_ROOT", "data")).expanduser()
DATA_ROOT = (_configured_root if _configured_root.is_absolute() else PROJECT_ROOT / _configured_root).resolve()
SQL_DATA_DIR = DATA_ROOT / "SQL"
NOSQL_DATA_DIR = DATA_ROOT / "NoSQL"


def ensure_data_dirs() -> None:
    """Create the shared family directories if they do not exist."""
    SQL_DATA_DIR.mkdir(parents=True, exist_ok=True)
    NOSQL_DATA_DIR.mkdir(parents=True, exist_ok=True)


ensure_data_dirs()
