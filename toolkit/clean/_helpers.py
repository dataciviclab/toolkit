"""Internal helpers for clean layer validation.

Not part of the public API — internal utility module.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect

from toolkit.core.constants import RAW_INPUT_VIEW
from toolkit.core.duckdb_config import duckdb_config_for_limit
from toolkit.core.duckdb_read import read_raw_to_relation
from toolkit.core.layer_profile import profile_relation


def _input_files_from_clean_metadata(raw_dir: Path, clean_metadata: dict[str, Any]) -> list[Path]:
    input_files = clean_metadata.get("input_files") or []
    return [raw_dir / str(name) for name in input_files]


def _profile_raw_input(
    input_files: list[Path],
    read_cfg: dict[str, Any],
    read_mode: str,
    logger,
    *,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    with safe_connect(config=duckdb_config_for_limit(memory_limit)) as con:
        read_raw_to_relation(con, input_files, read_cfg, read_mode, logger)
        return profile_relation(con, RAW_INPUT_VIEW)
