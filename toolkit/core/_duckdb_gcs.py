"""Adapter DuckDB interno per connessioni locali/remote con ``memory_limit``.

Replica la logica minima di ``gcs_connect`` usando ``safe_connect(config=...)``:
- path locali/HTTPS: nessuna extension;
- ``s3://``/``gs://``: extension ``httpfs`` + ``GCS_S3_CONFIG``;
- ``memory_limit`` del dataset sovrascrive l'env/default.

L'import di ``GCS_S3_CONFIG`` resta isolato qui (l'API pubblica
``lab_connectors.duckdb`` emette DeprecationWarning sul simbolo).
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect

from toolkit.core.duckdb_config import duckdb_config_for_limit


def _needs_httpfs(path: str | Path) -> bool:
    raw = str(path).replace("\\", "/").lower()
    return raw.startswith(("s3://", "s3:/", "gs://", "gs:/"))


def _gcs_s3_config() -> dict[str, Any]:
    from lab_connectors.duckdb.core import GCS_S3_CONFIG

    return dict(GCS_S3_CONFIG)


@contextmanager
def parquet_connect(
    path: str | Path,
    *,
    memory_limit: str | None = None,
) -> Generator[Any, None, None]:
    """Connessione DuckDB per parquet locale/HTTPS/GCS-S3 con config Lab."""
    own_config = duckdb_config_for_limit(memory_limit)
    if _needs_httpfs(path):
        config = {**_gcs_s3_config(), **(own_config or {})}
        with safe_connect(extensions=["httpfs"], config=config) as con:
            yield con
    else:
        with safe_connect(config=own_config) as con:
            yield con
