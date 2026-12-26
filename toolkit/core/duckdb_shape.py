"""Operazioni DuckDB comuni su file Parquet e CSV.

Centralizza DESCRIBE, COUNT e preview per evitare SQL inline
sparso in file diversi del toolkit. Contiene sia le funzioni
per Parquet che ``csv_quick_shape`` per CSV (stesso pattern
DuckDB, formato diverso).

Rinominato da ``core/parquet.py`` — ora in ``core/duckdb_shape.py``.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from toolkit.core._duckdb_gcs import parquet_connect
from toolkit.core.publication import assert_published_file
from toolkit.core.sql_utils import sql_literal


def _is_s3_path(path: str | Path) -> bool:
    """True se il path inizia con ``s3://`` (path GCS via DuckDB httpfs).

    Rileva anche ``s3:/`` (``Path()`` normalizza ``//`` in ``/``).

    I bucket pubblici ``dataciviclab-clean`` e ``dataciviclab-mart``
    sono accessibili in lettura anonima via S3-compatible API GCS.
    """
    s = str(path)
    return s.startswith("s3://") or s.startswith("s3:/")


@contextmanager
def _parquet_connect(
    path: Path,
    *,
    memory_limit: str | None = None,
) -> Generator[Any, None, None]:
    """Context manager DuckDB per path locale/HTTPS/GCS-S3 (adapter interno)."""
    with parquet_connect(path, memory_limit=memory_limit) as con:
        yield con


def _normalize_s3(path_str: str) -> str:
    """Ripristina ``s3://`` se ``Path()`` l'ha normalizzato in ``s3:/``."""
    if path_str.startswith("s3:/") and not path_str.startswith("s3://"):
        return "s3://" + path_str[4:]
    return path_str


def _display_path(path: Path) -> str:
    """Path come stringa, con ``s3://`` preservato."""
    return _normalize_s3(str(path))


def _rel(path: Path) -> str:
    """Build ``read_parquet(...)`` reference.

    Preserva il prefisso ``s3://`` — ``Path()`` normalizza ``//`` in ``/``.
    """
    return f"read_parquet('{sql_literal(_display_path(path))}')"


# ---------------------------------------------------------------------------
# CSV quick shape
# ---------------------------------------------------------------------------


def parquet_schema(path: Path, *, memory_limit: str | None = None) -> list[dict[str, str]]:
    """Legge lo schema di un file Parquet (nomi colonne + tipo DuckDB).

    Supporta path locali e ``s3://`` (bucket GCS pubblici).

    Returns:
        Lista di ``{"name": str, "type": str}``.
        Lista vuota se il file non esiste o non è leggibile.
    """
    if not _is_s3_path(path) and not path.exists():
        return []
    assert_published_file(path)
    try:
        with _parquet_connect(path, memory_limit=memory_limit) as con:
            rows = con.execute(f"DESCRIBE SELECT * FROM {_rel(path)}").fetchall()
            return [{"name": str(r[0]), "type": str(r[1])} for r in rows]
    except Exception:
        return []


def parquet_row_count(path: Path, *, memory_limit: str | None = None) -> int | None:
    """Conta le righe di un file Parquet.

    Supporta path locali e ``s3://`` (bucket GCS pubblici).

    Returns:
        Numero di righe, ``None`` se il file non esiste o non è leggibile.
    """
    if not _is_s3_path(path) and not path.exists():
        return None
    assert_published_file(path)
    try:
        with _parquet_connect(path, memory_limit=memory_limit) as con:
            result = con.execute(f"SELECT COUNT(*) FROM {_rel(path)}").fetchone()
            return int(result[0]) if result else None
    except Exception:
        return None


def parquet_row_counts(
    paths: list[Path],
    *,
    memory_limit: str | None = None,
) -> list[int | None]:
    """Righe di più file Parquet con UNA sola connessione.

    Aprire una connessione per file costa ~30 ms contro ~5 ms di query:
    sul registry (migliaia di partizioni) la differenza è un ordine di
    grandezza. Stessa semantica di ``parquet_row_count``: ``None`` per i
    file mancanti o illeggibili.
    """
    if not paths:
        return []
    counts: list[int | None] = []
    with _parquet_connect(paths[0], memory_limit=memory_limit) as con:
        for path in paths:
            if not _is_s3_path(path) and not path.exists():
                counts.append(None)
                continue
            assert_published_file(path)
            try:
                result = con.execute(f"SELECT COUNT(*) FROM {_rel(path)}").fetchone()
                counts.append(int(result[0]) if result else None)
            except Exception:
                counts.append(None)
    return counts


def parquet_preview(
    path: Path,
    limit: int = 10,
    sql: str | None = None,
    *,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Schema + conteggio + preview righe di un file Parquet.

    Args:
        path: Path al file parquet.
        limit: Numero massimo di righe in preview (default 10).
        sql: SQL SELECT da eseguire sul parquet. Il parquet è disponibile
            come vista ``data``. Esempi::

                SELECT * FROM data WHERE anno > 2020
                SELECT regione, COUNT(*) FROM data GROUP BY regione

            Se ``None`` (default), esegue ``SELECT * FROM data LIMIT {limit}``
            (backward compat).

            Nota: solo SELECT singolo (DuckDB non supporta multi-statement
            in una chiamata ``execute()``).

    Returns:
        ``{"path": str, "column_count": int, "columns": [...],
          "row_count": int | None, "preview": [...], "truncated": bool,
          "sql": str | None}``.

    Raises:
        FileNotFoundError: se il parquet non esiste (solo quando ``sql``
            è fornito; in modalità default graceful empty dict).
        RuntimeError: se la query SQL fallisce (solo con ``sql``).
    """
    if not _is_s3_path(path) and not path.exists():
        if sql is not None:
            raise FileNotFoundError(f"Parquet non trovato: {path}")
        return {
            "path": _display_path(path),
            "column_count": 0,
            "columns": [],
            "row_count": None,
            "preview": [],
            "truncated": False,
            "sql": None,
        }

    assert_published_file(path)
    try:
        with _parquet_connect(path, memory_limit=memory_limit) as con:
            if sql is not None:
                # Registra il parquet come vista 'data' per query naturali
                con.execute(f"CREATE OR REPLACE VIEW data AS SELECT * FROM {_rel(path)}")
                source = f"({sql})"
            else:
                source = _rel(path)

            # schema
            describe = con.execute(f"DESCRIBE SELECT * FROM {source}").fetchall()
            columns = [{"name": str(r[0]), "type": str(r[1])} for r in describe]

            # row count
            count_row = con.execute(f"SELECT COUNT(*) FROM {source}").fetchone()
            row_count = int(count_row[0]) if count_row else None

            # preview
            preview = con.execute(f"SELECT * FROM {source} LIMIT {int(limit)}").fetchall()
            col_names = [c["name"] for c in columns]
            preview_rows = [dict(zip(col_names, row)) for row in preview]

            return {
                "path": _display_path(path),
                "column_count": len(columns),
                "columns": columns,
                "row_count": row_count,
                "preview": preview_rows,
                "truncated": bool(row_count and row_count > limit),
                "sql": sql,
            }
    except Exception:
        if sql is not None:
            # In modalità SQL esplicito, propaga l'errore
            raise
        base = {
            "path": _display_path(path),
            "column_count": 0,
            "columns": [],
            "row_count": None,
            "preview": [],
            "truncated": False,
        }
        base["sql"] = sql
        return base
