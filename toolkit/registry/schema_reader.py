"""Schema colonne per gli artifact registry.

Lo schema dei parquet clean è letto da ``toolkit.core.duckdb_shape.parquet_schema``
(il reader runtime del toolkit); qui solo l'arricchimento di catalogo:
mappatura tipo DuckDB→catalogo, role (dimension/metric) e semantic_type.

La mappatura tipi replica quella di ``dataset-incubator/scripts/build_clean_catalog.py``:
il parquet locale è lo stesso file che verrà pushato su GCS.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from toolkit.core.duckdb_config import memory_limit_for
from toolkit.core.duckdb_shape import parquet_schema
from toolkit.core.publication import PublicationIntegrityError
from toolkit.domain.path_resolver import payload_for_year

from toolkit.registry.layout import DatasetManifest

# Vocabolario condiviso dei tipi semantici (contratto Lab, package-data).
DEFAULT_SEMANTIC_TYPES = Path(__file__).resolve().parent / "semantic_types.yaml"

# Mappa tipi DuckDB → tipo catalogo (preserva BIGINT vs INTEGER)
DUCKDB_TO_CATALOG: dict[str, str] = {
    "integer": "INTEGER",
    "int32": "INTEGER",
    "int": "INTEGER",
    "bigint": "BIGINT",
    "int64": "BIGINT",
    "smallint": "INTEGER",
    "tinyint": "INTEGER",
    "hugeint": "BIGINT",
    "float": "DOUBLE",
    "real": "DOUBLE",
    "double": "DOUBLE",
    "decimal": "DOUBLE",
    "numeric": "DOUBLE",
    "varchar": "VARCHAR",
    "text": "VARCHAR",
    "char": "VARCHAR",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_s": "TIMESTAMP",
    "timestamp_ms": "TIMESTAMP",
    "timestamp_ns": "TIMESTAMP",
    "time": "TIME",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
}

_DIMENSION_TYPES = {"VARCHAR", "DATE", "BOOLEAN"}


def load_semantic_types(path: Path | None = None) -> dict[str, str]:
    """Carica alias_map dal vocabolario semantic_types (alias.lower → semantic_type).

    Nessun partial/substring match — solo match esatto.
    Default: il vocabolario condiviso del toolkit (package-data); un path
    esplicito fa da override (es. vocabolario esteso di un repo).
    """
    if path is None:
        path = DEFAULT_SEMANTIC_TYPES
    if not path.is_file():
        return {}
    import yaml

    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    alias_map: dict[str, str] = {}
    for stype, info in (data.get("types") or {}).items():
        for alias in info.get("aliases", []) if isinstance(info, dict) else []:
            alias_lower = str(alias).lower()
            if alias_lower not in alias_map:
                alias_map[alias_lower] = stype
    return alias_map


def load_valid_types(path: Path | None = None) -> set[str]:
    """Carica i nomi validi di semantic_type dal vocabolario (chiavi di ``types``)."""
    if path is None:
        path = DEFAULT_SEMANTIC_TYPES
    if not path.is_file():
        return set()
    import yaml

    data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    return set((data.get("types") or {}).keys())


def normalize_semantic_type(
    value: str,
    alias_map: dict[str, str],
    valid_types: set[str],
) -> str | None:
    """Normalizza un semantic_type potenzialmente errato.

    Se ``value`` è un tipo valido → lo restituisce.
    Se è un alias → risolve al tipo corretto.
    Altrimenti → None (tipo irrecuperabile).
    """
    if not value:
        return None
    if value in valid_types:
        return value
    return alias_map.get(value.lower())


def _assign_semantic_type(col_name: str, alias_map: dict[str, str]) -> str | None:
    return alias_map.get(col_name.lower())


def clean_parquet_path(cfg: Any, year: int) -> Path | None:
    """Path del parquet clean locale per anno (path resolver del toolkit).

    Returns:
        Path se il file esiste, altrimenti None.
    """
    try:
        payload = payload_for_year(cfg, year, include_publication=False)
        output = (payload.get("paths") or {}).get("clean", {}).get("output")
    except Exception:
        return None
    if not output:
        return None
    path = Path(output)
    return path if path.is_file() else None


def parquet_columns(
    parquet_path: Path | None,
    alias_map: dict[str, str] | None = None,
    *,
    memory_limit: str | None = None,
) -> list[dict[str, Any]] | None:
    """Schema del parquet (via reader runtime) → colonne del catalogo.

    ``role`` è derivato — mai dal tipo DuckDB da solo:
    - colonna con ``semantic_type`` → dimension (i tipi semantici del
      vocabolario sono tutti entity/dimension: codici, anni, id, ...);
    - altrimenti dal tipo DuckDB (VARCHAR/DATE/BOOLEAN → dimension).
    """
    if parquet_path is None:
        return None
    alias_map = alias_map or {}
    try:
        rows = parquet_schema(parquet_path, memory_limit=memory_limit)
    except PublicationIntegrityError:
        raise
    except Exception:
        return None
    if not rows:
        return None

    columns: list[dict[str, Any]] = []
    for row in rows:
        col_name = str(row.get("name", ""))
        raw_type = str(row.get("type", "")).lower()
        bq_type = DUCKDB_TO_CATALOG.get(raw_type, "VARCHAR")
        semantic_type = _assign_semantic_type(col_name, alias_map)
        if semantic_type:
            role = "dimension"
        else:
            role = "dimension" if bq_type in _DIMENSION_TYPES else "metric"
        col_entry: dict[str, Any] = {
            "name": col_name,
            "type": bq_type,
            "role": role,
            "description": "",
        }
        if semantic_type:
            col_entry["semantic_type"] = semantic_type
        columns.append(col_entry)
    return columns


def clean_partition_rows(manifest: DatasetManifest) -> dict[int, int]:
    """Righe clean per partizione pubblicata (parquet locali del dataset).

    Legge i parquet del config (una connessione DuckDB per dataset) e ritorna
    ``{partizione: righe}`` solo per i file presenti. Il conteggio viene dal
    parquet, non dai run record: il layer clean può essere saltato da un run
    incrementale e ``output_rows.clean`` resterebbe vuoto (22% dei dataset-anno
    nel workspace).
    """
    from toolkit.core.duckdb_shape import parquet_row_counts

    years: list[int] = []
    paths: list[Path] = []
    for year in sorted(manifest.years):
        path = clean_parquet_path(manifest.cfg, year)
        if path is not None:
            years.append(year)
            paths.append(path)

    counts = parquet_row_counts(paths, memory_limit=memory_limit_for(manifest.cfg))
    return {year: count for year, count in zip(years, counts, strict=False) if count is not None}


def latest_clean_columns(
    manifest: DatasetManifest,
    alias_map: dict[str, str] | None = None,
) -> tuple[list[dict[str, Any]] | None, int | None]:
    """Schema del parquet clean più recente presente in locale.

    Returns:
        Tuple (columns, latest_year) — (None, None) se nessun parquet locale.
    """
    if not manifest.years:
        return None, None
    for year in sorted(manifest.years, reverse=True):
        parquet = clean_parquet_path(manifest.cfg, year)
        if parquet is not None:
            return (
                parquet_columns(
                    parquet,
                    alias_map,
                    memory_limit=memory_limit_for(manifest.cfg),
                ),
                year,
            )
    return None, None


def latest_mart_columns(
    manifest: DatasetManifest,
    alias_map: dict[str, str] | None = None,
) -> list[dict[str, Any]] | None:
    """Schema del primo mart pubblico, per i dataset mart-only.

    Un compose mart-only non ha clean: senza questo, il dataset resta senza
    colonne nel registry e ``join_suggestions`` non può usarlo (nessuna chiave
    semantica). Si legge la **prima tabella mart non-interna** dichiarata, che
    nei compose è la tabella-card (``mart_hub``, ``mart_legal_nodes``,
    ``mart_partecipate_entities``).

    Returns:
        Colonne del catalogo, o None se nessun parquet mart è presente.
    """
    from toolkit.core.paths import layer_dataset_dir, layer_year_dir

    root = getattr(manifest.cfg, "root", None)
    dataset = getattr(manifest.cfg, "dataset", None)
    if root is None or not dataset:
        return None

    for table in manifest.mart_tables:
        name = table.get("name")
        if not name or table.get("internal"):
            continue
        if table.get("years"):
            path = layer_dataset_dir(root, "mart", dataset) / f"{name}.parquet"
        else:
            if not manifest.years:
                return None
            path = layer_year_dir(root, "mart", dataset, max(manifest.years)) / f"{name}.parquet"
        if path.is_file():
            columns = parquet_columns(
                path,
                alias_map,
                memory_limit=memory_limit_for(manifest.cfg),
            )
            if columns:
                return columns
    return None
