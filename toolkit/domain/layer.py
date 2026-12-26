"""Backend condiviso per query su layer RAW/CLEAN/MART.

Usato da:
- CLI ``toolkit inspect config`` (via ``config_ops.py``)

Supporta due modalita' di indirizzamento:
- ``config_path``: dataset locale (pipeline mode)
- ``datasets``: lista slug risolti via CatalogResolver (catalog mode)
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect
from toolkit.core.config import load_config
from toolkit.core.duckdb_shape import parquet_preview
from toolkit.core.io import read_json_or_none, read_yaml
from toolkit.core.paths import RAW_PROFILE, RAW_SUGGESTED_READ
from toolkit.domain.inspect_utils import _read_parquet_preview
from toolkit.core.duckdb_config import duckdb_config_for_limit, memory_limit_for
from toolkit.core.publication import assert_published_file
from toolkit.domain.path_resolver import payload_for_year as _payload_for_year

# ---------------------------------------------------------------------------
# Costanti
# ---------------------------------------------------------------------------

VALID_LAYERS: set[str] = {"raw", "clean", "mart"}
VALID_MODES: set[str] = {"schema", "preview", "profile", "sql"}
SQL_SCOPE_BLOCKED_KEYWORDS = {
    "ALTER",
    "ATTACH",
    "CALL",
    "COPY",
    "CREATE",
    "DELETE",
    "DETACH",
    "DROP",
    "EXPORT",
    "IMPORT",
    "INSERT",
    "INSTALL",
    "LOAD",
    "MERGE",
    "REPLACE",
    "TRUNCATE",
    "UPDATE",
    "VACUUM",
}
MAX_ROWS_HARD_CAP = 500


# ---------------------------------------------------------------------------
# Helper path (pipeline mode)
# ---------------------------------------------------------------------------


def _resolve_clean_path(cfg: Any, year: int) -> Path:
    paths = _payload_for_year(cfg, year, include_publication=False)
    parquet_str = paths["paths"]["clean"].get("output")
    if not parquet_str:
        raise FileNotFoundError("Nessun output clean configurato")
    return Path(parquet_str)


def _resolve_mart_path(
    cfg: Any, year: int, mart_index: int = 0, mart_name: str | None = None
) -> Path:
    paths = _payload_for_year(cfg, year, include_publication=False)
    outputs = paths["paths"]["mart"].get("outputs") or []
    if not outputs:
        raise FileNotFoundError("Nessun output mart configurato")
    if mart_name:
        name = str(mart_name).strip()
        for output in outputs:
            if Path(output).stem == name:
                return Path(output)
        available = ", ".join(sorted(Path(p).stem for p in outputs))
        raise ValueError(
            f"Tabella mart '{name}' non dichiarata in dataset.yml: disponibili {available}"
        )
    if mart_index < 0 or mart_index >= len(outputs):
        raise ValueError(f"Indice mart {mart_index} non valido: {len(outputs)} output disponibili")
    return Path(outputs[mart_index])


def _resolve_raw_dir(cfg: Any, year: int) -> tuple[Path, dict[str, Any]]:
    paths = _payload_for_year(cfg, year, include_publication=False)
    raw_dir = Path(paths["paths"]["raw"]["dir"])
    return raw_dir, paths


# ---------------------------------------------------------------------------
# Scope validation (catalog mode)
# ---------------------------------------------------------------------------


def _validate_sql_scope(sql: str, allowed_tables: set[str]) -> str:
    """Valida che l'SQL utente sia safe e referenzi solo tabelle consentite.

    Args:
        sql: SQL da validare.
        allowed_tables: Nomi CTE/tabella consentiti (es ``{"data"}``
            o ``{"anac_bandi_gara", "popolazione_istat"}``).

    Returns:
        SQL pulito (stripped).

    Raises:
        ValueError: se la validazione fallisce.
    """
    sql = sql.strip()
    if not sql:
        raise ValueError("SQL vuoto")

    # Solo SELECT o WITH consentiti
    upper = sql.upper().strip()
    if not (upper.startswith("SELECT") or upper.startswith("WITH")):
        raise ValueError("Solo query SELECT o WITH sono consentite")

    # Blocca keyword DDL/DML
    stripped = _strip_sql_comments_and_strings(sql)
    for kw in SQL_SCOPE_BLOCKED_KEYWORDS:
        pattern = re.compile(rf"\b{kw}\b", re.IGNORECASE)
        if pattern.search(stripped):
            raise ValueError(f"Keyword non consentita nell'SQL: {kw}")

    # Blocca read_parquet/read_csv nell'SQL utente (bypass CTE)
    blocked_funcs = {"read_parquet", "read_csv", "read_csv_auto"}
    for func in blocked_funcs:
        pattern = re.compile(rf"\b{func}\s*\(", re.IGNORECASE)
        if pattern.search(stripped):
            raise ValueError(f"Funzione non consentita nell'SQL: {func}")

    # Blocca riferimenti a tabelle non consentite
    from_pattern = re.compile(
        r"""
        \bFROM\b           # FROM keyword
        \s+                # spazio
        (?:                # inizio gruppo tabella
          (?:"|')?         # quoting opzionale
          (?P<table>       # nome tabella
            [a-zA-Z_]\w*  # identifier
          )
          (?:"|')?         # quoting opzionale
          (?:\s+(?:AS\s+)?\w+)?  # alias opzionale
        )
        """,
        re.IGNORECASE | re.VERBOSE,
    )
    # Cerca anche nei JOIN
    join_pattern = re.compile(
        r"""
        \b(?:LEFT\s+|RIGHT\s+|INNER\s+|OUTER\s+|CROSS\s+|FULL\s+)?JOIN\s+
        (?:"|')?(?P<table>[a-zA-Z_]\w*)(?:"|')?
        """,
        re.IGNORECASE | re.VERBOSE,
    )

    for pattern in (from_pattern, join_pattern):
        for match in pattern.finditer(stripped):
            table = match.group("table")
            if table.upper() not in {t.upper() for t in allowed_tables}:
                raise ValueError(
                    f"Riferimento a tabella non consentita: '{table}'. "
                    f"Tabelle consentite: {', '.join(sorted(allowed_tables))}"
                )

    return sql


def _strip_sql_comments_and_strings(sql: str) -> str:
    """Rimuove commenti SQL e stringhe letterali per ispezione."""
    # Commenti -- e /* */
    sql = re.sub(r"--[^\n]*", "", sql)
    sql = re.sub(r"/\*.*?\*/", "", sql, flags=re.DOTALL)
    # Stringhe (sostituisce con spazio)
    sql = re.sub(r"'[^']*'", " ", sql)
    sql = re.sub(r'"[^"]*"', " ", sql)
    return sql


# ---------------------------------------------------------------------------
# Schema mode
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# Profile mode (raw only)
# ---------------------------------------------------------------------------


def raw_profile(config_path: str, year: int | None = None) -> dict[str, Any]:
    """Legge il profilo raw (raw_profile.json o suggested_read.yml)."""
    cfg = load_config(config_path)
    if year is None:
        year = max(cfg.years) if cfg.years else 0
    paths = _payload_for_year(cfg, year, include_publication=False)
    raw_dir = Path(paths["paths"]["raw"]["dir"])
    profile_path = raw_dir / "_profile"
    raw_profile_json = profile_path / RAW_PROFILE
    suggested_read_yml = profile_path / RAW_SUGGESTED_READ

    if raw_profile_json.exists():
        profile = read_json_or_none(raw_profile_json) or {}
    elif suggested_read_yml.exists():
        raw_yaml = read_yaml(suggested_read_yml)
        clean_section = raw_yaml.get("clean", {}) if isinstance(raw_yaml, dict) else {}
        read_section = clean_section.get("read", {}) if isinstance(clean_section, dict) else {}
        profile = {
            "dataset": None,
            "year": None,
            "encoding_suggested": read_section.get("encoding"),
            "delim_suggested": read_section.get("delim"),
            "decimal_suggested": read_section.get("decimal"),
            "skip_suggested": read_section.get("skip"),
            "robust_read_suggested": None,
            "columns_raw": None,
            "columns_norm": None,
            "missingness_top": [],
            "mapping_suggestions": {},
            "warnings": [],
        }
    else:
        raise FileNotFoundError(
            f"Profilo raw non trovato in {profile_path}. "
            "Nessun file raw_profile.json ne suggested_read.yml. "
            "Rigeneralo con: toolkit inspect config -m profile -l raw --regenerate-profile"
        )

    return {
        "dataset": profile.get("dataset"),
        "year": profile.get("year"),
        "config_path": str(config_path),
        "profile_path": str(profile_path),
        "file_used": profile.get("file_used"),
        "read_hints": {
            "encoding": profile.get("encoding_suggested"),
            "delimiter": profile.get("delim_suggested"),
            "decimal": profile.get("decimal_suggested"),
            "skip": profile.get("skip_suggested"),
            "robust": profile.get("robust_read_suggested"),
        },
        "header_line": profile.get("header_line"),
        "columns": {
            "raw": profile.get("columns_raw") or [],
            "normalized": profile.get("columns_norm") or [],
            "count": len(profile.get("columns_raw") or []),
        },
        "missingness_top": profile.get("missingness_top", []),
        "mapping_suggestions": profile.get("mapping_suggestions", {}),
        "warnings": profile.get("warnings", []),
        "profile_exists": True,
    }


# ---------------------------------------------------------------------------
# Preview mode
# ---------------------------------------------------------------------------


def clean_preview(
    config_path: str,
    layer: str = "clean",
    mart_index: int = 0,
    year: int | None = None,
    limit: int = 10,
    mart_name: str | None = None,
) -> dict[str, Any]:
    """Preview dati da un parquet clean o mart."""
    cfg = load_config(config_path)
    if year is None:
        year = max(cfg.years) if cfg.years else 0
    paths = _payload_for_year(cfg, year, include_publication=False)

    if layer == "clean":
        parquet_path = _resolve_clean_path(cfg, year)
    elif layer == "mart":
        parquet_path = _resolve_mart_path(cfg, year, mart_index, mart_name)
    else:
        raise ValueError(f"layer deve essere 'clean' o 'mart', non '{layer}'")

    result = _read_parquet_preview(parquet_path, limit=limit, memory_limit=memory_limit_for(cfg))
    result.update(
        {
            "dataset": paths.get("dataset"),
            "year": paths.get("year"),
            "layer": layer,
            "config_path": str(config_path),
            "mart_name": parquet_path.stem if layer == "mart" else None,
        }
    )
    return result


def raw_preview(config_path: str, year: int | None = None, limit: int = 20) -> dict[str, Any]:
    """Preview del raw file primario di un dataset."""
    cfg = load_config(config_path)
    if year is None:
        year = max(cfg.years) if cfg.years else 0
    raw_dir, paths = _resolve_raw_dir(cfg, year)

    primary_file = (paths.get("raw_hints") or {}).get("primary_output_file")
    if not primary_file:
        raise FileNotFoundError("Nessun primary_output_file nel manifest raw")
    raw_file = raw_dir / primary_file
    if not raw_file.exists():
        raise FileNotFoundError(f"Raw file non trovato: {raw_file}")
    assert_published_file(raw_file, layer_dir=raw_dir)

    suffix = raw_file.suffix.lower()
    if suffix in (".csv", ".tsv", ".txt"):
        from toolkit.domain.profile import csv_preview as _csv_preview

        return _csv_preview(str(raw_file), limit=limit, memory_limit=memory_limit_for(cfg))
    elif suffix in (".xlsx", ".xls", ".ods"):
        return {
            "path": str(raw_file),
            "format": suffix.lstrip("."),
            "note": f"File binario {suffix.lstrip('.').upper()}. Usa mode='schema' per lo schema colonne.",
            "dataset": paths.get("dataset"),
            "year": paths.get("year"),
        }
    else:
        return {
            "path": str(raw_file),
            "format": suffix.lstrip("."),
            "note": f"Formato '{suffix}' non supportato per preview raw.",
            "dataset": paths.get("dataset"),
            "year": paths.get("year"),
        }


# ---------------------------------------------------------------------------
# SQL mode
# ---------------------------------------------------------------------------


def _resolve_datasets(
    datasets: list[str],
    layer: str,
    year: int | None,
    table: str | None = None,
    source: str = "all",
) -> dict[str, str]:
    """Risolve lista slug → dict {slug: parquet_url} via CatalogResolver.

    Converte URL ``s3://`` in ``https://storage.googleapis.com/``
    per evitare dipendenza dall'estensione httpfs di DuckDB.

    Args:
        datasets: Lista slug.
        layer: ``"clean"`` o ``"mart"``.
        year: Anno filtro.
        table: Nome tabella mart (es. ``"mart_top_sa"``). Match sul filename.
        source: ``"all"`` (workspace + GCS) o ``"workspace"`` (solo locale).

    Returns:
        Dict slug → url HTTPS del parquet.
    """
    _HTTPS_STORAGE = "https://storage.googleapis.com/"

    resolver = _get_catalog_resolver()
    resolved: dict[str, str] = {}
    for slug in datasets:
        files = resolver.resolve_slug(slug, layer=layer, year=year, table=table, source=source)
        if not files:
            raise FileNotFoundError(f"Slug '{slug}' non trovato (layer={layer})")
        url = files[0]["url"]
        if url.startswith("s3://"):
            url = _HTTPS_STORAGE + url[5:]  # s3:// < 5 len
        resolved[slug] = url
    return resolved


def _get_catalog_resolver():
    """Restituisce un CatalogResolver condiviso (lazy singleton)."""
    global _CATALOG_RESOLVER
    if _CATALOG_RESOLVER is None:
        from toolkit.domain.catalog import CatalogResolver

        _CATALOG_RESOLVER = CatalogResolver()
    return _CATALOG_RESOLVER


# Module-level singleton: condiviso tra le chiamate CLI per evitare scan ripetuti
_CATALOG_RESOLVER = None


def invalidate_catalog_resolver() -> None:
    """Invalida il CatalogResolver condiviso (utile post-run)."""
    global _CATALOG_RESOLVER
    _CATALOG_RESOLVER = None


def layer_sql(
    config_path: str | None = None,
    datasets: list[str] | None = None,
    layer: str = "clean",
    year: int | None = None,
    limit: int = 20,
    sql: str | None = None,
    mart_index: int = 0,
    mart_name: str | None = None,
    table: str | None = None,
    dry_run: bool = False,
    source: str = "all",
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Esegue SQL arbitrario su uno o piu' dataset.

    Args:
        config_path: Path a dataset.yml (pipeline mode).
            Mutuamente esclusivo con ``datasets``.
        datasets: Lista slug (catalog mode).
            Mutuamente esclusivo con ``config_path``.
        table: Nome tabella mart (es ``"mart_top_sa"``).
            Solo per catalog mode, layer=mart.
        layer: ``"raw"``, ``"clean"`` (default) o ``"mart"``.
        year: Anno filtro.
        limit: Max righe.
        sql: Query SQL. I dati sono disponibili come tabella ``data``
            (singolo dataset) o CTE col nome slug (multi dataset).
        mart_index: Indice tabella mart (solo pipeline mode, deprecato:
            usare ``mart_name``).
        mart_name: Nome tabella mart (es ``"mart_comuni"``).
        dry_run: Se True, valida lo scope SQL e fa EXPLAIN senza eseguire
            (stesso contratto del dry_run di clean-query).

    Returns:
        Risultato della query SQL, o ``{"valid", "plan"/"error"}`` con
        ``dry_run=True``.

    Raises:
        ValueError: se parametri invalidi o SQL non valido.
        FileNotFoundError: se dataset non trovato.
    """
    if not sql:
        raise ValueError("mode=sql richiede il parametro sql")
    if config_path and datasets:
        raise ValueError("Specificare solo uno tra config_path e datasets")
    if not config_path and not datasets:
        raise ValueError("Specificare config_path (pipeline) o datasets (catalogo)")

    limit = min(limit, MAX_ROWS_HARD_CAP)

    # ---- Catalog mode: risolvi slug → URL parquet ----
    if datasets:
        resolved = _resolve_datasets(datasets, layer=layer, year=year, table=table, source=source)
        # Scope validation: solo i CTE dichiarati
        allowed = set(resolved.keys())
        try:
            validated_sql = _validate_sql_scope(sql, allowed)
        except ValueError as exc:
            if dry_run:
                return {"valid": False, "error": str(exc), "dry_run": True}
            raise

        # Costruisci CTE per ogni dataset
        cte_defs = []
        for slug, url in resolved.items():
            cte_defs.append(f"{slug} AS (SELECT * FROM read_parquet(['{url}']))")
        cte = ", ".join(cte_defs)
        wrapped_sql = f"WITH {cte} {validated_sql}"

        # ── Dry run: EXPLAIN senza eseguire (contratto clean-query) ──
        if dry_run:
            try:
                with safe_connect(config=duckdb_config_for_limit(memory_limit)) as conn:
                    plan = conn.execute(f"EXPLAIN {wrapped_sql}").fetchone()
                plan_text = plan[1] if plan and len(plan) > 1 else (plan[0] if plan else None)
                return {
                    "valid": True,
                    "plan": str(plan_text)[:300] if plan_text else None,
                    "dry_run": True,
                }
            except Exception as exc:
                return {"valid": False, "error": str(exc)[:300], "dry_run": True}

        with safe_connect(config=duckdb_config_for_limit(memory_limit)) as conn:
            result = conn.execute(wrapped_sql).fetchall()
            columns = [d[0] for d in conn.description]

        return {
            "columns": columns,
            "rows": [dict(zip(columns, row)) for row in result[:limit]],
            "total_count": len(result),
            "truncated": len(result) > limit,
            "datasets": datasets,
            "layer": layer,
            "year": year,
            "mode": "sql",
        }

    # ---- Pipeline mode: config_path ----
    assert config_path is not None  # mypy: gia' verificato in layer_query
    cfg = load_config(config_path)
    if year is None:
        year = max(cfg.years) if cfg.years else 0

    cfg_memory_limit = memory_limit if memory_limit is not None else memory_limit_for(cfg)
    if layer == "raw":
        return _layer_sql_raw(config_path, cfg, year, sql, limit, memory_limit=cfg_memory_limit)

    if layer == "clean":
        parquet_path = _resolve_clean_path(cfg, year)
    elif layer == "mart":
        parquet_path = _resolve_mart_path(cfg, year, mart_index, mart_name)
    else:
        raise ValueError(f"layer deve essere 'raw', 'clean' o 'mart', non '{layer}'")

    if not parquet_path.exists():
        raise FileNotFoundError(
            f"Parquet {layer} non trovato: {parquet_path}. "
            f"Esegui 'toolkit run all -c {config_path}' per generarlo."
        )

    preview = parquet_preview(parquet_path, limit=limit, sql=sql, memory_limit=cfg_memory_limit)
    preview.update(
        {
            "dataset": cfg.dataset,
            "year": year,
            "layer": layer,
            "config_path": str(config_path),
            "mode": "sql",
        }
    )
    return preview


def _layer_sql_raw(
    config_path: str,
    cfg: Any,
    year: int,
    sql: str,
    limit: int,
    *,
    memory_limit: str | None = None,
) -> dict[str, Any]:
    """Esegue SQL su layer raw (CSV). Estratta per chiarezza tipi."""
    raw_dir, paths = _resolve_raw_dir(cfg, year)
    primary_file = (paths.get("raw_hints") or {}).get("primary_output_file")
    if not primary_file:
        raise FileNotFoundError("Nessun primary_output_file nel manifest raw")
    raw_file = raw_dir / primary_file
    if not raw_file.exists():
        raise FileNotFoundError(f"Raw file non trovato: {raw_file}")
    assert_published_file(raw_file, layer_dir=raw_dir)

    from toolkit.core.sql_utils import sql_literal as _sq

    source = f"read_csv_auto('{_sq(str(raw_file))}')"
    with safe_connect(config=duckdb_config_for_limit(memory_limit)) as con:
        con.execute(f"CREATE OR REPLACE VIEW data AS SELECT * FROM {source}")
        rows = con.execute(f"SELECT * FROM ({sql}) AS q LIMIT {limit + 1}").fetchall()
        # connection.description riflette le colonne dell'SQL eseguito,
        # non quelle raw — corretto anche per aggregazioni/alias
        col_names = [d[0] for d in con.description]
        columns_info = [{"name": str(d[0]), "type": str(d[1])} for d in con.description]
        preview = [dict(zip(col_names, row)) for row in rows[:limit]]

    return {
        "columns": columns_info,
        "column_count": len(columns_info),
        "row_count": len(rows),
        "preview": preview,
        "truncated": len(rows) > limit,
        "dataset": cfg.dataset,
        "year": year,
        "layer": "raw",
        "config_path": str(config_path),
        "mode": "sql",
    }


# ---------------------------------------------------------------------------
# Router principale
# ---------------------------------------------------------------------------


def layer_query(
    config_path: str | None = None,
    datasets: list[str] | None = None,
    layer: str = "clean",
    mode: str = "schema",
    year: int | None = None,
    limit: int = 20,
    sql: str | None = None,
    mart_index: int = 0,
    mart_name: str | None = None,
    table: str | None = None,
    dry_run: bool = False,
    source: str = "all",
) -> dict[str, Any]:
    """Query unificata su layer RAW/CLEAN/MART.

    Args:
        config_path: Path a dataset.yml (pipeline mode).
        datasets: Lista slug (catalog mode, mut. esclusivo con config_path).
        layer: ``"raw"``, ``"clean"`` (default) o ``"mart"``.
        mode: ``"schema"``, ``"preview"``, ``"profile"``, ``"sql"``.
        year: Anno filtro.
        limit: Max righe in preview/sql.
        sql: Query SQL per mode=sql.
        mart_index: Indice tabella mart (solo pipeline mode, deprecato:
            usare ``mart_name``).
        mart_name: Nome tabella mart (es ``"mart_comuni"``).
        dry_run: Se True e mode=sql, valida lo scope + EXPLAIN senza eseguire.

    Raises:
        ValueError: se layer/mode non validi.
    """
    if config_path and datasets:
        raise ValueError("Specificare solo uno tra config_path e datasets")
    use_catalog = datasets is not None

    if not use_catalog and not config_path:
        raise ValueError("Specificare config_path (pipeline) o datasets (catalogo)")

    safe_layer = layer.strip().lower()
    safe_mode = mode.strip().lower() if isinstance(mode, str) else mode

    if safe_layer not in VALID_LAYERS:
        raise ValueError(
            f"layer deve essere uno tra: {', '.join(sorted(VALID_LAYERS))} (ricevuto: {layer})"
        )
    if safe_mode not in VALID_MODES:
        raise ValueError(
            f"mode deve essere uno tra: {', '.join(sorted(VALID_MODES))} (ricevuto: {mode})"
        )
    if safe_mode == "sql" and not sql:
        raise ValueError("mode=sql richiede il parametro sql (es. sql='SELECT * FROM data')")

    # --- Catalog mode: solo SQL supportato ---
    if use_catalog:
        if safe_mode != "sql":
            raise ValueError(
                f"Catalog mode (datasets) supporta solo mode='sql'. "
                f"Usa config_path per mode='{safe_mode}'."
            )
        return layer_sql(
            config_path=None,
            datasets=datasets,
            layer=safe_layer,
            year=year,
            limit=limit,
            sql=sql,
            table=table,
            dry_run=dry_run,
            source=source,
        )

    if safe_mode == "profile" and safe_layer != "raw":
        raise ValueError(f"mode=profile e' valido solo per layer=raw (ricevuto: layer={layer})")

    # --- Pipeline mode ---
    assert config_path is not None  # garantito dal guard sopra
    if safe_mode == "schema":
        from toolkit.domain.schema import show_schema as _show_schema

        return _show_schema(config_path, layer=safe_layer, year=year)
    if safe_mode == "profile":
        return raw_profile(config_path, year=year)
    if safe_mode == "preview":
        if safe_layer == "raw":
            return raw_preview(config_path, year=year, limit=limit)
        return clean_preview(
            config_path,
            layer=safe_layer,
            mart_index=mart_index,
            mart_name=mart_name,
            year=year,
            limit=limit,
        )
    if safe_mode == "sql":
        return layer_sql(
            config_path=config_path,
            source=source,
            datasets=None,
            layer=safe_layer,
            year=year,
            limit=limit,
            sql=sql,
            mart_index=mart_index,
            mart_name=mart_name,
        )

    raise RuntimeError(f"mode non gestito: {safe_mode}")
