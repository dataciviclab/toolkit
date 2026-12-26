"""Adapter di dominio per il profiler tabellare: RAW, CLEAN e MART.

Tutti e tre i layer passano dallo stesso contratto (``TableProfile``) e dallo
stesso engine DuckDB in ``core.layer_profile``. Qui vive solo la risoluzione
dei path/relazioni e la provenienza; nessun parser o regola di profiling nuovo.
"""

from __future__ import annotations

import time
from dataclasses import replace
from pathlib import Path
from typing import Any, Sequence

from lab_connectors.duckdb import safe_connect

from toolkit.clean.read_config import clean_cfg_with_year_read_override
from toolkit.core.config import ensure_dict, load_config
from toolkit.core.duckdb_config import duckdb_config_for, memory_limit_for
from toolkit.core.constants import RAW_INPUT_VIEW
from toolkit.core.layer_profile import (
    ColumnSpec,
    ProfileOptions,
    TableProfile,
    profile_parquet,
    profile_table,
)
from toolkit.core.logging import get_logger
from toolkit.core.paths import layer_year_dir
from toolkit.domain.common import iter_years
from toolkit.domain.path_resolver import mart_output_path, payload_for_year
from toolkit.profile.raw import create_raw_relation_for_profile

VALID_LAYERS = ("raw", "clean", "mart")


def _coerce_cfg(config: Any) -> Any:
    if isinstance(config, (str, Path)):
        return load_config(str(config))
    return config


def _resolve_year(cfg: Any, year: int | None) -> int:
    years = list(getattr(cfg, "years", None) or [])
    if not years:
        raise ValueError("dataset.yml senza years: impossibile determinare l'anno")
    target = int(year) if year is not None else max(years)
    iter_years(cfg, target)
    return target


def _display_path(path: Path, root: Path) -> str:
    try:
        return path.resolve().relative_to(root.resolve()).as_posix()
    except ValueError:
        return str(path)


def _with_primary_keys(options: ProfileOptions | None, primary_key: Any) -> ProfileOptions:
    opts = options if options is not None else ProfileOptions()
    if not isinstance(opts, ProfileOptions):
        raise TypeError("options deve essere un ProfileOptions")
    if opts.primary_keys:
        return opts
    keys = tuple(str(col) for col in (primary_key or []) if str(col))
    if not keys:
        return opts
    return replace(opts, primary_keys=(keys,))


def _clean_primary_key(cfg: Any) -> list[str]:
    validate = getattr(cfg.clean, "validate", None)
    return list(getattr(validate, "primary_key", None) or [])


def _mart_primary_key(cfg: Any, table_name: str) -> list[str]:
    validate = getattr(cfg.mart, "validate", None)
    rules = getattr(validate, "table_rules", None) or {}
    rule = rules.get(table_name) if hasattr(rules, "get") else None
    if isinstance(rule, dict):
        return list(rule.get("primary_key") or [])
    return list(getattr(rule, "primary_key", None) or [])


def _profile_raw_layer(
    cfg: Any,
    year: int,
    options: ProfileOptions | None,
    columns: Sequence[ColumnSpec] | None,
) -> tuple[TableProfile, dict[str, float]]:
    if getattr(cfg, "is_mart_only", False) or getattr(cfg, "raw_disabled", False):
        raise ValueError("layer raw non applicabile alla configurazione (raw.enabled: false)")
    root = Path(cfg.root)
    raw_dir = layer_year_dir(root, "raw", cfg.dataset, year)
    clean_cfg, _ = clean_cfg_with_year_read_override(ensure_dict(cfg.clean) or {}, year)
    read_cfg = clean_cfg.get("read")
    read_mode = str(clean_cfg.get("read_mode") or "fallback")
    logger = get_logger(level="WARNING")

    started = time.perf_counter()
    with safe_connect(config=duckdb_config_for(cfg)) as con:
        selected, _effective_cfg, info = create_raw_relation_for_profile(
            con,
            raw_dir,
            cfg.dataset,
            year,
            read_cfg,
            read_mode=read_mode,
            root=root,
            logger=logger,
        )
        prepared = time.perf_counter()
        source = {
            "dir": _display_path(raw_dir, root),
            "files": [path.name for path in selected],
            "kind": "raw",
            "read_mode": read_mode,
            "read_source": getattr(info, "source", None),
        }
        profile = profile_table(
            con,
            RAW_INPUT_VIEW,
            columns=columns,
            options=options,
            layer="raw",
            dataset=cfg.dataset,
            year=year,
            table=None,
            source=source,
        )
        finished = time.perf_counter()
    timings = {
        "prepare_seconds": round(prepared - started, 6),
        "profile_seconds": round(finished - prepared, 6),
        "total_seconds": round(finished - started, 6),
    }
    return profile, timings


def _profile_clean_layer(
    cfg: Any,
    year: int,
    options: ProfileOptions | None,
    columns: Sequence[ColumnSpec] | None,
) -> tuple[TableProfile, dict[str, float]]:
    if getattr(cfg, "is_mart_only", False):
        raise ValueError("layer clean non applicabile alla configurazione (assente clean.sql)")
    started = time.perf_counter()
    payload = payload_for_year(cfg, year, include_publication=False)
    clean_output = (payload.get("paths") or {}).get("clean", {}).get("output")
    if not clean_output:
        raise FileNotFoundError(f"Nessun output CLEAN configurato per {cfg.dataset}/{year}")
    path = Path(clean_output)
    if not path.is_file():
        raise FileNotFoundError(f"Parquet CLEAN non trovato: {path}")
    root = Path(cfg.root)
    opts = _with_primary_keys(options, _clean_primary_key(cfg))
    source = {"kind": "clean_parquet", "path": _display_path(path, root)}
    prepared = time.perf_counter()
    profile = profile_parquet(
        path,
        options=opts,
        columns=columns,
        layer="clean",
        dataset=cfg.dataset,
        year=year,
        table=None,
        source=source,
        memory_limit=memory_limit_for(cfg),
    )
    finished = time.perf_counter()
    timings = {
        "prepare_seconds": round(prepared - started, 6),
        "profile_seconds": round(finished - prepared, 6),
        "total_seconds": round(finished - started, 6),
    }
    return profile, timings


def _profile_mart_layer(
    cfg: Any,
    year: int,
    table: str | None,
    options: ProfileOptions | None,
    columns: Sequence[ColumnSpec] | None,
) -> tuple[TableProfile, dict[str, float]]:
    started = time.perf_counter()
    tables = list(getattr(cfg.mart, "tables", None) or [])
    if not tables:
        raise ValueError("layer mart non applicabile: nessuna tabella MART configurata")
    names = [str(getattr(t, "name", "")) for t in tables if getattr(t, "name", None)]
    if table is None:
        if len(names) != 1:
            raise ValueError(
                "Specificare table per il layer mart. Disponibili: " + ", ".join(names)
            )
        table_name = names[0]
    else:
        table_name = str(table)
        if table_name not in names:
            raise ValueError(
                f"Tabella MART '{table_name}' non dichiarata. Disponibili: {', '.join(names)}"
            )
    table_cfg = next(t for t in tables if getattr(t, "name", None) == table_name)
    path = mart_output_path(cfg, year, table_name)
    if not path.is_file():
        raise FileNotFoundError(f"Parquet MART non trovato: {path}")
    years = list(getattr(table_cfg, "years", None) or [])
    root = Path(cfg.root)
    source: dict[str, Any] = {
        "kind": "mart_parquet",
        "layout": "flat" if years else "year",
        "path": _display_path(path, root),
    }
    if years:
        source["years"] = years
    opts = _with_primary_keys(options, _mart_primary_key(cfg, table_name))
    prepared = time.perf_counter()
    profile = profile_parquet(
        path,
        options=opts,
        columns=columns,
        layer="mart",
        dataset=cfg.dataset,
        year=year,
        table=table_name,
        source=source,
        memory_limit=memory_limit_for(cfg),
    )
    finished = time.perf_counter()
    timings = {
        "prepare_seconds": round(prepared - started, 6),
        "profile_seconds": round(finished - prepared, 6),
        "total_seconds": round(finished - started, 6),
    }
    return profile, timings


def profile_layer_timed(
    config: Any,
    layer: str,
    *,
    year: int | None = None,
    table: str | None = None,
    options: ProfileOptions | None = None,
    columns: Sequence[ColumnSpec] | None = None,
) -> tuple[TableProfile, dict[str, float]]:
    """Come ``profile_layer`` ma restituisce anche i tempi separati."""
    cfg = _coerce_cfg(config)
    layer_norm = str(layer).strip().lower()
    if layer_norm not in VALID_LAYERS:
        raise ValueError(
            f"layer deve essere uno tra: {', '.join(VALID_LAYERS)} (ricevuto: {layer})"
        )
    if options is not None and not isinstance(options, ProfileOptions):
        raise TypeError("options deve essere un ProfileOptions")
    target_year = _resolve_year(cfg, year)

    if layer_norm == "raw":
        return _profile_raw_layer(cfg, target_year, options, columns)
    if layer_norm == "clean":
        return _profile_clean_layer(cfg, target_year, options, columns)
    return _profile_mart_layer(cfg, target_year, table, options, columns)


def profile_layer(
    config: Any,
    layer: str,
    *,
    year: int | None = None,
    table: str | None = None,
    options: ProfileOptions | None = None,
    columns: Sequence[ColumnSpec] | None = None,
) -> TableProfile:
    """Profila un layer del dataset usando il contratto unico ``TableProfile``.

    Args:
        config: path a ``dataset.yml`` o oggetto config già caricato.
        layer: ``raw``, ``clean`` o ``mart``.
        year: anno; default l'ultimo configurato.
        table: nome tabella MART (obbligatorio se MART ha più tabelle).
        options: opzioni del profiler (standard/deep).
        columns: specifiche colonna esplicite opzionali.
    """
    profile, _timings = profile_layer_timed(
        config,
        layer,
        year=year,
        table=table,
        options=options,
        columns=columns,
    )
    return profile
