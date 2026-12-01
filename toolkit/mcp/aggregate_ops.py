"""Consolidated MCP tools for layer query and dataset status.

Questi tool aggregati delegano al backend condiviso ``toolkit.cli.layer_ops``.
CLI e MCP condividono la stessa implementazione.

I tool granulari inspect_paths/schema/profile sono stati rimossi
come tool MCP (coperti da toolkit_layer e toolkit_status).
Le funzioni condivise in cli/ restano invariate.
"""

from __future__ import annotations

from typing import Any

from lab_connectors.mcp.errors import ErrorCode

from toolkit.domain.layer import layer_query as _layer_query_core
from toolkit.mcp.errors import ToolkitClientError


def _get_impls():
    """Lazy import per evitare dipendenze circolari con server.py."""
    from toolkit.mcp.cli_adapter import inspect_paths as _inspect_paths
    from toolkit.mcp.schema_ops import (
        dataset_info as _dataset_info,
        review_readiness as _review_readiness,
        run_summary as _run_summary,
        summary as _summary,
    )

    return (
        _inspect_paths,
        _dataset_info,
        _review_readiness,
        _run_summary,
        _summary,
    )


# ---------------------------------------------------------------------------
# toolkit_layer — layer query unificato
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
) -> dict[str, Any]:
    """Query unificata su layer RAW/CLEAN/MART (solo workspace locale).

    Delega al backend condiviso ``toolkit.cli.layer_ops``.

    Due modalita':
    - Pipeline: ``config_path`` + layer → dataset locale
    - Catalogo: ``datasets`` (lista slug) → dataset pubblicati su GCS/workspace

    Args:
        config_path: Path a dataset.yml (pipeline mode).
        datasets: Lista slug (catalog mode, mut. esclusivo con config_path).
        layer: ``"raw"``, ``"clean"`` (default) o ``"mart"``.
        mode: ``"schema"``, ``"preview"``, ``"profile"``, ``"sql"``.
        year: Anno filtro.
        limit: Max righe.
        sql: Query SQL per mode=sql.
        mart_index: Indice tabella mart (solo pipeline mode, deprecato:
            usare ``mart_name``).
        mart_name: Nome tabella mart, pipeline mode (es ``"mart_top_sa"``).
        table: Nome tabella mart, catalog mode (es ``"mart_top_sa"``).
        dry_run: Se True (mode=sql), valida lo scope SQL e fa EXPLAIN senza eseguire.

    Raises:
        ToolkitClientError: se parametri invalidi o file non trovato.
    """
    # Pipeline mode: risolvi config_path
    if config_path and not datasets:
        from pathlib import Path
        from toolkit.mcp.path_safety import _safe_path

        try:
            resolved_path: Path = _safe_path(config_path)
        except ToolkitClientError:
            resolved_path = Path(config_path)
        config_path = str(resolved_path)

    try:
        return _layer_query_core(
            config_path=config_path,
            datasets=datasets,
            layer=layer,
            mode=mode,
            year=year,
            limit=limit,
            sql=sql,
            mart_index=mart_index,
            mart_name=mart_name,
            table=table,
            dry_run=dry_run,
            # Contratto del server MCP toolkit: solo workspace locale.
            # Per i dataset pubblicati c'è dcl-mcp (gcs_query), che lo dice.
            source="workspace",
        )
    except ValueError as exc:
        raise ToolkitClientError(str(exc), code=ErrorCode.INVALID_PARAMS) from exc
    except FileNotFoundError as exc:
        raise ToolkitClientError(str(exc), code=ErrorCode.PARQUET_NOT_FOUND) from exc


# ---------------------------------------------------------------------------
# toolkit_status — stato dataset unificato
# ---------------------------------------------------------------------------


def dataset_status(
    config_path: str,
    year: int | None = None,
    *,
    since: str | None = None,
    until: str | None = None,
) -> dict[str, Any]:
    """Stato completo di un dataset: percorso, run, validation, info.

    Aggrega in una chiamata: paths_info + summary + readiness + run_stats + info.

    Args:
        config_path: Path a dataset.yml o slug del dataset.
        year: Anno del dataset. Se omesso usa l'ultimo anno configurato.
        since: Opzionale, ISO datetime lower bound per run_stats.
        until: Opzionale, ISO datetime upper bound per run_stats.

    Returns:
        Dict con sezioni: paths_info, summary, readiness, run_stats, info.
    """
    (
        _inspect_paths,
        _dataset_info,
        _review_readiness,
        _run_summary,
        _summary,
    ) = _get_impls()

    return {
        "paths_info": _inspect_paths(config_path, year=year),
        "summary": _summary(config_path, year=year),
        "readiness": _review_readiness(config_path, year=year),
        "run_stats": _run_summary(config_path, year=year, since=since, until=until),
        "info": _dataset_info(config_path),
    }
