"""Configurazione DuckDB per-dataset (E).

Unico punto per trasformare ``cfg.duckdb.memory_limit`` nel ``config`` di
``safe_connect``. Precedenza effettiva: dataset > env (``DUCKDB_MEMORY_LIMIT``)
> default del Lab, perché ``safe_connect(config=...)`` sovrascrive i default.
"""

from __future__ import annotations

from typing import Any


def duckdb_config_for_limit(memory_limit: str | None) -> dict[str, Any] | None:
    """``{"memory_limit": ...}`` se il limite è valorizzato, altrimenti ``None``."""
    if memory_limit is None:
        return None
    value = str(memory_limit).strip()
    if not value:
        return None
    return {"memory_limit": value}


def duckdb_config_for(cfg: Any) -> dict[str, Any] | None:
    """Config DuckDB da ``cfg.duckdb.memory_limit`` (``None`` se assente)."""
    duckdb_cfg = getattr(cfg, "duckdb", None)
    memory_limit = getattr(duckdb_cfg, "memory_limit", None) if duckdb_cfg is not None else None
    return duckdb_config_for_limit(memory_limit)


def memory_limit_for(cfg: Any) -> str | None:
    """Solo il valore ``memory_limit`` del dataset, o ``None``."""
    config = duckdb_config_for(cfg)
    if not config:
        return None
    value = config.get("memory_limit")
    return str(value) if value else None
