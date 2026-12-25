"""Clean read configuration resolution.

Responsible for resolving clean.read contract from:
- explicit clean.read config
- suggested_read.yml hints from raw profiling (o derivato da raw_profile.json)
- merging and normalising into a unified read config

Does NOT handle runtime read execution (see duckdb_read.py).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none, read_yaml
from toolkit.core.csv_read import (
    READ_SELECTION_KEYS,
    READ_SOURCE_MODES,
    filter_suggested_format_keys,
    merge_read_cfg,
)
from toolkit.core.paths import RAW_PROFILE, RAW_PROFILE_DIR, RAW_SUGGESTED_READ


def _read_source_mode(clean_cfg: dict[str, Any], logger=None) -> tuple[str, dict[str, Any]]:
    raw_read_cfg = clean_cfg.get("read")
    read_source = clean_cfg.get("read_source")
    explicit_cfg: dict[str, Any] = {}

    if raw_read_cfg is None:
        pass
    elif isinstance(raw_read_cfg, dict):
        explicit_cfg = dict(raw_read_cfg)
        nested_source = explicit_cfg.pop("source", None)
        if nested_source is not None:
            read_source = nested_source
    else:
        raise ValueError("clean.read must be a mapping (dict)")

    normalized_source = str(read_source or "auto")
    if normalized_source not in READ_SOURCE_MODES:
        raise ValueError("clean.read source must be one of: auto, config_only")

    return normalized_source, explicit_cfg


def _split_read_cfg(explicit_cfg: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    selection_cfg = dict(explicit_cfg)
    relation_overrides = {
        key: value for key, value in explicit_cfg.items() if key not in READ_SELECTION_KEYS
    }
    return selection_cfg, relation_overrides


def resolve_read_overrides(clean_cfg: dict[str, Any]) -> tuple[str, dict[str, Any]]:
    """Restituisce ``(read_source, relation_overrides)`` dal blocco ``clean``.

    Serve ai consumer che leggono lo stesso CSV fuori dal layer CLEAN (es.
    ``run preflight``): prendono la config del dataset, non lo sniff auto.
    Le chiavi di selezione (``mode``, ``include``, ``glob``, ...) restano fuori
    dal read config relazionale.
    """
    normalized_source, explicit_cfg = _read_source_mode(clean_cfg or {})
    _, relation_overrides = _split_read_cfg(explicit_cfg)
    return normalized_source, relation_overrides


def clean_cfg_with_year_read_override(
    clean_cfg: dict[str, Any] | None,
    year: int,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Applica ``clean.read_by_year[year]`` a ``clean.read``.

    Regola unica condivisa tra CLEAN e profiling RAW: l'override dell'anno si
    somma a ``clean.read`` (vince sulle chiavi omonime) senza mutare l'input.
    Restituisce ``(clean_cfg_effettivo, override_applicato)``.
    """
    effective = clean_cfg or {}
    override = (effective.get("read_by_year") or {}).get(str(year))
    if not isinstance(override, dict) or not override:
        return effective, None
    merged = dict(effective.get("read") or {})
    merged.update(override)
    return {**effective, "read": merged}, dict(override)


def load_suggested_read(raw_year_dir: Path) -> dict[str, Any] | None:
    # 1. raw_profile.json (ricco, da DuckDB profiling) — priorità massima
    raw_profile_path = raw_year_dir / RAW_PROFILE_DIR / RAW_PROFILE
    raw_profile = read_json_or_none(raw_profile_path) if raw_profile_path.exists() else None
    if raw_profile is not None:
        from toolkit.profile.raw import build_suggested_read_cfg

        derived = build_suggested_read_cfg(raw_profile)
        if derived:
            return dict(derived)

    # 2. Fallback legacy: suggested_read.yml (versione povera, sniff leggero)
    suggested_path = raw_year_dir / RAW_PROFILE_DIR / RAW_SUGGESTED_READ
    if suggested_path.exists():
        payload = read_yaml(suggested_path)
        if isinstance(payload, dict):
            clean_cfg = payload.get("clean")
            if isinstance(clean_cfg, dict):
                read_cfg = clean_cfg.get("read")
                if isinstance(read_cfg, dict):
                    return dict(read_cfg)

    return None


def filter_suggested_read(cfg: dict[str, Any] | None) -> dict[str, Any]:
    return filter_suggested_format_keys(cfg)


def resolve_clean_read_cfg(
    raw_year_dir: Path,
    clean_cfg: dict[str, Any],
    logger=None,
) -> tuple[dict[str, Any], dict[str, Any], list[str]]:
    normalized_source, explicit_cfg = _read_source_mode(clean_cfg, logger)
    selection_cfg, relation_overrides = _split_read_cfg(explicit_cfg)

    suggested_cfg = load_suggested_read(raw_year_dir)
    filtered_suggested = filter_suggested_read(suggested_cfg)
    if normalized_source == "auto" and filtered_suggested and logger is not None:
        _src = (
            "raw_profile.json"
            if (raw_year_dir / RAW_PROFILE_DIR / RAW_PROFILE).exists()
            else "suggested_read.yml"
        )
        logger.info(
            "CLEAN read hints loaded from %s: %s",
            _src,
            json.dumps(filtered_suggested, ensure_ascii=False, sort_keys=True),
        )

    merged_relation_cfg, params_source = merge_read_cfg(
        source=normalized_source,
        suggested=suggested_cfg,
        overrides=relation_overrides,
    )

    return selection_cfg, merged_relation_cfg, params_source
