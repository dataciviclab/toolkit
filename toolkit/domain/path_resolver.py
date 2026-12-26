"""Path resolver — costruisce path e payload diagnostici per dataset/year.

Estratto da ``toolkit.cli.inspect._helpers`` per eliminare la dipendenza
``domain → cli/``. Funzioni di pura logica di dominio.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from toolkit.core.config import ensure_dict
from toolkit.core.metadata import read_layer_metadata
from toolkit.core.paths import (
    METADATA,
    RAW_PROFILE_DIR,
    RAW_SUGGESTED_READ,
    layer_dataset_dir,
    layer_year_dir,
)
from toolkit.core.publication import verify_publication
from toolkit.core.run_records import get_run_dir, latest_run
from toolkit.core.support import resolve_support_payloads
from toolkit.profile.raw import load_raw_profile_status


def _raw_output_paths(root: Path, dataset: str, year: int) -> dict[str, Any]:
    raw_dir = layer_year_dir(root, "raw", dataset, year)
    return {
        "dir": str(raw_dir),
        "metadata": str(raw_dir / METADATA),
        "validation": None,
    }


def _clean_output_path(root: Path, dataset: str, year: int) -> Path:
    return layer_year_dir(root, "clean", dataset, year) / f"{dataset}_{year}_clean.parquet"


def _clean_paths(root: Path, dataset: str, year: int) -> dict[str, Any]:
    clean_dir = layer_year_dir(root, "clean", dataset, year)
    return {
        "dir": str(clean_dir),
        "output": str(_clean_output_path(root, dataset, year)),
        "metadata": str(clean_dir / METADATA),
        "validation": None,
    }


def _mart_output_paths(root: Path, year_dir: Path, dataset: str, tables: list[Any]) -> list[Path]:
    result: list[Path] = []
    # Le tabelle multi-year (mart.tables[].years) vengono scritte a livello
    # dataset (data/mart/{dataset}/{name}.parquet), NON nel dir per-anno:
    # il path deve rifletterlo, altrimenti readiness/summary segnalano
    # mart_outputs_missing anche quando gli output esistono (issue #445).
    dataset_mart_dir = layer_dataset_dir(root, "mart", dataset)
    for table in tables:
        if isinstance(table, dict):
            name = table.get("name")
            is_multi_year = bool(table.get("years"))
        elif hasattr(table, "name"):
            name = table.name
            is_multi_year = bool(getattr(table, "years", None))
        else:
            continue
        if not name:
            continue
        if is_multi_year:
            result.append(dataset_mart_dir / f"{name}.parquet")
        else:
            result.append(year_dir / f"{name}.parquet")
    return result


def mart_output_path(cfg, year: int, table_name: str) -> Path:
    """Path del parquet MART per una tabella (annuale o flat multi-anno)."""
    tables = list(getattr(cfg.mart, "tables", None) or [])
    available = [str(getattr(t, "name", "")) for t in tables if getattr(t, "name", None)]
    match = [t for t in tables if getattr(t, "name", None) == table_name]
    if not match:
        raise ValueError(
            f"Tabella MART '{table_name}' non dichiarata. Disponibili: {', '.join(available) or '—'}"
        )
    root = Path(cfg.root)
    mart_dir = layer_year_dir(root, "mart", cfg.dataset, year)
    paths = _mart_output_paths(root, mart_dir, cfg.dataset, match)
    if not paths:
        raise ValueError(f"Path MART non risolvibile per tabella '{table_name}'")
    return paths[0]


def _mart_paths(
    root: Path, dataset: str, year: int, tables: list[dict[str, Any]]
) -> dict[str, Any]:
    mart_dir = layer_year_dir(root, "mart", dataset, year)
    return {
        "dir": str(mart_dir),
        "outputs": [str(path) for path in _mart_output_paths(root, mart_dir, dataset, tables)],
        "metadata": str(mart_dir / METADATA),
        "validation": None,
    }


def _not_applicable_publication() -> dict[str, Any]:
    return {
        "status": "not_applicable",
        "errors": [],
        "warnings": [],
        "checked": 0,
        "outputs": [],
    }


def _combine_publication(checks: list[dict[str, Any]]) -> dict[str, Any]:
    errors: list[str] = []
    warnings: list[str] = []
    outputs: list[dict[str, Any]] = []
    checked = 0
    statuses: list[str] = []
    for check in checks:
        statuses.append(str(check.get("status") or ""))
        errors.extend(str(item) for item in check.get("errors") or [])
        warnings.extend(str(item) for item in check.get("warnings") or [])
        checked += int(check.get("checked") or 0)
        for entry in check.get("outputs") or []:
            if isinstance(entry, dict):
                outputs.append(dict(entry))
    if "incoherent" in statuses:
        status = "incoherent"
    elif "valid" in statuses:
        status = "valid"
    elif "legacy" in statuses:
        status = "legacy"
    else:
        status = "missing_metadata"
    return {
        "status": status,
        "errors": errors,
        "warnings": warnings,
        "checked": checked,
        "outputs": outputs,
    }


def payload_for_year(
    cfg,
    year: int,
    *,
    include_publication: bool = True,
) -> dict[str, Any]:
    """Costruisce il payload diagnostico per un dataset/year.

    ``include_publication=False`` evita di verificare hash/bytes di tutti i
    layer quando il chiamante deve solo risolvere path (poi il consumer mirato
    verifica il solo file che legge).
    """
    root = Path(cfg.root)
    run_dir = get_run_dir(root, cfg.dataset, year)
    mart_tables = cfg.mart.tables
    raw_dir = layer_year_dir(root, "raw", cfg.dataset, year)
    raw_meta = read_layer_metadata(raw_dir)
    suggested_read_path = raw_dir / RAW_PROFILE_DIR / RAW_SUGGESTED_READ
    profile_hints = raw_meta.get("profile_hints") or {}
    profile_state = load_raw_profile_status(raw_dir)

    run_files = sorted(run_dir.glob("*.json")) if run_dir.exists() else []
    years_seen = (
        sorted({p.parent.name for p in run_dir.parent.glob("*/*.json") if p.parent.name.isdigit()})
        if run_dir.parent.exists()
        else []
    )

    latest_payload: dict[str, Any] | None = None
    try:
        latest_record = latest_run(run_dir)
        latest_payload = {
            "run_id": latest_record.get("run_id"),
            "status": latest_record.get("status"),
            "started_at": latest_record.get("started_at"),
            "path": str(run_dir / f"{latest_record.get('run_id')}.json"),
        }
    except FileNotFoundError:
        latest_payload = None

    raw_paths = _raw_output_paths(root, cfg.dataset, year)
    clean_paths = _clean_paths(root, cfg.dataset, year)
    mart_paths = _mart_paths(root, cfg.dataset, year, mart_tables)
    if include_publication:
        raw_applicable = not (cfg.is_mart_only or cfg.raw_disabled)
        clean_applicable = not cfg.is_mart_only
        mart_applicable = bool(mart_tables)
        raw_paths["publication"] = (
            verify_publication(Path(raw_paths["dir"])).to_dict()
            if raw_applicable
            else _not_applicable_publication()
        )
        clean_paths["publication"] = (
            verify_publication(Path(clean_paths["dir"])).to_dict()
            if clean_applicable
            else _not_applicable_publication()
        )
        if mart_applicable:
            per_year_expected = any(
                not bool(t.get("years"))
                if isinstance(t, dict)
                else not bool(getattr(t, "years", None))
                for t in mart_tables
                if (t.get("name") if isinstance(t, dict) else getattr(t, "name", None))
            )
            flat_expected = any(
                bool(t.get("years")) if isinstance(t, dict) else bool(getattr(t, "years", None))
                for t in mart_tables
                if (t.get("name") if isinstance(t, dict) else getattr(t, "name", None))
            )
            mart_checks: list[dict[str, Any]] = []
            if per_year_expected or (not per_year_expected and not flat_expected):
                mart_checks.append(verify_publication(Path(mart_paths["dir"])).to_dict())
            if flat_expected:
                mart_checks.append(
                    verify_publication(layer_dataset_dir(root, "mart", cfg.dataset)).to_dict()
                )
            mart_paths["publication"] = _combine_publication(mart_checks)
        else:
            mart_paths["publication"] = _not_applicable_publication()

    return {
        "dataset": cfg.dataset,
        "year": year,
        "config_path": str(cfg.base_dir / "dataset.yml"),
        "root": str(root),
        "paths": {
            "raw": raw_paths,
            "clean": clean_paths,
            "mart": mart_paths,
            "support": resolve_support_payloads(
                ensure_dict(cfg.support), require_exists=False, root=Path(root)
            ),
            "run_dir": str(run_dir),
        },
        "run_file_count": len(run_files),
        "years_seen": years_seen,
        "raw_hints": {
            "primary_output_file": raw_meta.get("primary_output_file"),
            "suggested_read_path": str(suggested_read_path),
            "suggested_read_exists": suggested_read_path.exists(),
            "encoding": profile_hints.get("encoding_suggested"),
            "delim": profile_hints.get("delim_suggested"),
            "decimal": profile_hints.get("decimal_suggested"),
            "skip": profile_hints.get("skip_suggested"),
            "warnings": profile_hints.get("warnings") or [],
            "profile_status": profile_state["status"],
            "profile_columns": profile_state["columns"],
            "profile_warnings": profile_state["warnings"],
        },
        "latest_run": latest_payload,
    }
