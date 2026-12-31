"""Utility di dominio condivise — anni, profili, preview.

Estratto da ``toolkit.cli.common`` per eliminare dipendenze CLI.
Funzioni di pura logica di dominio.
"""

from __future__ import annotations

from pathlib import Path

from toolkit.core.io import read_json_or_none
from toolkit.core.paths import METADATA, layer_year_dir


def iter_years(cfg, year_arg: int | None = None) -> list[int]:
    if year_arg is None:
        return list(cfg.years)
    if year_arg not in cfg.years:
        raise ValueError(f"Year {year_arg} is not configured in dataset.yml")
    return [year_arg]


def iter_selected_years(
    cfg,
    *,
    year_arg: int | None = None,
    years_arg: str | None = None,
) -> list[int]:
    if year_arg is not None and years_arg is not None:
        raise ValueError("Use either --year or --years, not both")

    if years_arg is None:
        return iter_years(cfg, year_arg)

    if years_arg.strip().lower() == "latest":
        years = list(cfg.years)
        if not years:
            raise ValueError("dataset.yml has no years configured")
        return [max(years)]

    requested: list[int] = []
    for raw_part in years_arg.split(","):
        part = raw_part.strip()
        if not part:
            raise ValueError("Invalid --years value: empty year entry")
        try:
            year = int(part)
        except ValueError as exc:
            raise ValueError(f"Invalid --years value: '{part}' is not an integer year") from exc
        if year not in requested:
            requested.append(year)

    if not requested:
        raise ValueError("Invalid --years value: no years provided")

    invalid = [year for year in requested if year not in cfg.years]
    if invalid:
        listed = ", ".join(str(year) for year in invalid)
        raise ValueError(f"Year(s) not configured in dataset.yml: {listed}")

    return requested


def _profile_summary(profile: dict | None, *, max_columns: int = 6) -> dict | None:
    if not isinstance(profile, dict):
        return None

    columns = profile.get("columns") or []
    preview: list[dict[str, str | None]] = []
    for item in columns[:max_columns]:
        if not isinstance(item, dict):
            continue
        preview.append(
            {
                "name": item.get("name"),
                "type": item.get("type"),
            }
        )

    return {
        "row_count": profile.get("row_count"),
        "columns_count": len(columns) if isinstance(columns, list) else 0,
        "columns_preview": preview,
        "columns_truncated": max(
            0, (len(columns) if isinstance(columns, list) else 0) - len(preview)
        ),
    }


def _transition_summary(item: dict | None) -> dict | None:
    if not isinstance(item, dict):
        return None

    type_changes = item.get("type_changes") or []
    return {
        "target_name": item.get("target_name"),
        "source_row_count": item.get("source_row_count"),
        "target_row_count": item.get("target_row_count"),
        "added_columns": list(item.get("added_columns") or []),
        "removed_columns": list(item.get("removed_columns") or []),
        "type_change_count": len(type_changes) if isinstance(type_changes, list) else 0,
    }


def load_layer_profile_summaries(root: Path, dataset: str, year: int) -> dict[str, object] | None:
    clean_metadata = (
        read_json_or_none(layer_year_dir(root, "clean", dataset, year) / METADATA) or {}
    )
    mart_metadata = read_json_or_none(layer_year_dir(root, "mart", dataset, year) / METADATA) or {}

    clean_output = _profile_summary(clean_metadata.get("output_profile"))
    mart_clean_input = _profile_summary(mart_metadata.get("clean_input_profile"))

    mart_tables: list[dict[str, object]] = []
    for name, profile in (
        (mart_metadata.get("table_profiles") or {}).items()
        if isinstance(mart_metadata.get("table_profiles"), dict)
        else []
    ):
        summary = _profile_summary(profile)
        if summary is None:
            continue
        mart_tables.append({"name": name, **summary})

    transitions: list[dict[str, object]] = []
    raw_transitions = mart_metadata.get("transition_profiles") or []
    if isinstance(raw_transitions, list):
        for item in raw_transitions:
            summary = _transition_summary(item)
            if summary is not None:
                transitions.append(summary)

    has_any = any(
        [clean_output is not None, mart_clean_input is not None, mart_tables, transitions]
    )
    if not has_any:
        return None

    return {
        "clean_output": clean_output,
        "mart_clean_input": mart_clean_input,
        "mart_tables": mart_tables,
        "clean_to_mart": transitions,
    }


def format_profile_preview(summary: dict[str, object] | None) -> str:
    if not isinstance(summary, dict):
        return "rows=? columns=?"

    columns_preview = summary.get("columns_preview") or []
    rendered_columns: list[str] = []
    if isinstance(columns_preview, list):
        for item in columns_preview:
            if not isinstance(item, dict):
                continue
            rendered_columns.append(f"{item.get('name')}:{item.get('type')}")

    suffix = ""
    truncated = summary.get("columns_truncated")
    if isinstance(truncated, int) and truncated > 0:
        suffix = f" (+{truncated} more)"

    return (
        f"rows={summary.get('row_count')} "
        f"columns={summary.get('columns_count')} "
        f"preview={', '.join(rendered_columns) if rendered_columns else '-'}{suffix}"
    )


def planned_layers(step: str, *, raw_disabled: bool = False) -> list[str]:
    if step == "all":
        layers = ["raw", "clean", "mart"]
    elif step == "raw":
        layers = ["raw"]
    else:
        layers = [step]
    if raw_disabled:
        layers = [layer for layer in layers if layer != "raw"]
    return layers


def layers_from_start(layers: list[str], start_from_layer: str | None) -> list[str]:
    if start_from_layer is None:
        return layers
    if start_from_layer not in layers:
        raise ValueError(f"Cannot start from layer '{start_from_layer}' for planned steps {layers}")
    return layers[layers.index(start_from_layer) :]


def validate_execution_plan(cfg, step: str) -> list[str]:
    layers = planned_layers(step, raw_disabled=cfg.raw_disabled)
    if step == "raw" and cfg.raw_disabled:
        raise ValueError(
            "raw is disabled for this dataset (raw.enabled=false); "
            "the compose reads its inputs from `support` in the CLEAN layer."
        )
    if step == "all" and cfg.is_mart_only:
        raise ValueError(
            "run all is not supported for mart-only / compose-only configs; "
            "use: toolkit run mart --config ...",
        )
    if "clean" in layers:
        if cfg.is_mart_only:
            raise ValueError(
                "run clean is not supported for mart-only / compose-only configs; "
                "use: toolkit run mart --config ...",
            )
        clean_sql = cfg.resolve(cfg.clean.sql)
        if not clean_sql.exists():
            raise ValueError(
                f"CLEAN SQL file not found: {clean_sql}\n"
                "This config is not bootstrapped yet.\n"
                "Run: toolkit run raw -c <config> -y <year>\n"
                "Then review sql/clean.sql and run: toolkit run all ..."
            )
    if "mart" in layers:
        tables = cfg.mart.tables or []
        if not isinstance(tables, list) or not tables:
            raise ValueError("mart.tables missing or empty in dataset.yml")
        for table in tables:
            sql_path = cfg.resolve(table.sql if hasattr(table, "sql") else None)
            if not sql_path.exists():
                raise FileNotFoundError(f"MART SQL file not found: {sql_path}")
    return layers
