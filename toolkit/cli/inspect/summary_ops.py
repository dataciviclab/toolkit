"""inspect summary — stato dataset, layer profile.

Comando canonico per il riepilogo di un dataset.
Sostituisce il vecchio alias ``toolkit status``.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import typer

from toolkit.cli.common import cli_guard
from toolkit.domain.common import format_profile_preview, load_layer_profile_summaries
from toolkit.core.config import load_config
from toolkit.core.io import read_json_or_none
from toolkit.core.paths import METADATA, RAW_PROFILE_DIR, RAW_SUGGESTED_READ, layer_dataset_dir
from toolkit.core.run_records import get_run_dir, read_run_record
from toolkit.domain.readiness import summary as _summary


def _print_raw_hints(hints: dict[str, Any]) -> None:
    typer.echo("")
    typer.echo("raw_hints:")
    typer.echo(f"  primary_output_file: {hints.get('primary_output_file')}")
    typer.echo(f"  suggested_read_exists: {hints.get('suggested_read_exists')}")
    sr_path = hints.get("suggested_read_path")
    if sr_path:
        typer.echo(f"  suggested_read_path: {sr_path}")
    typer.echo(f"  encoding: {hints.get('encoding')}")
    typer.echo(f"  delim: {hints.get('delim')}")
    typer.echo(f"  decimal: {hints.get('decimal')}")
    typer.echo(f"  skip: {hints.get('skip')}")
    for w in hints.get("warnings") or []:
        typer.echo(f"  {w}")


def _print_validation_summaries(layers: dict[str, Any]) -> None:
    printed = False
    for layer_name in ("clean", "mart"):
        val = (layers.get(layer_name) or {}).get("validation")
        if not val:
            continue
        state = "passed" if val.get("ok") else ("failed" if val.get("ok") is False else "?")
        errs = val.get("errors_count", 0)
        warns = val.get("warnings_count", 0)
        if not printed:
            typer.echo("")
            typer.echo("validation_summary:")
            printed = True
        typer.echo(f"  {layer_name}: state={state} warnings={warns} errors={errs}")
        layer_dir = (layers.get(layer_name) or {}).get("dir")
        if layer_dir:
            vpath = Path(layer_dir) / f"_validate/{layer_name}_validation.json"
            if vpath.exists():
                _print_validation_details(layer_name, vpath)


def _print_validation_details(layer_name: str, vpath: Path) -> None:
    content = read_json_or_none(vpath)
    if content is None:
        return

    # Stampa errori e warning dal JSON di validazione
    for err in content.get("errors") or []:
        typer.echo(f"    error: {err}")
    for warn in content.get("warnings") or []:
        typer.echo(f"    warning: {warn}")

    summary = content.get("summary") or {}
    details: list[str] = []
    if layer_name == "clean":
        required = summary.get("required") or []
        columns = summary.get("columns") or []
        missing_cols = (
            [c for c in required if c not in set(columns)]
            if isinstance(required, list) and isinstance(columns, list)
            else []
        )
        if missing_cols:
            details.append(f"missing_columns={','.join(str(c) for c in missing_cols)}")
    if layer_name in ("mart",):
        required_tables = summary.get("required_tables") or []
        tables = summary.get("tables") or []
        missing_tables = (
            [t for t in required_tables if t not in set(tables)]
            if isinstance(required_tables, list) and isinstance(tables, list)
            else []
        )
        if missing_tables:
            details.append(f"missing_tables={','.join(str(t) for t in missing_tables)}")
    outputs = content.get("outputs") or content.get("sections", {}).get("outputs") or []
    if isinstance(outputs, list):
        missing = [
            o.get("file")
            for o in outputs
            if isinstance(o, dict) and not (Path(vpath).parent.parent / o.get("file", "")).exists()
        ]
        if missing:
            details.append(f"missing_outputs={','.join(str(m) for m in missing)}")
    if details:
        typer.echo(f"    {' '.join(details)}")


def _print_layer_profiles(dataset: str, year: int, layers: dict[str, Any], root: Path) -> None:
    profiles = load_layer_profile_summaries(root, dataset, year)
    if profiles is None:
        return
    typer.echo("")
    typer.echo("layer_profiles:")
    clean_out = profiles.get("clean_output")
    if isinstance(clean_out, dict):
        typer.echo(f"  clean_output: {format_profile_preview(clean_out)}")
    mart_clean_input = profiles.get("mart_clean_input")
    if isinstance(mart_clean_input, dict):
        typer.echo(f"  mart_clean_input: {format_profile_preview(mart_clean_input)}")
    mart_tables_raw = profiles.get("mart_tables")
    mart_tables: list[dict[str, Any]] = mart_tables_raw if isinstance(mart_tables_raw, list) else []
    if mart_tables:
        typer.echo("  mart_tables:")
        for table in mart_tables:
            if isinstance(table, dict):
                typer.echo(f"    {table.get('name', '?')}: {format_profile_preview(table)}")
    transitions_raw = profiles.get("clean_to_mart")
    transitions: list[dict[str, Any]] = transitions_raw if isinstance(transitions_raw, list) else []
    if transitions:
        typer.echo("  clean_to_mart:")
        for item in transitions:
            if isinstance(item, dict):
                typer.echo(
                    f"    {item.get('target_name', '?')}: "
                    f"rows {item.get('source_row_count', '?')} -> {item.get('target_row_count', '?')} "
                    f"added={len(item.get('added_columns', []))} "
                    f"removed={len(item.get('removed_columns', []))} "
                    f"type_changes={item.get('type_change_count', '?')}"
                )


def _print_readiness(readiness: dict[str, Any]) -> None:
    """Stampa verdict readiness + check (se disponibili)."""
    verdict = readiness.get("readiness")
    if not verdict:
        return
    icon = {"ready": "✅", "needs-review": "⚠️", "incomplete": "🔴"}.get(verdict, "·")
    typer.echo("")
    typer.echo(
        f"readiness: {icon} {verdict}  "
        f"({readiness.get('ok_count', 0)}/{readiness.get('check_count', 0)} ok, "
        f"{readiness.get('fail_count', 0)} fail)"
    )
    for check in readiness.get("checks") or []:
        ok = check.get("ok")
        c_icon = "✅" if ok else ("🔴" if ok is False else "·")
        detail = check.get("detail")
        if isinstance(detail, list):
            detail = f"{len(detail)} output"
        elif isinstance(detail, str) and len(detail) > 70:
            detail = detail[:70] + "..."
        typer.echo(f"  {c_icon} {check.get('check', '?')}: {detail or ''}")


@cli_guard
def summary(
    config: str | None = typer.Option(None, "--config", "-c", help="Path or slug to dataset.yml"),
    year: int | None = typer.Option(None, "--year", "-y", help="Dataset year (default: latest)"),
    dataset: str | None = typer.Option(None, "--dataset", help="Dataset name (auto-da-config)"),
    run_id: str | None = typer.Option(None, "--run-id", help="Specific run id"),
    latest: bool = typer.Option(False, "--latest", help="Show latest run"),
    as_json: bool = typer.Option(False, "--json", help="Emit JSON output"),
):
    """Mostra lo stato dei layer raw/clean/mart per un dataset.

    Sostituisce il vecchio alias ``toolkit status``.

    Esempi:
        toolkit inspect summary -c dataset.yml
        toolkit inspect summary -c dataset.yml --json
        toolkit inspect summary -c dataset.yml --run-id <id>
    """
    if run_id and latest:
        raise typer.BadParameter("Use either --run-id or --latest, not both")

    cfg = load_config(config)
    ds_name = dataset or cfg.dataset
    yr: int | None = year if year is not None else (max(cfg.years) if cfg.years else None)
    if yr is None:
        typer.echo(f"error: no years configured in {config}", err=True)
        raise typer.Exit(code=1)

    s = _summary(config, yr)
    layers = s.get("layers", {})

    # Carica il run record (specifico o ultimo)
    run_dir = get_run_dir(cfg.root, ds_name, yr)
    record: dict[str, Any] = {}
    if run_id:
        specific = read_run_record(run_dir, run_id)
        if specific:
            record = specific
    elif run_dir.exists():
        from toolkit.core.run_records import latest_run as _latest_run

        try:
            record = _latest_run(run_dir) or {}
        except (FileNotFoundError, OSError):
            pass

    if as_json:
        from toolkit.cli.common import echo_json

        echo_json(
            {
                "dataset": ds_name,
                "year": yr,
                "layers": layers,
                "record": record,
                "warnings": s.get("warnings", []),
            }
        )
        return

    if run_id:
        layer_run_statuses: dict[str, dict[str, Any]] = {}
        for layer_name in ("raw", "clean", "mart"):
            li = (record.get("layers") or {}).get(layer_name, {})
            lv = (record.get("validations") or {}).get(layer_name, {})
            layer_run_statuses[layer_name] = {
                "status": li.get("status", "PENDING"),
                "validation_passed": lv.get("passed"),
                "validation_errors": lv.get("errors_count", 0),
                "validation_warnings": lv.get("warnings_count", 0),
            }
    else:
        layer_run_statuses = {
            name: (layers.get(name) or {}).get("run_status") or {}
            for name in ("raw", "clean", "mart")
        }

    typer.echo(f"dataset: {record.get('dataset', ds_name)}")
    typer.echo(f"year: {record.get('year', yr)}")
    typer.echo(f"run_id: {record.get('run_id')}")
    typer.echo(f"started_at: {record.get('started_at')}")
    typer.echo(f"status: {record.get('status')}")

    raw_layer = layers.get("raw") or {}
    if raw_layer.get("state") != "not_applicable":
        raw_hints = {
            "primary_output_file": raw_layer.get("primary_output_file"),
            "suggested_read_exists": raw_layer.get("suggested_read_exists"),
            "suggested_read_path": None,
            "encoding": raw_layer.get("encoding_suggested"),
            "delim": raw_layer.get("delim_suggested"),
            "decimal": raw_layer.get("decimal_suggested"),
            "skip": raw_layer.get("skip_suggested"),
            "warnings": raw_layer.get("raw_warnings", []),
        }
        raw_dir = raw_layer.get("dir")
        if raw_dir and raw_hints.get("suggested_read_exists"):
            raw_hints["suggested_read_path"] = str(
                Path(raw_dir) / RAW_PROFILE_DIR / RAW_SUGGESTED_READ
            )
        _print_raw_hints(raw_hints)

    typer.echo("")
    typer.echo("layer  stato         esecuzione  righe    colonne  qualità  errori  warning")
    state_icons = {
        "present": "✅",
        "missing": "🔴",
        "partial": "🟠",
        "failed": "❌",
        "stale": "⚠️",
        "not_applicable": "·",
    }
    for layer_name in ("raw", "clean", "mart"):
        rs = layer_run_statuses.get(layer_name) or {}
        layer_state = (layers.get(layer_name) or {}).get("state") or "·"
        rows = rs.get("output_rows") or rs.get("clean_rows") or "·"
        cols = rs.get("col_count") or "·"
        quality = rs.get("quality_score") or (
            rs.get("paqa_score") if layer_name == "clean" else "·"
        )
        exec_status = rs.get("status") or "·"
        state_icon = state_icons.get(layer_state, "·")
        typer.echo(
            f"{layer_name:<6} "
            f"{state_icon} {str(layer_state):<12} "
            f"{str(exec_status):<10} "
            f"{str(rows):<8} "
            f"{str(cols):<8} "
            f"{str(quality):<8} "
            f"{str(rs.get('validation_errors', 0)):<7} "
            f"{str(rs.get('validation_warnings', 0)):<7}"
        )

    typer.echo("")
    typer.echo("freshness:")
    for layer_name in ("raw", "clean", "mart"):
        fr = (layers.get(layer_name) or {}).get("freshness") or {}
        config_fr = fr.get("config") or {}
        upstream_fr = fr.get("upstream") or {}
        cfg_status = str(config_fr.get("status") or "?")
        if config_fr.get("reason"):
            cfg_status += f" ({config_fr['reason']})"
        up_status = str(upstream_fr.get("status") or "?")
        if up_status not in ("not_applicable",):
            up_status += (
                f" [checked={upstream_fr.get('checked', 0)}, "
                f"unchecked={upstream_fr.get('unchecked', 0)}]"
            )
        if upstream_fr.get("reason"):
            up_status += f" ({upstream_fr['reason']})"
        typer.echo(f"  {layer_name}: config={cfg_status} · upstream={up_status}")

    # Warning messages dagli ultimi esiti per-layer (anche run precedenti a un parziale)
    if not run_id:
        any_warnings = False
        for layer_name in ("raw", "clean", "mart"):
            layer_val = (layers.get(layer_name) or {}).get("validation") or {}
            warnings = layer_val.get("warnings") or []
            if warnings:
                if not any_warnings:
                    typer.echo("")
                    typer.echo("warnings:")
                    any_warnings = True
                for w in warnings[:5]:
                    typer.echo(f"  {layer_name}: {w[:120]}")

    multi_year_tables = [t for t in cfg.mart.tables if t.years]
    if multi_year_tables:
        my_dir = layer_dataset_dir(cfg.root, "mart", ds_name)
        my_meta = my_dir / METADATA
        content = read_json_or_none(my_meta) or {}
        my_layer = content.get("layer", "")
        if my_layer == "mart_multi_year":
            my_tables = content.get("tables") or []
            typer.echo("")
            typer.echo(f"  multi_year_mart: {len(my_tables)} table(s)")
            for t in my_tables:
                typer.echo(f"    - {t.get('name', '?')} years={t.get('years', [])}")

    _print_layer_profiles(ds_name, yr, layers, Path(cfg.root))

    if not as_json:
        try:
            from toolkit.domain.readiness import review_readiness as _review_readiness

            readiness = _review_readiness(str(cfg.base_dir / "dataset.yml"), yr)
            _print_readiness(readiness)
        except (FileNotFoundError, ValueError, OSError):
            pass

    if record.get("status") == "FAILED" and record.get("error"):
        typer.echo("")
        typer.echo(f"error: {record.get('error')}")
