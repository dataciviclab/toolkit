from __future__ import annotations

from pathlib import Path
from time import perf_counter
from typing import Any

import typer

from toolkit import runtime
from toolkit.cli.batch import (
    fallback_label,
    finish_batch_report,
    read_config_list,
    stdout_guard,
)
from toolkit.cli.common import cli_guard, load_cfg_and_logger, resolve_run_context
from toolkit.clean.validate import run_clean_validation
from toolkit.core.config import ensure_dict, load_config_with_report
from toolkit.core.dataset_loader import format_issues, issue_message
from toolkit.core.logging import get_logger
from toolkit.core.exceptions import RunContextError, ValidationGateError
from toolkit.core.paths import layer_year_dir
from toolkit.core.redaction import safe_error_text
from toolkit.domain.common import iter_selected_years
from toolkit.mart.validate import run_mart_validation
from toolkit.raw.validate import run_raw_validation

__all__ = [
    "RunContextError",
    "ValidationGateError",
    "ensure_dict",
    "load_cfg_and_logger",
    "run_clean_validation",
    "run_mart_validation",
    "run_raw_validation",
]

# Compatibilità per test/codice esistente: implementazione nel kernel runtime.
_layers_from_start = runtime.layers_from_start
_validate_execution_plan = runtime.validate_execution_plan
_scaffold_clean_after_raw = runtime.scaffold_clean_after_raw
_run_probe = runtime.run_probe
run_year = runtime.run_year
_maybe_run_multi_year_mart = runtime.maybe_run_multi_year_mart
run_raw = runtime.run_raw
run_clean = runtime.run_clean
run_mart = runtime.run_mart


def _issue_message(issue: Any) -> str:
    return issue_message(issue)


def _config_errors_text(report: dict[str, Any]) -> str:
    return format_issues(report.get("errors"))


def _log_config_warnings(logger, report: dict[str, Any]) -> None:
    for warning in report.get("warnings", []):
        logger.warning("Config: %s", _issue_message(warning))


def _config_check_for_run(params: Any) -> dict[str, Any]:
    report = getattr(params, "config_report", None)
    if report is not None:
        return report
    cfg = getattr(params, "cfg", None)
    config_path = getattr(params, "config_path", None)
    if cfg is not None:
        from toolkit.domain.preflight import run_config_check

        return run_config_check(cfg, config_path)
    return {"ok": False, "errors": [], "warnings": [], "slug": "?"}


def _print_execution_plan(cfg, year: int, layers: list[str], context, fail_on_error: bool) -> None:
    typer.echo("Execution Plan")
    typer.echo(f"dataset: {cfg.dataset}")
    typer.echo(f"year: {year}")
    typer.echo("status: DRY_RUN")
    typer.echo(f"run_id: {context.run_id}")
    typer.echo(f"steps: {', '.join(layers)}")
    typer.echo(f"validation.fail_on_error: {fail_on_error}")
    typer.echo(f"run_record: {context.path}")
    typer.echo("output_dirs:")
    for layer in layers:
        typer.echo(f"  - {layer}: {layer_year_dir(cfg.root, layer, cfg.dataset, year)}")
    typer.echo("")


def _run_simple_invocation(
    cfg,
    selected_years: list[int],
    *,
    step: str,
    dry_run: bool,
    logger,
    pipeline_smoke: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    smoke: bool = False,
    sampling_active: bool | None = None,
    refresh_support: bool = False,
    allow_legacy: bool = False,
    config_path: str | None = None,
    config_report: dict[str, Any] | None = None,
    root: str | None = None,
) -> dict[str, Any]:
    del pipeline_smoke
    return runtime.execute_step(
        cfg,
        logger,
        selected_years,
        step=step,
        dry_run=dry_run,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        smoke=smoke,
        sampling_active=sampling_active,
        refresh_support=refresh_support,
        allow_legacy=allow_legacy,
        config_path=config_path,
        print_plan=_print_execution_plan,
        config_report=config_report,
        root=root,
    )


def run(
    step: str,
    config: str | None = None,
    years: str | None = None,
    dry_run: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    allow_legacy: bool = False,
) -> dict[str, Any]:
    """Entrypoint Python compatibile (modalità Step del kernel)."""
    loaded = load_config_with_report(config)
    if loaded.cfg is None:
        errors = loaded.report.get("errors", [])
        if any(
            isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
            for issue in errors
        ):
            raise FileNotFoundError(_config_errors_text(loaded.report) or "dataset.yml non trovato")
        raise ValueError(_config_errors_text(loaded.report) or "Config non valida")
    cfg = loaded.cfg
    logger = get_logger(level="INFO")
    _log_config_warnings(logger, loaded.report)
    dry_flag = dry_run if isinstance(dry_run, bool) else False
    years_arg = years if isinstance(years, str) else None
    selected_years = iter_selected_years(cfg, years_arg=years_arg)
    return runtime.execute_step(
        cfg,
        logger,
        selected_years,
        step=step,
        dry_run=dry_flag,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        sampling_active=sample_rows is not None or sample_bytes is not None,
        allow_legacy=allow_legacy,
        config_path=str(config) if config is not None else None,
        print_plan=_print_execution_plan,
        config_report=loaded.report,
    )


_STEP_DOCSTRINGS: dict[str, str] = {
    "raw": (
        "Scarica i file raw dalle fonti e produce il profiling.\n\n"
        "Esegue probe + download dei file raw secondo la configurazione "
        "raw.sources. Produce il profilo raw (encoding, delimiter, colonne, "
        "missingness, mapping_suggestions) per guidare la scrittura di clean.sql."
    ),
    "clean": (
        "Applica le trasformazioni SQL (clean.sql) ai dati raw.\n\n"
        "Legge il parquet raw, esegue clean.sql e produce il layer CLEAN. "
        "Il risultato è un dataset strutturato in formato Parquet, "
        "pronto per le trasformazioni MART."
    ),
    "mart": (
        "Genera le tabelle MART (dataset pubblico) dai dati clean.\n\n"
        "Applica le query SQL definite in mart.tables[] ai dati clean "
        "e produce tabelle denormalizzate in formato Parquet. "
        "Per tabelle multi-anno (con years esplicito), esegue anche "
        "l'aggregazione cross-year automaticamente."
    ),
}


def _make_step_cmd(step: str):
    """Factory: comando CLI sottile che delega alla modalità Step del kernel."""
    _step = step

    @cli_guard
    def cmd(
        config: str | None = typer.Option(
            None, "--config", "-c", help="Path o slug del dataset.yml"
        ),
        year: int | None = typer.Option(None, "--year", "-y", help="Single dataset year"),
        years: str | None = typer.Option(None, "--years", help="Comma-separated dataset years"),
        smoke: bool = typer.Option(
            False, "--smoke", help="Alias per --sample-rows 1000 --sample-bytes 1048576"
        ),
        sample_rows: int | None = typer.Option(
            None, "--sample-rows", help="Leggi solo N righe in CLEAN (LIMIT N sul output SQL)"
        ),
        sample_bytes: int | None = typer.Option(
            None,
            "--sample-bytes",
            help="Scarica solo N bytes in RAW (HTTP Range header + troncamento locale)",
        ),
        root: str | None = typer.Option(
            None, "--root", help="Override root output directory (es. DCL_ROOT)"
        ),
        dry_run: bool = typer.Option(
            False, "--dry-run", help="Print execution plan without executing"
        ),
        refresh_support: bool = typer.Option(
            False,
            "--refresh-support",
            help="Rigenera/materializza i support anche se presenti in cache",
        ),
        allow_legacy: bool = typer.Option(
            False,
            "--allow-legacy",
            help="Ammetti esplicitamente prerequisiti legacy non verificati (tracciato nel risultato)",
        ),
    ):
        params = resolve_run_context(
            config,
            smoke=smoke,
            sample_rows=sample_rows,
            sample_bytes=sample_bytes,
            root=root,
            dry_run=dry_run,
        )
        years_arg = years if isinstance(years, str) else None
        year_arg = year if isinstance(year, int) else None
        cfg = params.cfg
        selected_years = (
            [] if cfg is None else iter_selected_years(cfg, year_arg=year_arg, years_arg=years_arg)
        )
        results = runtime.execute_step(
            cfg,
            params.logger,
            selected_years,
            step=_step,
            dry_run=params.dry_run,
            sample_rows=params.sample_rows,
            sample_bytes=params.sample_bytes,
            smoke=smoke,
            sampling_active=params.sampling_active,
            refresh_support=refresh_support,
            allow_legacy=allow_legacy,
            config_path=str(config) if config is not None else None,
            print_plan=_print_execution_plan,
            config_report=_config_check_for_run(params),
            root=params.root,
        )
        if results.get("status") != "passed":
            if results.get("error"):
                typer.echo(f"error: {results['error']}", err=True)
            raise typer.Exit(code=1)

    cmd.__name__ = f"run_{_step}_cmd"
    cmd.__doc__ = _STEP_DOCSTRINGS.get(_step, f"Esegue lo step {_step} della pipeline.")
    return cmd


run_raw_cmd = _make_step_cmd("raw")
run_clean_cmd = _make_step_cmd("clean")
run_mart_cmd = _make_step_cmd("mart")


# ---------------------------------------------------------------------------
# Batch execution (toolkit run --batch)
# ---------------------------------------------------------------------------

_read_config_list = read_config_list


def _run_batch(
    batch_file: str,
    step: str = "all",
    years: str | None = None,
    smoke: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    root: str | None = None,
    json_output: bool = False,
    dry_run: bool = False,
    refresh_support: bool = False,
    allow_legacy: bool = False,
) -> None:
    """Esegue più config in sequenza e stampa un report aggregato."""
    config_paths = read_config_list(Path(batch_file))
    rows: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    details: list[str] = []
    for config_path in config_paths:
        started_at = perf_counter()
        dataset_label = fallback_label(config_path)
        results: dict[str, Any] = {}
        with stdout_guard(json_output):
            try:
                results = _run_pipeline(
                    str(config_path),
                    years=years,
                    step=step,
                    smoke=smoke,
                    sample_rows=sample_rows,
                    sample_bytes=sample_bytes,
                    root=root,
                    dry_run=dry_run,
                    refresh_support=refresh_support,
                    allow_legacy=allow_legacy,
                )
                status = "SUCCESS" if results["status"] == "passed" else "FAILED"
                if status == "SUCCESS" and dry_run:
                    status = "DRY_RUN"
                dataset_label = results.get("dataset_name") or dataset_label
            except Exception as exc:
                status = "FAILED"
                error_text = safe_error_text(exc)
                failures.append(
                    {"config": str(config_path), "dataset": dataset_label, "error": error_text}
                )
            config_check = results.get("config_check") or {}
            config_warnings = [_issue_message(issue) for issue in config_check.get("warnings", [])]
            config_errors = [_issue_message(issue) for issue in config_check.get("errors", [])]
            row_error = results.get("error") or ("; ".join(config_errors) or None)
            if config_warnings:
                details.append(
                    f"- dataset={dataset_label} config={config_path}: "
                    + "; ".join(f"warning: {message}" for message in config_warnings)
                )
            if config_errors:
                details.append(
                    f"- dataset={dataset_label} config={config_path}: "
                    + "; ".join(f"error: {message}" for message in config_errors)
                )
            rows.append(
                {
                    "dataset": dataset_label,
                    "config": str(config_path),
                    "step": step,
                    "years": str(results.get("years")) if status in ("SUCCESS", "DRY_RUN") else "-",
                    "status": status,
                    "config_warnings": config_warnings,
                    "config_errors": config_errors,
                    "error": row_error,
                    "duration": f"{perf_counter() - started_at:.3f}s",
                }
            )
    finish_batch_report(
        rows,
        failures,
        headers=["dataset", "years", "status", "duration", "config"],
        details=details or None,
        json_output=json_output,
    )


# ---------------------------------------------------------------------------
# Pipeline completa — adapter della modalità Full (e step batch)
# ---------------------------------------------------------------------------


def _run_pipeline(
    config: str | None,
    years: str | None = None,
    step: str = "all",
    smoke: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    root: str | None = None,
    dry_run: bool = False,
    refresh_support: bool = False,
    allow_legacy: bool = False,
) -> dict[str, Any]:
    """Adapter CLI/API: risolve il contesto e delega al kernel runtime."""
    params = resolve_run_context(
        config,
        smoke=smoke,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        root=root,
        dry_run=dry_run,
    )
    cfg, logger = params.cfg, params.logger
    years_arg = years if isinstance(years, str) else None
    selected_years = (
        [] if cfg is None else iter_selected_years(cfg, year_arg=None, years_arg=years_arg)
    )
    config_report = _config_check_for_run(params)
    if step in ("raw", "clean", "mart"):
        return runtime.execute_step(
            cfg,
            logger,
            selected_years,
            step=step,
            dry_run=params.dry_run,
            sample_rows=params.sample_rows,
            sample_bytes=params.sample_bytes,
            smoke=smoke,
            sampling_active=params.sampling_active,
            refresh_support=refresh_support,
            allow_legacy=allow_legacy,
            config_path=str(config) if config is not None else None,
            print_plan=_print_execution_plan,
            config_report=config_report,
            root=params.root,
        )
    return runtime.run_full(
        cfg,
        logger,
        selected_years,
        config=config,
        years_arg=years_arg,
        step=step,
        smoke=smoke,
        sample_rows=params.sample_rows,
        sample_bytes=params.sample_bytes,
        sampling_active=params.sampling_active,
        root=params.root,
        dry_run=params.dry_run,
        refresh_support=refresh_support,
        print_plan=_print_execution_plan,
        config_report=config_report,
    )


def _execute_pipeline(
    config: str | None,
    years: str | None,
    smoke: bool,
    sample_rows: int | None,
    sample_bytes: int | None,
    root: str | None,
    json_output: bool,
    dry_run: bool,
    refresh_support: bool = False,
) -> None:
    """Wrapper CLI: esegue il kernel full e stampa output su stdout."""
    results = _run_pipeline(
        config,
        years,
        step="all",
        smoke=smoke,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        root=root,
        dry_run=dry_run,
        refresh_support=refresh_support,
    )
    if json_output:
        from toolkit.cli.common import echo_json

        echo_json(results)
        if results["status"] != "passed":
            raise typer.Exit(code=1)
        return
    status = results["status"]
    typer.echo(f"config: {config}")
    typer.echo(f"years: {results['years']}")
    typer.echo(f"status: {status}")
    config_check = results.get("config_check") or {}
    for issue in config_check.get("errors", []):
        typer.echo(f"error: {_issue_message(issue)}", err=True)
    for y, s in results.get("steps", {}).items():
        typer.echo(f"  {y}: run={s['run']} validate={s['validate']}")
        if s.get("error"):
            typer.echo(f"       ✗ {s['error']}")
        lyrs = s.get("layers") or {}
        validations = s.get("validations") or {}
        for lname in ("raw", "clean", "mart"):
            ln = lyrs.get(lname) or {}
            lv = validations.get(lname) or ln.get("validation") or {}
            ok = lv.get("ok")
            qs = lv.get("quality_score")
            icon = "✅" if ok else ("🔴" if ok is False else "·")
            parts = []
            if qs is not None:
                parts.append(f"qs={qs}")
            if lname == "raw":
                pf = ln.get("profile") or {}
                if pf.get("encoding"):
                    parts.append(f"encoding={pf['encoding']}")
                if pf.get("delim"):
                    parts.append(f"delim={pf['delim']}")
                pw = [
                    w
                    for w in (ln.get("profile_warnings") or [])
                    if not str(w).startswith("binary_file_detected:")
                ]
                if pw:
                    parts.append(f"{len(pw)} warning")
            elif lname == "clean":
                rc = lv.get("row_count") or ln.get("row_count")
                cc = lv.get("col_count")
                if rc is not None:
                    parts.append(f"{rc} righe")
                if cc is not None:
                    parts.append(f"{cc} colonne")
                tr = ln.get("transition") or {}
                if tr.get("row_growth_pct") is not None and tr.get("row_ratio") is not None:
                    parts.append(f"raw->clean: x{tr['row_ratio']} righe (+{tr['row_growth_pct']}%)")
                elif tr.get("row_drop_pct") is not None:
                    parts.append(f"raw->clean: {tr['row_drop_pct']}% righe")
            elif lname == "mart":
                tbl = ln.get("tables") or []
                parts.append(f"{sum(1 for t in tbl if t.get('readable'))}/{len(tbl)} tabelle")
            typer.echo(
                f"       {lname}: {icon}  {'  '.join(parts)}"
                if parts
                else f"       {lname}: {icon}"
            )
            for err in lv.get("errors", []):
                typer.echo(f"         ✗ {err}")
            for warn in lv.get("warnings", []):
                typer.echo(f"         ⚠ {warn}")
        typer.echo(
            f"       readiness: {s.get('readiness', '?')}  ({s.get('checks_ok', 0)}/{s.get('checks', 0)})"
        )
    if results.get("multi_year_mart"):
        typer.echo(f"multi_year_mart: {results['multi_year_mart']}")
    if results["status"] != "passed":
        raise typer.Exit(code=1)


def _run_preflight_batch(
    batch_file: str,
    *,
    years: str | None = None,
    sql_check: bool = False,
    sql_only: bool = False,
    json_output: bool = False,
) -> None:
    """Esegue ``run preflight`` su una lista di config e stampa un report aggregato."""
    config_paths = read_config_list(Path(batch_file))
    rows: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    details: list[str] = []
    for config_path in config_paths:
        started_at = perf_counter()
        dataset_label = fallback_label(config_path)
        results: dict[str, Any] = {}
        error_msg: str | None = None
        with stdout_guard(json_output):
            try:
                results = runtime.run_preflight(
                    config_path, years_arg=years, sql_check=sql_check, sql_only=sql_only
                )
                status = "SUCCESS" if results.get("status") == "passed" else "FAILED"
                dataset_label = results.get("dataset") or dataset_label
            except Exception as exc:
                status = "FAILED"
                error_msg = safe_error_text(exc)
                failures.append(
                    {"config": str(config_path), "dataset": dataset_label, "error": error_msg}
                )
        sql_syntax = results.get("sql_syntax") or {}
        sources = results.get("sources") or []
        config_check = results.get("config_check") or {}
        config_warnings = [_issue_message(issue) for issue in config_check.get("warnings", [])]
        sources_unreachable = sum(1 for s in sources if s.get("reachable") is False)
        rows.append(
            {
                "dataset": dataset_label,
                "config": str(config_path),
                "years": ",".join(str(y) for y in results.get("years") or []) or "-",
                "status": status,
                "config_ok": config_check.get("ok"),
                "sql_syntax_ok": sql_syntax.get("ok") if sql_syntax else None,
                "sources_unreachable": sources_unreachable,
                "config_warnings": config_warnings,
                "duration": f"{perf_counter() - started_at:.3f}s",
            }
        )
        if config_warnings:
            details.append(
                f"- dataset={dataset_label} config={config_path}: "
                + "; ".join(f"warning: {message}" for message in config_warnings)
            )
        if status == "FAILED":
            errs: list[str] = []
            for err in config_check.get("errors") or []:
                errs.append(f"config: {_issue_message(err)}")
            for err in sql_syntax.get("errors") or []:
                errs.append(f"sql: {err}")
            if sources_unreachable:
                errs.append(f"{sources_unreachable} fonti non raggiungibili")
            if error_msg:
                errs.append(error_msg)
            if errs:
                details.append(
                    f"- dataset={dataset_label} config={config_path}: " + "; ".join(errs)
                )
    finish_batch_report(
        rows,
        failures,
        headers=["dataset", "years", "status", "duration", "config"],
        title="Preflight Report",
        details=details,
        json_output=json_output,
    )


@cli_guard
def run_preflight_cmd(
    config: str | None = typer.Option(None, "--config", "-c", help="Path or slug to dataset.yml"),
    batch: str | None = typer.Option(
        None,
        "--batch",
        help="File con lista di dataset.yml (uno per riga) — esegue il preflight in sequenza",
    ),
    years: str | None = typer.Option(None, "--years", help="Comma-separated dataset years"),
    sql_check: bool = typer.Option(
        False,
        "--sql-check",
        help="Valida clean.sql/mart.sql: sintassi (bloccante, senza RAW) + binding col preview (advisory)",
    ),
    sql_only: bool = typer.Option(
        False,
        "--sql-only",
        help=(
            "Salta probe/preview: solo config check + sintassi SQL "
            "(implica --sql-check), nessuna richiesta HTTP"
        ),
    ),
    json_output: bool = typer.Option(False, "--json", help="Output JSON report"),
):
    """Pre-flight check: valida config, verifica raggiungibilita' fonti,
    e per CSV scarica un preview con righe, tipi e colonne.

    Non esegue la pipeline — solo diagnostica preventiva.
    """
    if batch and config:
        typer.echo("Use either --batch or --config, not both", err=True)
        raise typer.Exit(code=2)
    if batch:
        _run_preflight_batch(
            batch,
            years=years,
            sql_check=sql_check,
            sql_only=sql_only,
            json_output=json_output,
        )
        return
    result = runtime.run_preflight(config, years_arg=years, sql_check=sql_check, sql_only=sql_only)
    if json_output:
        from toolkit.cli.common import echo_json

        echo_json(result)
    else:
        status_icon = "✅" if result["status"] == "passed" else "🔴"
        typer.echo(f"{status_icon} Pre-flight: {result['dataset']} ({result['config']})")
        ck = result["config_check"]
        if ck.get("ok"):
            typer.echo("   Config: OK")
        else:
            for e in ck.get("errors", []):
                typer.echo(f"   Config: 🔴 {_issue_message(e)}")
        for warning in ck.get("warnings", []):
            typer.echo(f"   Config: ⚠ {_issue_message(warning)}")
        if sql_only:
            typer.echo("   Fonti: non sondate (--sql-only)")
        for src in result["sources"]:
            if src["status"] == "skipped":
                continue
            icon = "✅" if src["reachable"] else "🔴"
            parts = [f"{src['name']} ({src['type']})"]
            if src.get("url"):
                parts.append(src["url"])
            parts.append(f"{icon} {src['status']}")
            if src.get("rows_scanned") is not None:
                parts.append(f"{src['rows_scanned']} righe")
            if src.get("warnings"):
                parts.append(f"{len(src['warnings'])} warning")
            if src.get("rejected_rows"):
                parts.append(f"{src['rejected_rows']} righe scartate")
            if src.get("strict_readable") is False:
                parts.append("strict read fallisce")
            if src.get("columns"):
                parts.append(f"{len(src['columns'])} colonne")
            typer.echo(f"   {'  '.join(parts)}")
        syntax = result.get("sql_syntax") or {}
        if syntax:
            if syntax.get("ok"):
                labels = ", ".join(item["label"] for item in syntax.get("checked", []))
                typer.echo(f"   SQL syntax: ✅ {labels or 'niente da controllare'}")
            else:
                typer.echo("   SQL syntax: 🔴")
                for err in syntax.get("errors", []):
                    typer.echo(f"      ✗ {err}")
            for note in syntax.get("skipped") or []:
                typer.echo(f"      ⏭ non verificabile: {note.splitlines()[0]}")
        for item in result.get("sql_validation") or []:
            icon = "✅" if item["ok"] else "⚠"
            line = f"   SQL binding ({item['year']}, advisory, schema: {item['schema_source']}): {icon}"
            typer.echo(line)
            if item.get("error"):
                typer.echo(f"      {item['error'].splitlines()[0]}")
    if result["status"] != "passed":
        raise typer.Exit(code=1)


def register(app: typer.Typer) -> None:
    """Register ``toolkit run`` command group."""
    run_sub = typer.Typer(no_args_is_help=False, add_completion=False)

    @run_sub.callback(invoke_without_command=True)
    @cli_guard
    def run_default(
        ctx: typer.Context,
        config: str | None = typer.Option(
            None, "--config", "-c", help="Path or slug to dataset.yml"
        ),
        years: str | None = typer.Option(None, "--years", help="Comma-separated dataset years"),
        year: int | None = typer.Option(None, "--year", "-y", help="Single dataset year"),
        batch: str | None = typer.Option(
            None,
            "--batch",
            help="File con lista di dataset.yml (uno per riga) — esegue in sequenza",
        ),
        step: str = typer.Option(
            "all",
            "--step",
            help="Step con --batch: all|raw|clean|mart (default: all)",
        ),
        smoke: bool = typer.Option(
            False, "--smoke", help="Alias per --sample-rows 1000 --sample-bytes 1048576"
        ),
        sample_rows: int | None = typer.Option(
            None, "--sample-rows", help="Leggi solo N righe in CLEAN"
        ),
        sample_bytes: int | None = typer.Option(
            None, "--sample-bytes", help="Scarica solo N bytes in RAW"
        ),
        root: str | None = typer.Option(
            None, "--root", help="Override root output directory (es. DCL_ROOT)"
        ),
        json_output: bool = typer.Option(False, "--json", help="Output JSON report"),
        dry_run: bool = typer.Option(False, "--dry-run", help="Print plan without executing"),
        refresh_support: bool = typer.Option(
            False,
            "--refresh-support",
            help="Rigenera i support anche se gli output sono già presenti",
        ),
        allow_legacy: bool = typer.Option(
            False,
            "--allow-legacy",
            help="Con --batch/--step: ammetti prerequisiti legacy non verificati",
        ),
    ):
        """Esegue la pipeline: singolo dataset o batch (--batch)."""
        if ctx.invoked_subcommand is not None:
            return
        allowed_steps = ("all", "raw", "clean", "mart")
        if step not in allowed_steps:
            typer.echo(
                f"Invalid --step '{step}': choose from {', '.join(allowed_steps)}",
                err=True,
            )
            raise typer.Exit(code=2)
        if year is not None and years is not None:
            typer.echo("Use either --year or --years, not both", err=True)
            raise typer.Exit(code=2)
        years_str = str(year) if year is not None else years
        if batch:
            _run_batch(
                batch,
                step=step,
                years=years_str,
                smoke=smoke,
                sample_rows=sample_rows,
                sample_bytes=sample_bytes,
                root=root,
                json_output=json_output,
                dry_run=dry_run,
                refresh_support=refresh_support,
                allow_legacy=allow_legacy,
            )
            return
        if step != "all":
            typer.echo(
                "--step requires --batch; for a single dataset use: "
                f"toolkit run {step} --config <dataset.yml>",
                err=True,
            )
            raise typer.Exit(code=2)
        _execute_pipeline(
            config,
            years_str,
            smoke,
            sample_rows,
            sample_bytes,
            root,
            json_output,
            dry_run,
            refresh_support=refresh_support,
        )

    run_sub.command("preflight")(run_preflight_cmd)
    run_sub.command("raw")(run_raw_cmd)
    run_sub.command("clean")(run_clean_cmd)
    run_sub.command("mart")(run_mart_cmd)
    app.add_typer(run_sub, name="run", help="Esegue la pipeline per un dataset.")
