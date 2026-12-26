from __future__ import annotations

from pathlib import Path
from time import perf_counter
from typing import Any

import typer

from toolkit.cli.batch import (
    fallback_label,
    finish_batch_report,
    read_config_list,
    stdout_guard,
)
from toolkit.cli.common import load_cfg_and_logger, resolve_run_context
from toolkit.core.config import load_config_with_report
from toolkit.core.logging import get_logger
from toolkit.clean.run import run_clean
from toolkit.clean.validate import run_clean_validation
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    record_year_run_in_pipeline,
)
from toolkit.runtime import (
    RunContextError,
    ValidationGateError,
    execute_step_with_pipeline as _runtime_execute_step_with_pipeline,
    layers_from_start as _runtime_layers_from_start,
    maybe_run_multi_year_mart as _runtime_maybe_run_multi_year_mart,
    planned_layers as _runtime_planned_layers,
    run_year as _runtime_run_year,
    validate_execution_plan as _runtime_validate_execution_plan,
)
from toolkit.core.paths import layer_year_dir
from toolkit.scout.pool import ProbePool, probe_fmt
from toolkit.core.run_context import RunContext
from toolkit.domain.common import iter_selected_years
from toolkit.domain.source_utils import (
    resolve_source as _resolve_source,
    source_applies_to_year as _source_applies_to_year,
)
from toolkit.mart.run import run_mart
from toolkit.mart.validate import run_mart_validation
from toolkit.raw.run import run_raw
from toolkit.raw.validate import run_raw_validation


_planned_layers = _runtime_planned_layers
_layers_from_start = _runtime_layers_from_start
_validate_execution_plan = _runtime_validate_execution_plan


def _run_probe(cfg, year: int, logger, pool=None) -> None:
    """Passo probe della pipeline: verifica raggiungibilità fonti remote."""
    sources = cfg.raw.sources
    if not sources:
        logger.info("PROBE | nessuna fonte remota da verificare")
        return

    _own_pool = pool is None
    pool = pool or ProbePool(workers=8, circuit_threshold=3)

    try:
        futures = []
        for src in sources:
            if not _source_applies_to_year(src, year):
                continue
            resolved = _resolve_source(src, year)
            stype, name, args = resolved["stype"], resolved["name"], resolved["args"]
            if stype in ("http_file", "http_post_file"):
                url = resolved["url"]
                if url:
                    futures.append(pool.submit(url, dataset=name))
            elif stype == "ckan":
                portal_url = args.get("portal_url", "")
                portal = portal_url.replace("{year}", str(year)) if portal_url else ""
                if portal:
                    futures.append(pool.submit(portal, dataset=name))

        for result in pool.as_completed(futures):
            if result.reachable:
                logger.info(
                    "PROBE | %s -> HTTP %s (%s)",
                    result.dataset,
                    result.status_code,
                    probe_fmt(result.content_type),
                )
            elif result.circuit_open:
                logger.warning("PROBE | %s -> CIRCUIT OPEN (%s)", result.dataset, result.error)
            elif result.error:
                logger.warning("PROBE | %s -> unreachable: %s", result.dataset, result.error)
            elif not result.reachable and result.status_code:
                logger.warning(
                    "PROBE | %s -> HTTP %s %s", result.dataset, result.status_code, result.url
                )
    finally:
        if _own_pool:
            pool.close()


def _print_execution_plan(
    cfg, year: int, layers: list[str], context: RunContext, fail_on_error: bool
) -> None:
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


def run_year(
    cfg,
    year: int,
    *,
    step: str,
    start_from_layer: str | None = None,
    dry_run: bool = False,
    logger=None,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    smoke: bool = False,
    pipeline_run_id: str | None = None,
):
    """Wrapper CLI del runtime Core che inietta layer, validator e callback."""
    return _runtime_run_year(
        cfg,
        year,
        step=step,
        start_from_layer=start_from_layer,
        dry_run=dry_run,
        logger=logger,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        smoke=smoke,
        pipeline_run_id=pipeline_run_id,
        run_raw_fn=run_raw,
        run_clean_fn=run_clean,
        run_mart_fn=run_mart,
        validate_raw_fn=run_raw_validation,
        validate_clean_fn=run_clean_validation,
        validate_mart_fn=run_mart_validation,
        probe_fn=_run_probe,
        print_plan_fn=_print_execution_plan,
        echo_fn=typer.echo,
    )


def _maybe_run_multi_year_mart(
    cfg,
    selected_years: list[int],
    *,
    dry_run: bool = False,
    logger=None,
    sampling_active: bool = False,
    pipeline_ctx: PipelineRunContext | None = None,
) -> None:
    _runtime_maybe_run_multi_year_mart(
        cfg,
        selected_years,
        dry_run=dry_run,
        logger=logger,
        sampling_active=sampling_active,
        pipeline_ctx=pipeline_ctx,
        echo_fn=typer.echo,
    )


def _execute_step_with_pipeline(
    cfg,
    logger,
    selected_years: list[int],
    *,
    step: str,
    dry_run: bool,
    sample_rows: int | None,
    sample_bytes: int | None,
    smoke: bool,
    pipeline: PipelineRunContext,
    sampling_active: bool = False,
) -> None:
    """Wrapper CLI: delega al runtime Core iniettando run_year/multi-year."""
    _runtime_execute_step_with_pipeline(
        cfg,
        logger,
        selected_years,
        step=step,
        dry_run=dry_run,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        smoke=smoke,
        pipeline=pipeline,
        sampling_active=sampling_active,
        run_year_fn=run_year,
        maybe_multi_year_fn=_maybe_run_multi_year_mart,
    )


# ---- run step wrappers for subcommand registration ----


def run(
    step: str,
    config: str | None = None,
    years: str | None = None,
    dry_run: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
):
    """Backward-compatible Python entrypoint used by tests and internal callers.

    Usa lo stesso caricamento+validazione canonica degli entrypoint CLI:
    un config invalido non viene eseguito.
    """
    loaded = load_config_with_report(config)
    if loaded.cfg is None:
        errors = loaded.report.get("errors", [])
        if any(
            isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
            for issue in errors
        ):
            message = next(
                (
                    str(issue.get("message", issue))
                    for issue in errors
                    if isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
                ),
                "dataset.yml non trovato",
            )
            raise FileNotFoundError(message)
        message = "; ".join(
            str(issue.get("message", issue)) if isinstance(issue, dict) else str(issue)
            for issue in errors
        )
        raise ValueError(message or "Config non valida")
    cfg = loaded.cfg
    logger = get_logger(level="INFO")
    _log_config_warnings(logger, loaded.report)
    dry_flag = dry_run if isinstance(dry_run, bool) else False
    years_arg = years if isinstance(years, str) else None
    selected_years = iter_selected_years(cfg, years_arg=years_arg)
    pipeline = PipelineRunContext(cfg.dataset, root=cfg.root, steps=[step], smoke=False)
    _execute_step_with_pipeline(
        cfg,
        logger,
        selected_years,
        step=step,
        dry_run=dry_flag,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        smoke=False,
        pipeline=pipeline,
    )


def _issue_message(issue: Any) -> str:
    if isinstance(issue, dict):
        return str(issue.get("message", issue))
    return str(issue)


def _config_errors_text(report: dict[str, Any]) -> str:
    return "; ".join(_issue_message(issue) for issue in report.get("errors", []))


def _log_config_warnings(logger: Any, report: dict[str, Any]) -> None:
    for issue in report.get("warnings", []):
        logger.warning("Config: %s", _issue_message(issue))


def _config_check_for_run(params: Any) -> dict[str, Any]:
    """Restituisce il ConfigReport già prodotto dallo stesso parse del run."""
    report = getattr(params, "config_report", None)
    if report is None:
        cfg = getattr(params, "cfg", None)
        config_path = getattr(params, "config_path", None)
        if cfg is not None:
            from toolkit.domain.preflight import run_config_check

            return run_config_check(cfg, config_path)
        return {
            "ok": False,
            "errors": [],
            "warnings": [],
            "slug": "?",
            "schema_version": 1,
            "config_path": None,
        }
    return report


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
    """Factory: returns a Typer command wrapping run_year for the given step."""
    _step = step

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
    ):
        params = resolve_run_context(
            config,
            smoke=smoke,
            sample_rows=sample_rows,
            sample_bytes=sample_bytes,
            root=root,
            dry_run=dry_run,
        )
        cfg, logger = params.cfg, params.logger
        config_check = _config_check_for_run(params)
        if cfg is None or not config_check.get("ok", False):
            errors_text = _config_errors_text(config_check)
            _log_config_warnings(logger, config_check)
            logger.error("Config validation failed — aborting: %s", errors_text)
            if params.root is not None and params.dataset_name:
                pipeline = PipelineRunContext(
                    params.dataset_name, root=params.root, steps=[_step], smoke=smoke
                )
                pipeline.record_stage(
                    "config_check",
                    execution="SUCCESS",
                    validation="FAILED",
                    publication="NOT_PUBLISHED",
                    error=errors_text,
                )
                pipeline.finish(status="FAILED", error=errors_text)
            raise typer.Exit(code=1)

        _log_config_warnings(logger, config_check)
        years_arg = years if isinstance(years, str) else None
        year_arg = year if isinstance(year, int) else None
        selected_years = iter_selected_years(cfg, year_arg=year_arg, years_arg=years_arg)
        pipeline = PipelineRunContext(cfg.dataset, root=cfg.root, steps=[_step], smoke=smoke)

        # Cache degli external anche nei comandi di step: `run clean`/`run mart`
        # chiamano run_year direttamente e non passano da resolve_and_run_support.
        if _step in ("clean", "mart") and not params.dry_run:
            from toolkit.domain.support import ensure_external_supports

            try:
                ensure_external_supports(
                    cfg,
                    refresh=refresh_support,
                    smoke=params.sampling_active,
                    logger=logger,
                )
            except Exception as exc:
                logger.error("Support external cache failed: %s", exc)
                try:
                    pipeline.record_stage(
                        "support_external",
                        execution="FAILED",
                        validation="NOT_RUN",
                        publication="NOT_PUBLISHED",
                        error=str(exc),
                    )
                    pipeline.finish(status="FAILED", error=str(exc))
                except Exception as persist_exc:
                    logger.warning(
                        "Persistenza esito support_external fallita: %s",
                        persist_exc,
                    )
                raise typer.Exit(code=1) from exc

        _execute_step_with_pipeline(
            cfg,
            logger,
            selected_years,
            step=_step,
            dry_run=params.dry_run,
            sample_rows=params.sample_rows,
            sample_bytes=params.sample_bytes,
            smoke=smoke,
            pipeline=pipeline,
            sampling_active=params.sampling_active,
        )

    cmd.__name__ = f"run_{_step}_cmd"
    cmd.__doc__ = _STEP_DOCSTRINGS.get(_step, f"Esegue lo step {_step} della pipeline.")
    return cmd


run_raw_cmd = _make_step_cmd("raw")
run_clean_cmd = _make_step_cmd("clean")
run_mart_cmd = _make_step_cmd("mart")


# ---------------------------------------------------------------------------
# Batch execution (toolkit run --batch)
# ---------------------------------------------------------------------------


# Alias backward-compat per helper interno (test_cmd_batch importa da qui).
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
) -> None:
    """Esegue piu' config in sequenza e stampa un report aggregato.

    Ogni config viene eseguito via ``_run_pipeline()`` — la stessa funzione
    usata da ``toolkit run``. Il loop batch aggiunge solo la tabella riassuntiva.

    Args:
        batch_file: Path al file con lista di dataset.yml.
        step: Step da eseguire (raw, clean, mart, all). Default ``all``.
        years: Anni da eseguire per ogni config: lista esplicita (es. ``"2024,2025"``)
            oppure ``"latest"`` (ultimo anno configurato). ``None`` = tutti gli anni
            del dataset.
        smoke: Alias per --sample-rows 1000 --sample-bytes 1048576.
        sample_rows: Limite righe in CLEAN.
        sample_bytes: Limite bytes in RAW.
        root: Override root output.
        json_output: Output JSON.
        dry_run: Solo plan senza esecuzione.
        refresh_support: Rigenera i support anche se gli output esistono
            (stesso significato di ``toolkit run --refresh-support``).
    """
    config_paths = read_config_list(Path(batch_file))

    rows: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []
    details: list[str] = []

    for config_path in config_paths:
        started_at = perf_counter()
        # Fallback se _run_pipeline fallisce prima di risolvere il config:
        # lo stem di dataset.yml è sempre "dataset", non lo slug.
        dataset_label = fallback_label(config_path)

        # In modalita' --json, reindirizza stdout per evitare che i log
        # del toolkit contaminino l'output JSON.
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
                )
                status = "SUCCESS" if results["status"] == "passed" else "FAILED"
                # In dry-run, un esito ok e' un piano valido, non una run eseguita
                if status == "SUCCESS" and dry_run:
                    status = "DRY_RUN"
                dataset_label = results.get("dataset_name") or dataset_label
            except Exception as exc:
                status = "FAILED"
                failures.append(
                    {"config": str(config_path), "dataset": dataset_label, "error": str(exc)}
                )

            config_warnings = [
                _issue_message(issue)
                for issue in (results.get("config_check") or {}).get("warnings", [])
            ]
            if config_warnings:
                details.append(
                    f"- dataset={dataset_label} config={config_path}: "
                    + "; ".join(f"warning: {message}" for message in config_warnings)
                )
            rows.append(
                {
                    "dataset": dataset_label,
                    "config": str(config_path),
                    "step": step,
                    "years": str(results.get("years")) if status in ("SUCCESS", "DRY_RUN") else "-",
                    "status": status,
                    "config_warnings": config_warnings,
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
# Pipeline completa — condivisa tra `toolkit run` (default) e `run full`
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
) -> dict[str, Any]:
    """Esegue pre-flight + support + raw → clean → mart.

    Versione pura senza output: non stampa nulla, non alza eccezioni CLI.
    Restituisce un dict con esito, step e readiness.

    Args:
        config: Path/slug per dataset.yml, o None per auto-detect CWD.
        years: Anni separati da virgola, o None per tutti quelli configurati.
        step: Step da eseguire (raw, clean, mart, all). Default ``all``.
        smoke: Se True, attiva --sample-rows 1000 --sample-bytes 1048576.
        sample_rows: Limite righe in CLEAN (LIMIT su output SQL).
        sample_bytes: Limite bytes in RAW (HTTP Range + troncamento).
        root: Override root output directory.
        dry_run: Se True, solo plan senza esecuzione.

    Returns:
        Dict con ``status`` (``passed``/``failed``), ``steps`` (per anno),
        ``config``, ``years``, e readiness per ogni layer.
    """
    params = resolve_run_context(
        config,
        smoke=smoke,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
        root=root,
        dry_run=dry_run,
    )
    logger = params.logger
    dry_flag = params.dry_run
    sample_rows_final = params.sample_rows
    sample_bytes_final = params.sample_bytes
    sample_mode = params.sampling_active
    years_arg = years if isinstance(years, str) else None
    cfg = params.cfg
    if cfg is not None:
        selected_years = iter_selected_years(cfg, year_arg=None, years_arg=years_arg)
        dataset_name = cfg.dataset
        record_dataset = dataset_name
        root = cfg.root
    else:
        selected_years = []
        report_preview = params.config_report or {}
        record_dataset = params.dataset_name
        dataset_name = record_dataset or report_preview.get("slug") or "?"
        root = params.root

    results: dict[str, Any] = {
        "config": config,
        "dataset_name": dataset_name,
        "years": selected_years,
        "steps": {},
        "status": "passed",
    }
    pipeline: PipelineRunContext | None = None
    if root is not None and record_dataset:
        pipeline = PipelineRunContext(record_dataset, root=root, steps=[step], smoke=smoke)
        results["pipeline_run_id"] = pipeline.pipeline_run_id
    pipeline_error: str | None = None

    try:
        # ── Config check (sempre, zero network I/O) ─────────────────────────
        config_check = _config_check_for_run(params)
        results["config_check"] = config_check
        if cfg is None or not config_check.get("ok", False):
            errors_text = _config_errors_text(config_check)
            _log_config_warnings(logger, config_check)
            if pipeline is not None:
                pipeline.record_stage(
                    "config_check",
                    execution="SUCCESS",
                    validation="FAILED",
                    publication="NOT_PUBLISHED",
                    error=errors_text,
                )
                pipeline.finish(status="FAILED", error=errors_text)
            logger.error("Config validation failed — aborting: %s", errors_text)
            results["status"] = "failed"
            return results
        _log_config_warnings(logger, config_check)
        assert pipeline is not None

        # ── Source probe (solo in esecuzione reale, fa rete) ─────────────────
        if not dry_flag:
            from toolkit.domain.preflight import run_preflight_loaded

            preflight = run_preflight_loaded(
                cfg,
                config_check,
                config_label=config,
                years_arg=years_arg,
            )
            results["preflight"] = {
                "config_check": preflight["config_check"],
                "sources": preflight["sources"],
            }
            if preflight["status"] != "passed":
                logger.warning(
                    "Pre-flight: %d source(s) unreachable (pipeline continua)",
                    sum(1 for s in preflight["sources"] if not s["reachable"]),
                )

        # Process support datasets (ADR-005: ensure — skip se output presenti, materializza se manca)
        from toolkit.domain.support import resolve_and_run_support

        support_status = resolve_and_run_support(
            cfg,
            logger=logger,
            dry_run=dry_flag,
            smoke=smoke,
            sample_rows=sample_rows_final,
            sample_bytes=sample_bytes_final,
            sample_mode=sample_mode,
            refresh=refresh_support,
            run_year_fn=run_year,
            load_cfg_fn=load_cfg_and_logger,
        )
        if support_status == "failed":
            results["status"] = "failed"
            pipeline_error = pipeline_error or "support failed"
            pipeline.record_stage(
                "support",
                execution="FAILED",
                validation="NOT_RUN",
                publication="NOT_PUBLISHED",
                error="support failed",
            )

        # ── Candidate ────────────────────────────────────────────────────────
        candidate_blocked = results["status"] == "failed" and not dry_flag
        if not candidate_blocked:
            is_mart_only = cfg.is_mart_only
            run_step = "mart" if (is_mart_only and step == "all") else step
            fail_on_error_flag = bool(cfg.validation.fail_on_error)

            for year in selected_years:
                results["steps"][str(year)] = {"run": "running", "validate": "running"}
                ctx = None
                try:
                    logger.info("Run %s — year=%s", run_step, year)
                    ctx = run_year(
                        cfg,
                        year,
                        step=run_step,
                        dry_run=dry_flag,
                        logger=logger,
                        sample_rows=sample_rows_final,
                        sample_bytes=sample_bytes_final,
                        smoke=smoke,
                        pipeline_run_id=pipeline.pipeline_run_id,
                    )
                except ValidationGateError as exc:
                    logger.error("Run %s year=%s fallito: %s", run_step, year, exc)
                    failed_ctx = getattr(exc, "context", None)
                    failed_validations: dict[str, Any] = {}
                    if failed_ctx is not None:
                        try:
                            record_year_run_in_pipeline(
                                pipeline,
                                root=cfg.root,
                                year=year,
                                run_context=failed_ctx,
                                dry_run=dry_flag,
                            )
                        except Exception as persist_exc:
                            logger.warning(
                                "Persistenza esito anno fallita (%s): %s",
                                year,
                                persist_exc,
                            )
                        failed_validations = getattr(failed_ctx, "validations", {}) or {}
                    else:
                        try:
                            pipeline.record_stage(
                                "year_run",
                                year=year,
                                execution="FAILED",
                                validation="NOT_RUN",
                                publication="NOT_PUBLISHED",
                                error=str(exc),
                            )
                        except Exception as persist_exc:
                            logger.warning(
                                "Persistenza esito anno fallita (%s): %s",
                                year,
                                persist_exc,
                            )
                    results["steps"][str(year)] = {
                        "run": "failed",
                        "validate": "failed",
                        "error": str(exc),
                        "validations": failed_validations,
                    }
                    results["status"] = "failed"
                    pipeline_error = pipeline_error or str(exc)
                    break
                except RunContextError as exc:
                    logger.error("Run %s year=%s fallito: %s", run_step, year, exc)
                    ctx = exc.context
                    try:
                        record_year_run_in_pipeline(
                            pipeline, root=cfg.root, year=year, run_context=ctx, dry_run=dry_flag
                        )
                    except Exception as persist_exc:
                        logger.warning(
                            "Persistenza esito anno fallita (%s): %s",
                            year,
                            persist_exc,
                        )
                    results["steps"][str(year)] = {
                        "run": "failed",
                        "validate": "failed",
                        "error": str(exc),
                        "validations": ctx.validations,
                    }
                    results["status"] = "failed"
                    pipeline_error = pipeline_error or str(exc)
                    break
                except Exception as exc:
                    logger.error("Run %s year=%s fallito: %s", run_step, year, exc)
                    try:
                        pipeline.record_stage(
                            "year_run",
                            year=year,
                            execution="FAILED",
                            validation="NOT_RUN",
                            publication="NOT_PUBLISHED",
                            error=str(exc),
                        )
                    except Exception as persist_exc:
                        logger.warning(
                            "Persistenza esito anno fallita (%s): %s",
                            year,
                            persist_exc,
                        )
                    results["steps"][str(year)] = {
                        "run": "failed",
                        "validate": "failed",
                        "error": str(exc),
                        "validations": {},
                    }
                    results["status"] = "failed"
                    pipeline_error = pipeline_error or str(exc)
                    break

                record_year_run_in_pipeline(
                    pipeline, root=cfg.root, year=year, run_context=ctx, dry_run=dry_flag
                )

                if not dry_flag:
                    required_layers: tuple[str, ...]
                    if run_step == "raw":
                        required_layers = ("raw",)
                    elif run_step == "clean":
                        required_layers = ("clean",)
                    elif run_step == "mart":
                        required_layers = ("mart",)
                    elif is_mart_only:
                        required_layers = ("mart",)
                    elif cfg.raw_disabled:
                        required_layers = ("clean", "mart")
                    else:
                        required_layers = ("raw", "clean", "mart")
                    all_passed = all(
                        ctx.validations.get(layer, {}).get("passed", False)
                        for layer in required_layers
                    )
                    results["steps"][str(year)] = {
                        "run": "ok",
                        "validate": "passed" if all_passed else "failed",
                        "validations": ctx.validations,
                    }
                    if not all_passed and fail_on_error_flag:
                        results["status"] = "failed"
                        pipeline_error = pipeline_error or f"year {year} validation failed"

            if (
                results["status"] == "passed"
                and not dry_flag
                and step in ("all", "mart")
                and cfg.has_multi_year_mart
            ):
                try:
                    _maybe_run_multi_year_mart(
                        cfg,
                        selected_years,
                        dry_run=False,
                        logger=logger,
                        sampling_active=sample_mode,
                        pipeline_ctx=pipeline,
                    )
                    multi_stage = next(
                        (
                            stage
                            for stage in reversed(pipeline.stages)
                            if stage.get("name") == "mart_multi_year" and stage.get("year") is None
                        ),
                        None,
                    )
                    if multi_stage and multi_stage.get("validation") == "FAILED":
                        results["multi_year_mart"] = "failed"
                        pipeline_error = pipeline_error or str(
                            multi_stage.get("error") or "multi-year mart validation failed"
                        )
                    else:
                        results["multi_year_mart"] = "ok"
                except Exception as exc:
                    results["multi_year_mart"] = f"failed: {exc}"
                    pipeline_error = pipeline_error or str(exc)
                    if fail_on_error_flag:
                        results["status"] = "failed"

            # Readiness calcolata DOPO il mart multi-year: le tabelle con
            # mart.tables[].years vengono scritte solo a fine loop, quindi una
            # review per-anno dentro il loop le vedrebbe mancanti (issue #550).
            if not dry_flag:
                from toolkit.domain.readiness import review_readiness as _review_readiness

                for year in selected_years:
                    step_result = results["steps"].get(str(year))
                    if not step_result or step_result.get("run") != "ok":
                        continue
                    readiness = _review_readiness(
                        str(cfg.base_dir / "dataset.yml"), year or None, _cfg=cfg
                    )
                    step_result["readiness"] = readiness.get("readiness")
                    step_result["checks"] = readiness.get("check_count", 0)
                    step_result["checks_ok"] = readiness.get("ok_count", 0)
                    step_result["checks_fail"] = readiness.get("fail_count", 0)
                    step_result["layers"] = readiness.get("layers", {})

        if dry_flag:
            pipeline.mark_dry_run()
        elif results["status"] != "passed":
            pipeline.finish(status="FAILED", error=pipeline_error)
        else:
            final_record = pipeline.finish(error=pipeline_error)
            if final_record.get("status") in {"FAILED", "ABORTED"}:
                results["status"] = "failed"
                if pipeline_error:
                    results.setdefault("error", pipeline_error)
        return results
    except BaseException as exc:
        if pipeline is not None:
            failed_ctx = getattr(exc, "context", None)
            if failed_ctx is not None and cfg is not None and pipeline.status == "RUNNING":
                failed_year = getattr(failed_ctx, "year", None)
                if isinstance(failed_year, int):
                    try:
                        record_year_run_in_pipeline(
                            pipeline,
                            root=cfg.root,
                            year=failed_year,
                            run_context=failed_ctx,
                            dry_run=dry_flag,
                        )
                    except Exception as persist_exc:
                        logger.warning(
                            "Persistenza esito anno fallita (%s): %s",
                            failed_year,
                            persist_exc,
                        )
            finalize_pipeline_on_error(pipeline, exc)
        raise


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
    """Wrapper CLI: esegue _run_pipeline e stampa output su stdout."""
    # In --json qualunque stampa del runtime (es. Execution Plan del dry-run)
    # viene isolata: stdout resta un solo documento JSON parsabile.
    with stdout_guard(json_output):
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
    for y, s in results.get("steps", {}).items():
        typer.echo(f"  {y}: run={s['run']} validate={s['validate']}")
        # Show error if run failed with exception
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
                # `binary_file_detected` è atteso per XLSX/XLS/ODS: il formato
                # è già esplicito in `is_binary_file`, non è un warning.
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
                ready = sum(1 for t in tbl if t.get("readable"))
                parts.append(f"{ready}/{len(tbl)} tabelle")
            typer.echo(
                f"       {lname}: {icon}  {'  '.join(parts)}"
                if parts
                else f"       {lname}: {icon}"
            )
            # Show validation errors and warnings inline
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
    from toolkit.domain.preflight import run_preflight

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
                results = run_preflight(
                    config_path,
                    years_arg=years,
                    sql_check=sql_check,
                    sql_only=sql_only,
                )
                status = "SUCCESS" if results.get("status") == "passed" else "FAILED"
                dataset_label = results.get("dataset") or dataset_label
            except Exception as exc:
                status = "FAILED"
                error_msg = str(exc)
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

    from toolkit.domain.preflight import run_preflight

    result = run_preflight(config, years_arg=years, sql_check=sql_check, sql_only=sql_only)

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
    """Register ``toolkit run`` command group.

    ``toolkit run`` (default) → pipeline completa con preflight + support.
    Subcommands: preflight, raw, clean, mart.
    """
    run_sub = typer.Typer(no_args_is_help=False, add_completion=False)

    @run_sub.callback(invoke_without_command=True)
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
            )
            return
        if step != "all":
            typer.echo(
                "--step requires --batch; for a single dataset use: "
                f"toolkit run {step} --config <dataset.yml>",
                err=True,
            )
            raise typer.Exit(code=2)
        try:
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
        except FileNotFoundError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1)

    # Subcomandi layer
    run_sub.command("preflight")(run_preflight_cmd)
    run_sub.command("raw")(run_raw_cmd)
    run_sub.command("clean")(run_clean_cmd)
    run_sub.command("mart")(run_mart_cmd)

    app.add_typer(run_sub, name="run", help="Esegue la pipeline per un dataset.")
