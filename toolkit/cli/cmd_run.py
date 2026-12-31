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
from toolkit.core.config import ensure_dict
from toolkit.domain.sql_validation import validate_sql_dry_run
from toolkit.clean.run import run_clean
from toolkit.clean.validate import run_clean_validation
from toolkit.core.logging import bind_logger, get_logger
from toolkit.core.paths import RAW_PROFILE, layer_dataset_dir, layer_year_dir
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    record_year_run_in_pipeline,
)
from toolkit.core.publication import discard_staging, prepare_staging, publish_staged
from toolkit.scout.pool import ProbePool, probe_fmt
from toolkit.core.run_context import RunContext
from toolkit.domain.common import iter_selected_years
from toolkit.domain.source_utils import (
    resolve_source as _resolve_source,
    source_applies_to_year as _source_applies_to_year,
)
from toolkit.mart.run import run_mart, run_mart_multi_year
from toolkit.mart.validate import run_mart_validation
from toolkit.raw.run import run_raw
from toolkit.raw.validate import run_raw_validation


class ValidationGateError(RuntimeError):
    """Layer validation failed in strict mode."""

    pass


class RunContextError(RuntimeError):
    """Pipeline run failed, but context with partial validation is available."""

    def __init__(self, message: str, context: Any):
        super().__init__(message)
        self.context = context


def _persist_pipeline(logger, message: str, operation) -> None:
    try:
        operation()
    except Exception as exc:
        logger.warning("%s: %s", message, exc)


def _record_year_child(
    pipeline: Any | None,
    *,
    cfg,
    year: int,
    context: RunContext,
    logger,
    dry_run: bool = False,
) -> None:
    """Registra/aggiorna il child annuale nel PipelineRun, senza mascherare errori."""
    if pipeline is None:
        return
    _persist_pipeline(
        logger,
        "Persistenza esito YearRun nel PipelineRun fallita",
        lambda: record_year_run_in_pipeline(
            pipeline,
            root=cfg.root,
            year=year,
            run_context=context,
            dry_run=dry_run,
        ),
    )


def _finish_invocation_pipeline(
    pipeline: PipelineRunContext,
    *,
    dry_run: bool,
    error: str | None = None,
    status: str | None = None,
) -> dict[str, Any]:
    if dry_run:
        pipeline.mark_dry_run()
    elif status is not None:
        pipeline.finish(status=status, error=error)
    else:
        pipeline.finish(error=error)
    return pipeline.to_dict()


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
) -> PipelineRunContext:
    """Invocation senza support/readiness (entrypoint Python e step commands)."""
    pipeline = PipelineRunContext(cfg.dataset, root=cfg.root, steps=[step], smoke=pipeline_smoke)
    try:
        for year in selected_years:
            run_year(
                cfg,
                year,
                step=step,
                dry_run=dry_run,
                logger=logger,
                sample_rows=sample_rows,
                sample_bytes=sample_bytes,
                smoke=smoke,
                pipeline=pipeline,
            )
        if step in ("all", "mart"):
            _maybe_run_multi_year_mart(
                cfg,
                selected_years,
                dry_run=dry_run,
                logger=logger,
                sampling_active=bool(sampling_active),
                pipeline=pipeline,
            )
        _finish_invocation_pipeline(pipeline, dry_run=dry_run)
    except BaseException as exc:
        finalize_pipeline_on_error(pipeline, exc)
        raise
    return pipeline


def _validation_runner(layer_name: str):
    if layer_name == "raw":
        return lambda cfg, year, logger: run_raw_validation(cfg.root, cfg.dataset, year, logger)
    if layer_name == "clean":
        return run_clean_validation
    if layer_name == "mart":
        return run_mart_validation
    raise ValueError(f"Unsupported validation layer: {layer_name}")


def _planned_layers(step: str, *, raw_disabled: bool = False) -> list[str]:
    if step == "all":
        layers = ["raw", "clean", "mart"]
    elif step == "raw":
        layers = ["raw"]
    else:
        layers = [step]
    if raw_disabled:
        layers = [layer for layer in layers if layer != "raw"]
    return layers


def _layers_from_start(layers: list[str], start_from_layer: str | None) -> list[str]:
    if start_from_layer is None:
        return layers
    if start_from_layer not in layers:
        raise ValueError(f"Cannot start from layer '{start_from_layer}' for planned steps {layers}")
    start_index = layers.index(start_from_layer)
    return layers[start_index:]


def _validate_execution_plan(cfg, step: str) -> list[str]:
    layers = _planned_layers(step, raw_disabled=cfg.raw_disabled)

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
                f"This config is not bootstrapped yet.\n"
                f"Run: toolkit run raw -c <config> -y <year>\n"
                f"Then review sql/clean.sql and run: toolkit run all ..."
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


def _scaffold_clean_after_raw(cfg, year: int, logger) -> None:
    """Scaffold clean.sql after a successful raw run, if missing.

    Legge il profilo RAW scritto su disco e genera sql/clean.sql se assente.
    Comportamento identico al precedente hook inside run_raw, ma decoupled
    dal layer engine.
    """
    from toolkit.core.io import read_json_or_none
    from toolkit.scaffold.clean import scaffold_clean_if_missing

    profile_path = layer_year_dir(cfg.root, "raw", cfg.dataset, year) / "_profile" / RAW_PROFILE
    profile = read_json_or_none(profile_path)
    if not profile:
        return
    try:
        scaffold_clean_if_missing(
            profile,
            cfg.dataset,
            year,
            cfg.base_dir,
            ensure_dict(cfg.clean),
            logger,
        )
    except Exception as exc:
        logger.warning("scaffold clean.sql failed: %s: %s", type(exc).__name__, exc)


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


def _execute_layer(
    layer_name: str,
    layer_fn,
    cfg,
    year: int,
    context,
    base_logger,
    *args,
    sample_mode: bool = False,
    fail_on_error: bool = False,
    validation_mode: str = "strict",
    **kwargs,
) -> dict[str, Any]:
    """Execute a layer + validation. Returns {'ok', 'validations', 'has_warnings'}.

    Pure function: no nonlocal state, no side effects beyond context updates.
    Pipeline-specific params (sample_mode, fail_on_error, validation_mode) are
    extracted from kwargs and not forwarded to the layer function.
    """
    layer_validations: dict[str, dict[str, Any]] = {}
    has_warnings = False

    layer_logger = bind_logger(base_logger, layer=layer_name)
    context.start_layer(layer_name)
    staged = prepare_staging(
        cfg.root,
        layer_name,
        cfg.dataset,
        year,
        stage_id=getattr(context, "run_id", None),
    )
    try:
        metrics = layer_fn(
            *args,
            logger=layer_logger,
            stage_dir=staged.stage_dir,
            publish=False,
            **kwargs,
        )
        context.complete_layer(layer_name)
        if isinstance(metrics, dict):
            context.set_layer_metrics(layer_name, **metrics)

        if layer_name == "raw":
            summary = run_raw_validation(
                cfg.root,
                cfg.dataset,
                year,
                layer_logger,
                layer_dir=staged.stage_dir,
            )
        else:
            summary = _validation_runner(layer_name)(
                cfg,
                year,
                layer_logger,
                sample_mode=sample_mode,
                layer_dir=staged.stage_dir,
                logical_dir=staged.final_dir,
            )
        context.set_validation(layer_name, summary)
        layer_validations[layer_name] = summary

        gate_ok = _apply_validation_gate(
            summary,
            layer_name=layer_name,
            validation_mode=validation_mode,
            fail_on_error=fail_on_error,
            logger=layer_logger,
        )
        if gate_ok:
            publish_staged(
                staged,
                cleanup_stale_parquet=(layer_name == "mart"),
                logger=base_logger,
            )
        else:
            discard_staging(staged)
            has_warnings = True

        return {"ok": True, "validations": layer_validations, "has_warnings": has_warnings}
    except Exception as exc:
        discard_staging(staged)
        context.fail_layer(layer_name, str(exc))
        if fail_on_error:
            context.fail_run(str(exc))
            if isinstance(exc, ValidationGateError):
                raise
            raise RunContextError(str(exc), context) from exc
        has_warnings = True
        base_logger.warning(
            "SKIP %s layer for %s (%s) — source unreachable? %s",
            layer_name,
            cfg.dataset,
            year,
            exc,
        )
        return {"ok": False, "validations": layer_validations, "has_warnings": has_warnings}


def _validate_layer(
    layer_name: str,
    cfg,
    year: int,
    logger,
    *,
    sample_mode: bool = False,
) -> dict[str, Any]:
    """Run validation on a completed layer. Returns validation summary dict."""
    validation_kwargs = {}
    if layer_name in ("clean", "mart"):
        validation_kwargs["sample_mode"] = sample_mode
    return _validation_runner(layer_name)(cfg, year, logger, **validation_kwargs)


def _apply_validation_gate(
    summary: dict[str, Any],
    *,
    layer_name: str,
    validation_mode: str,
    fail_on_error: bool,
    logger,
) -> bool:
    """Decide pass/fail/warn from validation summary. Returns True if ok."""
    if summary.get("passed", False):
        return True

    # Log actual errors and warnings before gate decision
    for err in summary.get("errors", []):
        logger.error("VALIDATION %s: %s", layer_name.upper(), err)
    for warn in summary.get("warnings", []):
        logger.warning("VALIDATION %s: %s", layer_name.upper(), warn)

    message = f"{layer_name.upper()} validation failed"
    if validation_mode == "strict" and fail_on_error:
        raise ValidationGateError(message)
    if validation_mode == "warn_only":
        logger.warning(
            "VALIDATION %s (%s) — warn_only mode, continuing",
            layer_name.upper(),
            message,
        )
    return False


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
    pipeline: Any | None = None,
    pipeline_run_id: str | None = None,
) -> RunContext:
    if logger is None:
        logger = get_logger()

    fail_on_error = bool(cfg.validation.fail_on_error)
    validation_mode = cfg.validation.mode
    planned_layers = _validate_execution_plan(cfg, step)
    layers_to_run = _layers_from_start(planned_layers, start_from_layer)

    pid = getattr(pipeline, "pipeline_run_id", None) or pipeline_run_id
    context = RunContext(
        cfg.dataset,
        year,
        root=cfg.root,
        smoke=smoke,
        pipeline_run_id=pid,
    )
    if pipeline is not None:
        _persist_pipeline(
            logger,
            "Registrazione child YearRun nel PipelineRun fallita",
            lambda: pipeline.add_child(
                year=year,
                run_id=context.run_id,
                status="RUNNING",
                path=context.path,
                dataset=cfg.dataset,
            ),
        )
    all_layers = ("raw", "clean", "mart")
    requested_layers = set(layers_to_run)
    context.set_layers_status(
        [layer for layer in all_layers if layer not in requested_layers], "NOT_RUN"
    )
    base_logger = bind_logger(
        logger,
        dataset=cfg.dataset,
        year=year,
        run_id=context.run_id,
    )
    log_ctx = (
        f"RUN context | dataset={cfg.dataset}"
        f"{f' source_id={cfg.source_id}' if cfg.source_id else ''}"
        f" year={year} base_dir={cfg.base_dir}"
        f" effective_root={cfg.root}"
        f" root_source={cfg.root_source}"
    )
    base_logger.debug(log_ctx)

    # Backward compat: batch --step probe instrada verso _run_probe
    if step == "probe":
        try:
            if dry_run:
                context.set_layers_status(all_layers, "NOT_RUN")
                context.mark_dry_run()
            else:
                _run_probe(cfg, year, base_logger)
                context.set_layers_status(all_layers, "NOT_RUN")
                context.complete_run()
        except BaseException as exc:
            context.set_layers_status(all_layers, "NOT_RUN")
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                context.abort_run(str(exc) or type(exc).__name__)
            else:
                context.fail_run(str(exc) or type(exc).__name__)
            _record_year_child(
                pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=dry_run
            )
            raise
        _record_year_child(
            pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=dry_run
        )
        return context

    if dry_run:
        try:
            context.set_layers_status(all_layers, "NOT_RUN")
            context.mark_dry_run()
            _print_execution_plan(cfg, year, layers_to_run, context, fail_on_error)
            validate_sql_dry_run(cfg, year=year, layers=layers_to_run, dry_run=dry_run)
        except BaseException as exc:
            context.set_layers_status(all_layers, "NOT_RUN")
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                context.abort_run(str(exc) or type(exc).__name__)
            else:
                context.fail_run(str(exc) or type(exc).__name__)
            _record_year_child(
                pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=True
            )
            raise
        if any(layer in {"clean", "mart"} for layer in layers_to_run):
            typer.echo("sql_validation: OK")
            typer.echo("")
        _record_year_child(
            pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=True
        )
        return context

    base_logger.debug("RUN -> step=%s dataset=%s year=%s", step, cfg.dataset, year)
    run_has_validation_warnings = False
    sample_mode = sample_rows is not None or sample_bytes is not None

    validations: dict[str, dict[str, Any]] = {}
    _run_error: Exception | None = None

    source_id = cfg.source_id

    try:
        if "raw" in layers_to_run:
            result = _execute_layer(
                "raw",
                run_raw,
                cfg,
                year,
                context,
                base_logger,
                cfg.dataset,
                year,
                cfg.root,
                ensure_dict(cfg.raw),
                base_dir=cfg.base_dir,
                run_id=context.run_id,
                output_cfg=ensure_dict(cfg.output),
                clean_cfg=ensure_dict(cfg.clean),
                sample_bytes=sample_bytes,
                source_id=source_id,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
            if result["ok"]:
                _scaffold_clean_after_raw(cfg, year, base_logger)
            else:
                layers_to_run = []

        sampling_active = smoke or sample_rows is not None or sample_bytes is not None

        if "clean" in layers_to_run and not cfg.is_mart_only:
            raw_sources = ensure_dict(cfg.raw).get("sources", [])
            result = _execute_layer(
                "clean",
                run_clean,
                cfg,
                year,
                context,
                base_logger,
                cfg.dataset,
                year,
                cfg.root,
                ensure_dict(cfg.clean),
                base_dir=cfg.base_dir,
                output_cfg=ensure_dict(cfg.output),
                sample_rows=sample_rows,
                source_id=source_id,
                support_cfg=ensure_dict(cfg.support),
                smoke=sampling_active,
                raw_sources=raw_sources,
                raw_enabled=cfg.raw.enabled,
                memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
                run_id=context.run_id,
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
            if not result["ok"]:
                layers_to_run = [layer for layer in layers_to_run if layer != "mart"]

        if "mart" in layers_to_run and cfg.has_single_year_mart:
            result = _execute_layer(
                "mart",
                run_mart,
                cfg,
                year,
                context,
                base_logger,
                cfg.dataset,
                year,
                cfg.root,
                ensure_dict(cfg.mart),
                base_dir=cfg.base_dir,
                clean_cfg=ensure_dict(cfg.clean),
                output_cfg=ensure_dict(cfg.output),
                support_cfg=ensure_dict(cfg.support),
                source_id=source_id,
                smoke=sampling_active,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
                run_id=context.run_id,
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
        elif "mart" in layers_to_run and cfg.has_multi_year_mart:
            _skip_mart_validation(cfg, year, context, validations)
            context.set_layers_status(["mart"], "NOT_RUN")
    except Exception as exc:
        _run_error = exc
        # Le validations parziali sono nel context (settate prima dell'eccezione)
        validations.update(context.validations)
        if context.status == "RUNNING":
            context.fail_run(str(exc) or type(exc).__name__)
    except BaseException as exc:
        active = [
            layer
            for layer in requested_layers
            if context.layers[layer]["status"] == "PENDING"
            and context.layers[layer].get("started_at") is not None
        ]
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            context.set_layers_status(active, "ABORTED")
            context.set_layers_status(requested_layers, "SKIPPED")
            context.abort_run(str(exc) or type(exc).__name__)
        else:
            context.set_layers_status(active, "SKIPPED")
            context.set_layers_status(requested_layers, "SKIPPED")
            context.fail_run(str(exc) or type(exc).__name__)
        _record_year_child(
            pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=dry_run
        )
        raise

    context.set_layers_status(requested_layers, "SKIPPED")
    context.complete_run(success_with_warnings=run_has_validation_warnings)
    _record_year_child(
        pipeline, cfg=cfg, year=year, context=context, logger=logger, dry_run=dry_run
    )
    if _run_error is not None:
        if getattr(_run_error, "context", None) is None:
            try:
                setattr(_run_error, "context", context)
            except Exception:
                pass
        raise _run_error from None
    return context


def _skip_mart_validation(cfg, year: int, context, validations: dict) -> None:
    """Registra una validazione mart 'skippata' quando tutte le tabelle sono
    multi-year (issue #445).

    Il layer mart per-anno non ha nulla da eseguire/validare quando tutte le
    tabelle hanno ``years`` (vengono prodotte e validate da
    run_mart_multi_year a livello dataset). Senza questo, la validazione
    mart per-anno resterebbe vuota e il run risulterebbe fallito.
    """
    skipped_summary: dict[str, Any] = {
        "passed": True,
        "errors_count": 0,
        "warnings_count": 0,
        "quality_score": None,
        "quality_verdict": "skipped",
        "errors": [],
        "warnings": [],
        "checks": [],
        "summary": {
            "dir": str(layer_year_dir(cfg.root, "mart", cfg.dataset, year)),
            "skipped": True,
            "reason": "all mart tables are multi-year (mart.tables[].years) — "
            "validated at dataset level by run_mart_multi_year",
        },
    }
    validations["mart"] = skipped_summary
    context.set_validation("mart", skipped_summary)


def _record_multi_stage(
    pipeline: Any | None,
    logger,
    *,
    execution: str,
    validation: str,
    publication: str,
    failure_kind: str | None = None,
    error: str | None = None,
    validation_summary: dict[str, Any] | None = None,
) -> None:
    if pipeline is None:
        return
    _persist_pipeline(
        logger,
        "Persistenza stage mart_multi_year fallita",
        lambda: pipeline.record_stage(
            "mart_multi_year",
            execution=execution,
            validation=validation,
            publication=publication,
            failure_kind=failure_kind,
            error=error,
            validation_summary=validation_summary,
        ),
    )


def _maybe_run_multi_year_mart(
    cfg,
    selected_years: list[int],
    *,
    dry_run: bool = False,
    logger=None,
    sampling_active: bool = False,
    pipeline: Any | None = None,
) -> bool:
    """Run multi-year MART tables if any table has explicit ``years``.

    Da chiamare una volta per dataset (non per anno), dopo il processing
    dei singoli anni. Restituisce ``True`` se non ci sono fallimenti (o non
    applicabile), ``False`` se la validazione/esecuzione è fallita non-fatal.

    ``sampling_active`` indica che il root e' stato spostato in ``{root}/smoke``
    per via di ``--smoke``, ``--sample-rows`` o ``--sample-bytes``.
    """
    if not cfg.has_multi_year_mart:
        return True
    if logger is None:
        logger = get_logger()

    fail_on_error = bool(cfg.validation.fail_on_error)

    if dry_run:
        typer.echo("  multi-year mart tables detected")
        multi_year_dir = layer_dataset_dir(cfg.root, "mart", cfg.dataset)
        typer.echo(f"  output_dir: {multi_year_dir}")
        _record_multi_stage(
            pipeline,
            logger,
            execution="NOT_RUN",
            validation="NOT_RUN",
            publication="NOT_APPLICABLE",
        )
        return True

    logger.info(
        "MART multi-year | dataset=%s years=%s",
        cfg.dataset,
        ",".join(str(y) for y in selected_years),
    )
    pid = getattr(pipeline, "pipeline_run_id", None)
    try:
        result = run_mart_multi_year(
            cfg.dataset,
            selected_years,
            cfg.root,
            ensure_dict(cfg.mart),
            logger,
            base_dir=cfg.base_dir,
            output_cfg=ensure_dict(cfg.output),
            support_cfg=ensure_dict(cfg.support),
            source_id=cfg.source_id,
            smoke=sampling_active,
            pipeline_run_id=pid,
        )
    except ValidationGateError as exc:
        _record_multi_stage(
            pipeline,
            logger,
            execution="FAILED",
            validation="NOT_RUN",
            publication="NOT_PUBLISHED",
            failure_kind="blocking",
            error=str(exc),
        )
        raise
    except Exception as exc:
        _record_multi_stage(
            pipeline,
            logger,
            execution="FAILED",
            validation="NOT_RUN",
            publication="NOT_PUBLISHED",
            failure_kind="blocking" if fail_on_error else "non_blocking",
            error=str(exc),
        )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART failed: {exc}") from exc
        logger.warning("Multi-year MART failed (non-fatal): %s", exc)
        return False

    if not (result or {}).get("validation_passed", True):
        errors = (result or {}).get("validation_errors") or ["multi-year mart validation failed"]
        error_text = "; ".join(str(e) for e in errors)
        _record_multi_stage(
            pipeline,
            logger,
            execution="SUCCESS",
            validation="FAILED",
            publication="NOT_PUBLISHED",
            failure_kind="blocking" if fail_on_error else "non_blocking",
            validation_summary={"passed": False, "errors_count": len(errors)},
            error=error_text,
        )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART validation failed: {errors}")
        logger.warning("Multi-year MART validation failed (non-fatal): %s", errors)
        return False

    _record_multi_stage(
        pipeline,
        logger,
        execution="SUCCESS",
        validation="PASSED",
        publication="PUBLISHED",
    )
    return True


# ---- run step wrappers for subcommand registration ----


def run(
    step: str,
    config: str | None = None,
    years: str | None = None,
    dry_run: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
):
    """Backward-compatible Python entrypoint used by tests and internal callers."""
    cfg, logger = load_cfg_and_logger(config)
    dry_flag = dry_run if isinstance(dry_run, bool) else False
    years_arg = years if isinstance(years, str) else None
    selected_years = iter_selected_years(cfg, years_arg=years_arg)

    _run_simple_invocation(
        cfg,
        selected_years,
        step=step,
        dry_run=dry_flag,
        logger=logger,
        sample_rows=sample_rows,
        sample_bytes=sample_bytes,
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

        years_arg = years if isinstance(years, str) else None
        year_arg = year if isinstance(year, int) else None
        selected_years = iter_selected_years(cfg, year_arg=year_arg, years_arg=years_arg)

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
                raise typer.Exit(code=1) from exc

        _run_simple_invocation(
            cfg,
            selected_years,
            step=_step,
            dry_run=params.dry_run,
            logger=logger,
            pipeline_smoke=smoke,
            sample_rows=params.sample_rows,
            sample_bytes=params.sample_bytes,
            smoke=smoke,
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

            rows.append(
                {
                    "dataset": dataset_label,
                    "config": str(config_path),
                    "step": step,
                    "years": str(results.get("years")) if status in ("SUCCESS", "DRY_RUN") else "-",
                    "status": status,
                    "duration": f"{perf_counter() - started_at:.3f}s",
                }
            )

    finish_batch_report(
        rows,
        failures,
        headers=["dataset", "years", "status", "duration", "config"],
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
    cfg, logger = params.cfg, params.logger
    dry_flag = params.dry_run
    sample_rows_final = params.sample_rows
    sample_bytes_final = params.sample_bytes
    sample_mode = params.sampling_active
    years_arg = years if isinstance(years, str) else None
    selected_years = iter_selected_years(cfg, year_arg=None, years_arg=years_arg)

    results: dict[str, Any] = {
        "config": config,
        "dataset_name": cfg.dataset,
        "years": selected_years,
        "steps": {},
        "status": "passed",
    }
    pipeline = PipelineRunContext(cfg.dataset, root=cfg.root, steps=[step], smoke=smoke)
    results["pipeline_run_id"] = pipeline.pipeline_run_id
    pipeline_error: str | None = None

    try:
        # ── Config check (sempre, zero network I/O) ─────────────────────────
        from toolkit.domain.preflight import run_config_check

        config_check = run_config_check(cfg, config)
        results["config_check"] = config_check
        if not config_check.get("ok", False):
            if dry_flag:
                logger.warning(
                    "Config: %s (dry-run, continua)", "; ".join(config_check.get("errors", []))
                )
            else:
                logger.error("Config validation failed — aborting")
                errors_text = (
                    "; ".join(str(e) for e in config_check.get("errors", [])) or "config failed"
                )
                pipeline.record_stage(
                    "config_check",
                    execution="SUCCESS",
                    validation="FAILED",
                    publication="NOT_APPLICABLE",
                    error=errors_text,
                    validation_summary={"passed": False, "errors_count": 1},
                )
                pipeline.finish(status="FAILED", error=errors_text)
                results["status"] = "failed"
                results["error"] = errors_text
                return results
        else:
            pipeline.record_stage(
                "config_check",
                execution="SUCCESS",
                validation="PASSED",
                publication="NOT_APPLICABLE",
            )
        for warn in config_check.get("warnings", []):
            logger.warning("Config: %s", warn)

        # ── Source probe (solo in esecuzione reale, fa rete) ─────────────────
        if not dry_flag:
            from toolkit.domain.preflight import run_preflight as _run_preflight

            preflight = _run_preflight(config, years_arg=years_arg)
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
            pipeline=pipeline,
        )
        if support_status == "failed":
            results["status"] = "failed"
            pipeline_error = pipeline_error or "support failed"
            pipeline.record_stage(
                "support",
                execution="FAILED",
                validation="NOT_RUN",
                publication="NOT_APPLICABLE",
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
                        pipeline=pipeline,
                    )
                except ValidationGateError as exc:
                    logger.error("Run %s year=%s fallito: %s", run_step, year, exc)
                    failed_ctx = getattr(exc, "context", None)
                    if failed_ctx is not None:
                        _record_year_child(
                            pipeline,
                            cfg=cfg,
                            year=year,
                            context=failed_ctx,
                            logger=logger,
                            dry_run=dry_flag,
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
                except RunContextError as exc:
                    logger.error("Run %s year=%s fallito: %s", run_step, year, exc)
                    ctx = exc.context
                    _record_year_child(
                        pipeline, cfg=cfg, year=year, context=ctx, logger=logger, dry_run=dry_flag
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
                    failed_ctx = getattr(exc, "context", None)
                    if failed_ctx is not None:
                        _record_year_child(
                            pipeline,
                            cfg=cfg,
                            year=year,
                            context=failed_ctx,
                            logger=logger,
                            dry_run=dry_flag,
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

                if ctx is not None:
                    _record_year_child(
                        pipeline, cfg=cfg, year=year, context=ctx, logger=logger, dry_run=dry_flag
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
                    multi_ok = _maybe_run_multi_year_mart(
                        cfg,
                        selected_years,
                        dry_run=False,
                        logger=logger,
                        sampling_active=sample_mode,
                        pipeline=pipeline,
                    )
                    if multi_ok is False:
                        results["multi_year_mart"] = "failed"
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
                    readiness = _review_readiness(str(cfg.base_dir / "dataset.yml"), year or None)
                    step_result["readiness"] = readiness.get("readiness")
                    step_result["checks"] = readiness.get("check_count", 0)
                    step_result["checks_ok"] = readiness.get("ok_count", 0)
                    step_result["checks_fail"] = readiness.get("fail_count", 0)
                    step_result["layers"] = readiness.get("layers", {})

        if dry_flag:
            _finish_invocation_pipeline(pipeline, dry_run=True)
        elif results["status"] != "passed":
            _finish_invocation_pipeline(
                pipeline, dry_run=False, status="FAILED", error=pipeline_error
            )
        else:
            final_record = _finish_invocation_pipeline(
                pipeline, dry_run=False, error=pipeline_error
            )
            if final_record.get("status") in {"FAILED", "ABORTED"}:
                results["status"] = "failed"
                if pipeline_error:
                    results.setdefault("error", pipeline_error)

        return results
    except BaseException as exc:
        failed_ctx = getattr(exc, "context", None)
        if failed_ctx is not None and pipeline.status == "RUNNING":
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
                "duration": f"{perf_counter() - started_at:.3f}s",
            }
        )

        if status == "FAILED":
            errs: list[str] = []
            for err in config_check.get("errors") or []:
                errs.append(f"config: {err}")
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
                typer.echo(f"   Config: 🔴 {e}")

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
