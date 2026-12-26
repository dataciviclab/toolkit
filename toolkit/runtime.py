"""Runtime orchestration Core: esecuzione dei layer e validazione.

Qui vive la logica riusabile di esecuzione per-anno (piano, layer, gate di
validazione, multi-year MART, PipelineRun) senza dipendenze da Operations o
dalla CLI. Le callback verso Operations/presentazione (probe, stampa piano,
supporto/readiness) sono iniettate dal chiamante (``cli.cmd_run``).
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from toolkit.clean.run import run_clean
from toolkit.clean.validate import run_clean_validation
from toolkit.core.config import ensure_dict
from toolkit.core.logging import bind_logger, get_logger
from toolkit.core.paths import RAW_PROFILE, layer_dataset_dir, layer_year_dir
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    record_year_run_in_pipeline,
)
from toolkit.core.publication import discard_staging, prepare_staging, publish_staged
from toolkit.core.run_context import RunContext
from toolkit.domain.sql_validation import validate_sql_dry_run
from toolkit.mart.run import run_mart, run_mart_multi_year
from toolkit.mart.validate import run_mart_validation
from toolkit.raw.run import run_raw
from toolkit.raw.validate import run_raw_validation


class ValidationGateError(RuntimeError):
    """Layer validation failed in strict mode."""

    def __init__(self, message: str, context: Any = None):
        super().__init__(message)
        self.context = context


class RunContextError(RuntimeError):
    """Pipeline run failed, but context with partial validation is available."""

    def __init__(self, message: str, context: Any):
        super().__init__(message)
        self.context = context


def _validation_runner(
    layer_name: str,
    *,
    validate_raw_fn: Callable[..., dict[str, Any]] | None = None,
    validate_clean_fn: Callable[..., dict[str, Any]] | None = None,
    validate_mart_fn: Callable[..., dict[str, Any]] | None = None,
):
    if layer_name == "raw":
        fn = validate_raw_fn or run_raw_validation

        def _raw(cfg, year, logger, *, sample_mode=False, layer_dir=None, logical_dir=None):
            del sample_mode, logical_dir
            kwargs: dict[str, Any] = {}
            if layer_dir is not None:
                kwargs["layer_dir"] = layer_dir
            return fn(cfg.root, cfg.dataset, year, logger, **kwargs)

        return _raw
    if layer_name in ("clean", "mart"):
        layer_validator: Callable[..., dict[str, Any]] = (
            validate_clean_fn
            if layer_name == "clean" and validate_clean_fn is not None
            else validate_mart_fn
            if layer_name == "mart" and validate_mart_fn is not None
            else run_clean_validation
            if layer_name == "clean"
            else run_mart_validation
        )

        def _layer(cfg, year, logger, *, sample_mode=False, layer_dir=None, logical_dir=None):
            kwargs: dict[str, Any] = {"sample_mode": sample_mode}
            if layer_dir is not None:
                kwargs["layer_dir"] = layer_dir
            if logical_dir is not None:
                kwargs["logical_dir"] = logical_dir
            return layer_validator(cfg, year, logger, **kwargs)

        return _layer
    raise ValueError(f"Unsupported validation layer: {layer_name}")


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
    start_index = layers.index(start_from_layer)
    return layers[start_index:]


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


def scaffold_clean_after_raw(cfg, year: int, logger) -> None:
    """Scaffold clean.sql after a successful raw run, if missing."""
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


def execute_layer(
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
    validator: Callable[..., dict[str, Any]] | None = None,
    **kwargs,
) -> dict[str, Any]:
    """Execute a layer + validation. Returns {'ok', 'validations', 'has_warnings'}."""
    layer_validations: dict[str, dict[str, Any]] = {}
    has_warnings = False

    layer_logger = bind_logger(base_logger, layer=layer_name)
    context.start_layer(layer_name)
    staged = prepare_staging(cfg.root, layer_name, cfg.dataset, year)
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

        if validator is None:
            summary = validate_layer(
                layer_name,
                cfg,
                year,
                layer_logger,
                sample_mode=sample_mode,
                layer_dir=staged.stage_dir,
                logical_dir=staged.final_dir,
            )
        else:
            summary = validator(
                cfg,
                year,
                layer_logger,
                sample_mode=sample_mode,
                layer_dir=staged.stage_dir,
                logical_dir=staged.final_dir,
            )
        context.set_validation(layer_name, summary)
        layer_validations[layer_name] = summary

        gate_ok = apply_validation_gate(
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

        return {"ok": gate_ok, "validations": layer_validations, "has_warnings": has_warnings}
    except Exception as exc:
        discard_staging(staged)
        try:
            context.fail_layer(layer_name, str(exc))
        except Exception as persist_exc:
            base_logger.warning(
                "Persistenza fail_layer fallita (%s): %s",
                layer_name,
                persist_exc,
            )
        if fail_on_error:
            try:
                context.fail_run(str(exc))
            except Exception as persist_exc:
                base_logger.warning(
                    "Persistenza fail_run fallita (%s): %s",
                    layer_name,
                    persist_exc,
                )
            if isinstance(exc, ValidationGateError):
                exc.context = context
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


def validate_layer(
    layer_name: str,
    cfg,
    year: int,
    logger,
    *,
    sample_mode: bool = False,
    layer_dir=None,
    logical_dir=None,
    validate_raw_fn: Callable[..., dict[str, Any]] | None = None,
    validate_clean_fn: Callable[..., dict[str, Any]] | None = None,
    validate_mart_fn: Callable[..., dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Run validation on a completed layer. Returns validation summary dict."""
    runner = _validation_runner(
        layer_name,
        validate_raw_fn=validate_raw_fn,
        validate_clean_fn=validate_clean_fn,
        validate_mart_fn=validate_mart_fn,
    )
    return runner(
        cfg,
        year,
        logger,
        sample_mode=sample_mode,
        layer_dir=layer_dir,
        logical_dir=logical_dir,
    )


def apply_validation_gate(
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
    pipeline_run_id: str | None = None,
    run_raw_fn=None,
    run_clean_fn=None,
    run_mart_fn=None,
    validate_raw_fn: Callable[..., dict[str, Any]] | None = None,
    validate_clean_fn: Callable[..., dict[str, Any]] | None = None,
    validate_mart_fn: Callable[..., dict[str, Any]] | None = None,
    probe_fn: Callable[..., Any] | None = None,
    print_plan_fn: Callable[..., Any] | None = None,
    echo_fn: Callable[[str], None] | None = None,
) -> RunContext:
    if logger is None:
        logger = get_logger()
    run_raw_fn = run_raw_fn or run_raw
    run_clean_fn = run_clean_fn or run_clean
    run_mart_fn = run_mart_fn or run_mart
    echo = echo_fn or (lambda _message: None)

    fail_on_error = bool(cfg.validation.fail_on_error)
    validation_mode = cfg.validation.mode
    planned = validate_execution_plan(cfg, step)
    layers_to_run = layers_from_start(planned, start_from_layer)

    context = RunContext(
        cfg.dataset,
        year,
        root=cfg.root,
        smoke=smoke,
        pipeline_run_id=pipeline_run_id,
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

    if step == "probe":
        if dry_run:
            context.mark_dry_run()
        else:
            try:
                if probe_fn is None:
                    raise ValueError("probe_fn richiesto per step='probe'")
                probe_fn(cfg, year, base_logger)
            except BaseException as exc:
                message = str(exc).strip() or type(exc).__name__
                try:
                    if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                        context.abort_run(message)
                    else:
                        context.fail_run(message)
                except Exception as persist_exc:
                    base_logger.warning(
                        "Persistenza stato finale probe fallita: %s",
                        persist_exc,
                    )
                try:
                    exc.context = context  # type: ignore[attr-defined]
                except Exception:
                    pass
                raise
            context.complete_run()
        return context

    if dry_run:
        if print_plan_fn is not None:
            print_plan_fn(cfg, year, layers_to_run, context, fail_on_error)
        try:
            validate_sql_dry_run(cfg, year=year, layers=layers_to_run, dry_run=dry_run)
        except Exception as exc:
            try:
                context.fail_run(str(exc))
            except Exception as persist_exc:
                base_logger.warning(
                    "Persistenza stato finale dry-run fallita: %s",
                    persist_exc,
                )
            raise
        context.mark_dry_run()
        if any(layer in {"clean", "mart"} for layer in layers_to_run):
            echo("sql_validation: OK")
            echo("")
        return context

    base_logger.debug("RUN -> step=%s dataset=%s year=%s", step, cfg.dataset, year)
    run_has_validation_warnings = False
    sample_mode = sample_rows is not None or sample_bytes is not None

    validations: dict[str, dict[str, Any]] = {}
    _run_error: BaseException | None = None
    source_id = cfg.source_id

    validators = {
        "raw": _validation_runner(
            "raw",
            validate_raw_fn=validate_raw_fn,
            validate_clean_fn=validate_clean_fn,
            validate_mart_fn=validate_mart_fn,
        ),
        "clean": _validation_runner(
            "clean",
            validate_raw_fn=validate_raw_fn,
            validate_clean_fn=validate_clean_fn,
            validate_mart_fn=validate_mart_fn,
        ),
        "mart": _validation_runner(
            "mart",
            validate_raw_fn=validate_raw_fn,
            validate_clean_fn=validate_clean_fn,
            validate_mart_fn=validate_mart_fn,
        ),
    }

    def _call_validator(
        layer_name,
        cfg_arg,
        year_arg,
        logger_arg,
        *,
        sample_mode_arg,
        layer_dir=None,
        logical_dir=None,
    ):
        return validators[layer_name](
            cfg_arg,
            year_arg,
            logger_arg,
            sample_mode=sample_mode_arg,
            layer_dir=layer_dir,
            logical_dir=logical_dir,
        )

    try:
        if "raw" in layers_to_run:
            result = execute_layer(
                "raw",
                run_raw_fn,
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
                memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
                validator=lambda c, y, lg, sample_mode=False, layer_dir=None, logical_dir=None: (
                    _call_validator(
                        "raw",
                        c,
                        y,
                        lg,
                        sample_mode_arg=sample_mode,
                        layer_dir=layer_dir,
                        logical_dir=logical_dir,
                    )
                ),
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
            if result["ok"]:
                scaffold_clean_after_raw(cfg, year, base_logger)
            else:
                layers_to_run = []

        sampling_active = smoke or sample_rows is not None or sample_bytes is not None

        if "clean" in layers_to_run and not cfg.is_mart_only:
            raw_sources = ensure_dict(cfg.raw).get("sources", [])
            result = execute_layer(
                "clean",
                run_clean_fn,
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
                validator=lambda c, y, lg, sample_mode=False, layer_dir=None, logical_dir=None: (
                    _call_validator(
                        "clean",
                        c,
                        y,
                        lg,
                        sample_mode_arg=sample_mode,
                        layer_dir=layer_dir,
                        logical_dir=logical_dir,
                    )
                ),
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
            if not result["ok"]:
                layers_to_run = [layer for layer in layers_to_run if layer != "mart"]

        if "mart" in layers_to_run and cfg.has_single_year_mart:
            result = execute_layer(
                "mart",
                run_mart_fn,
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
                memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
                run_id=context.run_id,
                validator=lambda c, y, lg, sample_mode=False, layer_dir=None, logical_dir=None: (
                    _call_validator(
                        "mart",
                        c,
                        y,
                        lg,
                        sample_mode_arg=sample_mode,
                        layer_dir=layer_dir,
                        logical_dir=logical_dir,
                    )
                ),
            )
            validations.update(result["validations"])
            run_has_validation_warnings = run_has_validation_warnings or result["has_warnings"]
        elif "mart" in layers_to_run and cfg.has_multi_year_mart:
            skip_mart_validation(cfg, year, context, validations)
    except BaseException as exc:
        _run_error = exc
        validations.update(context.validations)
        message = str(exc).strip() or type(exc).__name__
        try:
            if isinstance(exc, (KeyboardInterrupt, SystemExit)):
                context.abort_run(message)
            elif context.status == "RUNNING":
                context.fail_run(message)
        except Exception as persist_exc:
            base_logger.warning(
                "Persistenza stato finale child fallita: %s",
                persist_exc,
            )
        try:
            exc.context = context  # type: ignore[attr-defined]
        except Exception:
            pass

    if _run_error is None:
        context.complete_run(success_with_warnings=run_has_validation_warnings)
        return context
    raise _run_error from None


def skip_mart_validation(cfg, year: int, context, validations: dict) -> None:
    """Registra una validazione mart 'skippata' quando tutte le tabelle sono
    multi-year (issue #445).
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


def maybe_run_multi_year_mart(
    cfg,
    selected_years: list[int],
    *,
    dry_run: bool = False,
    logger=None,
    sampling_active: bool = False,
    pipeline_ctx: PipelineRunContext | None = None,
    echo_fn: Callable[[str], None] | None = None,
) -> None:
    """Run multi-year MART tables if any table has explicit ``years``."""
    if not cfg.has_multi_year_mart:
        return
    if logger is None:
        logger = get_logger()
    echo = echo_fn or (lambda _message: None)

    fail_on_error = bool(cfg.validation.fail_on_error)

    if dry_run:
        echo("  multi-year mart tables detected")
        multi_year_dir = layer_dataset_dir(cfg.root, "mart", cfg.dataset)
        echo(f"  output_dir: {multi_year_dir}")
        if pipeline_ctx is not None:
            pipeline_ctx.record_stage(
                "mart_multi_year",
                execution="NOT_RUN",
                validation="NOT_RUN",
                publication="NOT_PUBLISHED",
            )
        return

    logger.info(
        "MART multi-year | dataset=%s years=%s",
        cfg.dataset,
        ",".join(str(y) for y in selected_years),
    )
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
            memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
        )
    except ValidationGateError:
        raise
    except Exception as exc:
        if pipeline_ctx is not None:
            try:
                pipeline_ctx.record_stage(
                    "mart_multi_year",
                    execution="FAILED",
                    validation="NOT_RUN",
                    publication="NOT_PUBLISHED",
                    error=str(exc),
                )
            except Exception as persist_exc:
                logger.warning(
                    "Persistenza stage mart_multi_year fallita: %s",
                    persist_exc,
                )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART failed: {exc}") from exc
        logger.warning("Multi-year MART failed (non-fatal): %s", exc)
        return

    if not (result or {}).get("validation_passed", True):
        errors = (result or {}).get("validation_errors") or ["multi-year mart validation failed"]
        if pipeline_ctx is not None:
            try:
                pipeline_ctx.record_stage(
                    "mart_multi_year",
                    execution="SUCCESS",
                    validation="FAILED",
                    publication="NOT_PUBLISHED",
                    error="; ".join(str(e) for e in errors),
                )
            except Exception as persist_exc:
                logger.warning(
                    "Persistenza stage mart_multi_year fallita: %s",
                    persist_exc,
                )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART validation failed: {errors}")
        logger.warning("Multi-year MART validation failed (non-fatal): %s", errors)
    elif pipeline_ctx is not None:
        pipeline_ctx.record_stage(
            "mart_multi_year",
            execution="SUCCESS",
            validation="PASSED",
            publication="PUBLISHED",
        )


def execute_step_with_pipeline(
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
    run_year_fn: Callable[..., Any],
    maybe_multi_year_fn: Callable[..., Any],
) -> None:
    """Esegue run_year (+ multi-year MART) registrando il PipelineRun padre."""
    try:
        for year in selected_years:
            try:
                ctx = run_year_fn(
                    cfg,
                    year,
                    step=step,
                    dry_run=dry_run,
                    logger=logger,
                    sample_rows=sample_rows,
                    sample_bytes=sample_bytes,
                    smoke=smoke,
                    pipeline_run_id=pipeline.pipeline_run_id,
                )
            except Exception as exc:
                failed_ctx = getattr(exc, "context", None)
                try:
                    if failed_ctx is not None:
                        record_year_run_in_pipeline(
                            pipeline,
                            root=cfg.root,
                            year=year,
                            run_context=failed_ctx,
                            dry_run=dry_run,
                        )
                    else:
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
                raise
            record_year_run_in_pipeline(
                pipeline, root=cfg.root, year=year, run_context=ctx, dry_run=dry_run
            )

        if step in ("all", "mart"):
            maybe_multi_year_fn(
                cfg,
                selected_years,
                dry_run=dry_run,
                logger=logger,
                sampling_active=sampling_active,
                pipeline_ctx=pipeline,
            )

        if dry_run:
            pipeline.mark_dry_run()
        else:
            pipeline.finish()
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
                        dry_run=dry_run,
                    )
                except Exception as persist_exc:
                    logger.warning(
                        "Persistenza esito anno fallita (%s): %s",
                        failed_year,
                        persist_exc,
                    )
        finalize_pipeline_on_error(pipeline, exc)
        raise
