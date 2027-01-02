"""Kernel unico di composizione: config check, prerequisiti, anni, MART, readiness."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

from toolkit.clean.run import run_clean
from toolkit.clean.validate import run_clean_validation
from toolkit.core.config import ensure_dict, load_config
from toolkit.core.dataset_loader import format_issues, issue_message
from toolkit.core.exceptions import RunContextError, ValidationGateError
from toolkit.core.logging import bind_logger, get_logger
from toolkit.core.paths import layer_dataset_dir
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    record_year_run_in_pipeline,
)
from toolkit.core.publication import discard_staging, prepare_staging, publish_staged
from toolkit.core.redaction import redact_exception, redact_text, safe_error_text
from toolkit.core.run_context import RunContext
from toolkit.domain.common import layers_from_start, validate_execution_plan
from toolkit.domain.preflight import check_step_prerequisites, run_probe
from toolkit.domain.sql_validation import validate_sql_dry_run
from toolkit.domain.support import ensure_external_supports, resolve_and_run_support
from toolkit.mart.run import run_mart, run_mart_multi_year
from toolkit.mart.validate import run_mart_validation, skip_mart_validation
from toolkit.raw.run import run_raw
from toolkit.raw.validate import run_raw_validation
from toolkit.scaffold.clean import scaffold_clean_after_raw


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


def _finish_pipeline(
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


def _config_check_stage(
    pipeline: PipelineRunContext,
    cfg,
    logger,
    config,
    results: dict[str, Any],
    *,
    log_error: bool,
    config_report: dict[str, Any] | None = None,
) -> tuple[bool, str | None]:
    if config_report is None:
        from toolkit.domain.preflight import run_config_check

        config_report = run_config_check(cfg, config)
    results["config_check"] = config_report
    for warn in config_report.get("warnings", []):
        logger.warning("Config: %s", issue_message(warn))
    if not config_report.get("ok", False):
        if log_error:
            logger.error("Config validation failed — aborting")
        errors = config_report.get("errors", [])
        errors_text = format_issues(errors) or "config failed"
        pipeline.record_stage(
            "config_check",
            execution="SUCCESS",
            validation="FAILED",
            publication="NOT_APPLICABLE",
            error=errors_text,
            validation_summary={"passed": False, "errors_count": len(errors) or 1},
        )
        pipeline.finish(status="FAILED", error=errors_text)
        results["status"] = "failed"
        results["error"] = errors_text
        return False, errors_text
    pipeline.record_stage(
        "config_check",
        execution="SUCCESS",
        validation="PASSED",
        publication="NOT_APPLICABLE",
    )
    return True, None


def _invalid_config_result(
    config: str | None,
    logger,
    *,
    root: Any,
    config_report: dict[str, Any],
    step: str,
    smoke: bool,
) -> dict[str, Any]:
    dataset_name = config_report.get("slug") or "?"
    results: dict[str, Any] = {
        "config": config,
        "dataset_name": dataset_name,
        "years": [],
        "steps": {},
        "status": "failed",
        "config_check": config_report,
    }
    if root is None:
        errors_text = format_issues(config_report.get("errors")) or "config failed"
        results["error"] = errors_text
        return results
    pipeline = PipelineRunContext(dataset_name, root=root, steps=[step], smoke=smoke)
    results["pipeline_run_id"] = pipeline.pipeline_run_id
    _config_check_stage(
        pipeline,
        None,
        logger,
        config,
        results,
        log_error=True,
        config_report=config_report,
    )
    return results


def _finalize_result(
    pipeline: PipelineRunContext,
    results: dict[str, Any],
    *,
    dry_run: bool,
    error: str | None,
) -> None:
    if dry_run:
        pipeline.mark_dry_run()
    elif results["status"] != "passed":
        pipeline.finish(status="FAILED", error=error)
    else:
        final_record = pipeline.finish(error=error)
        if final_record.get("status") in {"FAILED", "ABORTED"}:
            results["status"] = "failed"
            if error:
                results.setdefault("error", error)


def _validation_runner(layer_name: str):
    if layer_name == "raw":
        return lambda cfg, year, logger: run_raw_validation(cfg.root, cfg.dataset, year, logger)
    if layer_name == "clean":
        return run_clean_validation
    if layer_name == "mart":
        return run_mart_validation
    raise ValueError(f"Unsupported validation layer: {layer_name}")


def apply_validation_gate(
    summary: dict[str, Any],
    *,
    layer_name: str,
    validation_mode: str,
    fail_on_error: bool,
    logger,
) -> bool:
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
            "VALIDATION %s (%s) — warn_only mode, continuing", layer_name.upper(), message
        )
    return False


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
    **kwargs,
) -> dict[str, Any]:
    layer_validations: dict[str, dict[str, Any]] = {}
    has_warnings = False
    layer_logger = bind_logger(base_logger, layer=layer_name)
    context.start_layer(layer_name)
    staged = prepare_staging(
        cfg.root, layer_name, cfg.dataset, year, stage_id=getattr(context, "run_id", None)
    )
    try:
        metrics = layer_fn(
            *args, logger=layer_logger, stage_dir=staged.stage_dir, publish=False, **kwargs
        )
        context.complete_layer(layer_name)
        if isinstance(metrics, dict):
            context.set_layer_metrics(layer_name, **metrics)
        if layer_name == "raw":
            summary = run_raw_validation(
                cfg.root, cfg.dataset, year, layer_logger, layer_dir=staged.stage_dir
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
        gate_ok = apply_validation_gate(
            summary,
            layer_name=layer_name,
            validation_mode=validation_mode,
            fail_on_error=fail_on_error,
            logger=layer_logger,
        )
        if gate_ok:
            publish_staged(staged, cleanup_stale_parquet=(layer_name == "mart"), logger=base_logger)
        else:
            discard_staging(staged)
            has_warnings = True
        return {"ok": True, "validations": layer_validations, "has_warnings": has_warnings}
    except Exception as exc:
        discard_staging(staged)
        safe_exc = redact_exception(exc)
        error_text = safe_error_text(safe_exc)
        context.fail_layer(layer_name, error_text)
        if fail_on_error:
            context.fail_run(error_text)
            if isinstance(safe_exc, ValidationGateError):
                raise safe_exc from None
            raise RunContextError(error_text, context) from None
        has_warnings = True
        base_logger.warning(
            "SKIP %s layer for %s (%s) — source unreachable? %s",
            layer_name,
            cfg.dataset,
            year,
            error_text,
        )
        return {"ok": False, "validations": layer_validations, "has_warnings": has_warnings}


def validate_layer(
    layer_name: str,
    cfg,
    year: int,
    logger,
    *,
    sample_mode: bool = False,
) -> dict[str, Any]:
    kwargs = {"sample_mode": sample_mode} if layer_name in ("clean", "mart") else {}
    return _validation_runner(layer_name)(cfg, year, logger, **kwargs)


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
    echo: Callable[[str], None] | None = None,
    print_plan: Callable[..., None] | None = None,
) -> RunContext:
    if logger is None:
        logger = get_logger()
    echo_fn = echo or print
    fail_on_error = bool(cfg.validation.fail_on_error)
    validation_mode = cfg.validation.mode
    planned = validate_execution_plan(cfg, step)
    layers_to_run = layers_from_start(planned, start_from_layer)
    pid = getattr(pipeline, "pipeline_run_id", None) or pipeline_run_id
    context = RunContext(cfg.dataset, year, root=cfg.root, smoke=smoke, pipeline_run_id=pid)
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

    def record(dry: bool | None = None) -> None:
        _record_year_child(
            pipeline,
            cfg=cfg,
            year=year,
            context=context,
            logger=logger,
            dry_run=dry_run if dry is None else dry,
        )

    def close_failed(exc: BaseException, dry: bool) -> None:
        message = safe_error_text(exc)
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            context.abort_run(message)
        else:
            context.fail_run(message)
        record(dry)

    base_logger = bind_logger(logger, dataset=cfg.dataset, year=year, run_id=context.run_id)
    log_ctx = (
        f"RUN context | dataset={cfg.dataset}"
        f"{f' source_id={cfg.source_id}' if cfg.source_id else ''}"
        f" year={year} base_dir={cfg.base_dir}"
        f" effective_root={cfg.root}"
        f" root_source={cfg.root_source}"
    )
    base_logger.debug(log_ctx)

    if step == "probe":
        try:
            if dry_run:
                context.set_layers_status(all_layers, "NOT_RUN")
                context.mark_dry_run()
            else:
                run_probe(cfg, year, base_logger)
                context.set_layers_status(all_layers, "NOT_RUN")
                context.complete_run()
        except BaseException as exc:
            context.set_layers_status(all_layers, "NOT_RUN")
            close_failed(exc, dry_run)
            raise
        record()
        return context

    if dry_run:
        try:
            context.set_layers_status(all_layers, "NOT_RUN")
            context.mark_dry_run()
            if print_plan is not None:
                print_plan(cfg, year, layers_to_run, context, fail_on_error)
            validate_sql_dry_run(cfg, year=year, layers=layers_to_run, dry_run=dry_run)
        except BaseException as exc:
            context.set_layers_status(all_layers, "NOT_RUN")
            close_failed(exc, True)
            raise
        if any(layer in {"clean", "mart"} for layer in layers_to_run):
            echo_fn("sql_validation: OK")
            echo_fn("")
        record(True)
        return context

    base_logger.debug("RUN -> step=%s dataset=%s year=%s", step, cfg.dataset, year)
    run_has_warnings = False
    sample_mode = sample_rows is not None or sample_bytes is not None
    validations: dict[str, dict[str, Any]] = {}
    _run_error: Exception | None = None
    source_id = cfg.source_id
    sampling_active = smoke or sample_rows is not None or sample_bytes is not None

    try:
        if "raw" in layers_to_run:
            result = execute_layer(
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
            run_has_warnings = run_has_warnings or result["has_warnings"]
            if result["ok"]:
                scaffold_clean_after_raw(cfg, year, base_logger)
            else:
                layers_to_run = []

        if "clean" in layers_to_run and not cfg.is_mart_only:
            result = execute_layer(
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
                raw_sources=ensure_dict(cfg.raw).get("sources", []),
                raw_enabled=cfg.raw.enabled,
                memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
                sample_mode=sample_mode,
                fail_on_error=fail_on_error,
                validation_mode=validation_mode,
                run_id=context.run_id,
            )
            validations.update(result["validations"])
            run_has_warnings = run_has_warnings or result["has_warnings"]
            if not result["ok"]:
                layers_to_run = [layer for layer in layers_to_run if layer != "mart"]

        if "mart" in layers_to_run and cfg.has_single_year_mart:
            result = execute_layer(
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
            run_has_warnings = run_has_warnings or result["has_warnings"]
        elif "mart" in layers_to_run and cfg.has_multi_year_mart:
            skip_mart_validation(cfg, year, context, validations)
            context.set_layers_status(["mart"], "NOT_RUN")
    except Exception as exc:
        safe_exc = redact_exception(exc)
        _run_error = safe_exc
        validations.update(context.validations)
        if context.status == "RUNNING":
            context.fail_run(safe_error_text(safe_exc))
    except BaseException as exc:
        active = [
            layer
            for layer in requested_layers
            if context.layers[layer]["status"] == "PENDING"
            and context.layers[layer].get("started_at") is not None
        ]
        message = safe_error_text(exc)
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            context.set_layers_status(active, "ABORTED")
            context.set_layers_status(requested_layers, "SKIPPED")
            context.abort_run(message)
        else:
            context.set_layers_status(active, "SKIPPED")
            context.set_layers_status(requested_layers, "SKIPPED")
            context.fail_run(message)
        record()
        raise

    context.set_layers_status(requested_layers, "SKIPPED")
    context.complete_run(success_with_warnings=run_has_warnings)
    record()
    if _run_error is not None:
        if getattr(_run_error, "context", None) is None:
            try:
                setattr(_run_error, "context", context)
            except Exception:
                pass
        raise _run_error from None
    return context


def maybe_run_multi_year_mart(
    cfg,
    selected_years: list[int],
    *,
    dry_run: bool = False,
    logger=None,
    sampling_active: bool = False,
    pipeline: Any | None = None,
    echo: Callable[[str], None] | None = None,
) -> bool:
    if not cfg.has_multi_year_mart:
        return True
    if logger is None:
        logger = get_logger()
    echo_fn = echo or print
    fail_on_error = bool(cfg.validation.fail_on_error)
    if dry_run:
        echo_fn("  multi-year mart tables detected")
        echo_fn(f"  output_dir: {layer_dataset_dir(cfg.root, 'mart', cfg.dataset)}")
        _record_multi_stage(
            pipeline,
            logger,
            execution="NOT_RUN",
            validation="NOT_RUN",
            publication="NOT_APPLICABLE",
        )
        return True

    def stage(execution, validation, publication, **kw):
        _record_multi_stage(
            pipeline,
            logger,
            execution=execution,
            validation=validation,
            publication=publication,
            **kw,
        )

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
        safe_gate = redact_exception(exc)
        stage(
            "FAILED",
            "NOT_RUN",
            "NOT_PUBLISHED",
            failure_kind="blocking",
            error=safe_error_text(safe_gate),
        )
        raise safe_gate from None
    except Exception as exc:
        safe_exc = redact_exception(exc)
        error_text = safe_error_text(safe_exc)
        stage(
            "FAILED",
            "NOT_RUN",
            "NOT_PUBLISHED",
            failure_kind="blocking" if fail_on_error else "non_blocking",
            error=error_text,
        )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART failed: {error_text}") from None
        logger.warning("Multi-year MART failed (non-fatal): %s", error_text)
        return False

    if not (result or {}).get("validation_passed", True):
        errors = (result or {}).get("validation_errors") or ["multi-year mart validation failed"]
        error_text = "; ".join(redact_text(str(e)) for e in errors)
        stage(
            "SUCCESS",
            "FAILED",
            "NOT_PUBLISHED",
            failure_kind="blocking" if fail_on_error else "non_blocking",
            validation_summary={"passed": False, "errors_count": len(errors)},
            error=error_text,
        )
        if fail_on_error:
            raise ValidationGateError(f"Multi-year MART validation failed: {errors}")
        logger.warning("Multi-year MART validation failed (non-fatal): %s", errors)
        return False
    stage("SUCCESS", "PASSED", "PUBLISHED")
    return True


def _load_cfg_and_logger(config_path, *, root_override=None):
    cfg = load_config(str(config_path), root_override=root_override)
    return cfg, get_logger(level="INFO")


def _prereq_failed(
    pipeline: PipelineRunContext,
    results: dict[str, Any],
    issues: list[str],
    waivers: list[dict[str, Any]],
    *,
    record_stage: bool = False,
) -> dict[str, Any]:
    message = "; ".join(issues)
    if record_stage:
        pipeline.record_stage(
            "prerequisite",
            execution="FAILED",
            validation="NOT_RUN",
            publication="NOT_PUBLISHED",
            error=message,
        )
    pipeline.finish(status="FAILED", error=message)
    results["status"] = "failed"
    results["error"] = message
    results["prerequisites"] = {"ok": False, "errors": issues, "waived": waivers}
    return results


def execute_step(
    cfg,
    logger,
    selected_years: list[int],
    *,
    step: str,
    dry_run: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    smoke: bool = False,
    sampling_active: bool | None = None,
    refresh_support: bool = False,
    allow_legacy: bool = False,
    config_path: str | None = None,
    echo: Callable[[str], None] | None = None,
    print_plan: Callable[..., None] | None = None,
    config_report: dict[str, Any] | None = None,
    root: Any = None,
) -> dict[str, Any]:
    echo_fn = echo or print
    if cfg is None:
        return _invalid_config_result(
            config_path,
            logger,
            root=root,
            config_report=config_report or {"ok": False, "errors": [], "warnings": [], "slug": "?"},
            step=step,
            smoke=smoke,
        )
    validation_layers = validate_execution_plan(cfg, step)
    results: dict[str, Any] = {
        "config": config_path,
        "dataset_name": cfg.dataset,
        "years": selected_years,
        "steps": {},
        "status": "passed",
    }
    pipeline = PipelineRunContext(cfg.dataset, root=cfg.root, steps=[step], smoke=smoke)
    results["pipeline_run_id"] = pipeline.pipeline_run_id
    pipeline_error: str | None = None
    try:
        cfg_ok, _ = _config_check_stage(
            pipeline,
            cfg,
            logger,
            config_path,
            results,
            log_error=False,
            config_report=config_report,
        )
        if not cfg_ok:
            return results

        if step in ("clean", "mart"):
            if not dry_run:
                try:
                    ensure_external_supports(
                        cfg,
                        refresh=refresh_support,
                        smoke=smoke or bool(sampling_active),
                        logger=logger,
                    )
                except Exception as exc:
                    safe_exc = redact_exception(exc)
                    error_text = safe_error_text(safe_exc)
                    logger.error("Support external cache failed: %s", error_text)
                    return _prereq_failed(
                        pipeline, results, [f"support: {error_text}"], [], record_stage=True
                    )
            issues, waivers = check_step_prerequisites(
                cfg,
                selected_years,
                step=step,
                allow_legacy=allow_legacy,
                smoke=smoke or bool(sampling_active),
            )
            if issues:
                return _prereq_failed(pipeline, results, issues, waivers, record_stage=True)
            results["prerequisites"] = {"ok": True, "errors": [], "waived": waivers}
            for waiver in waivers:
                logger.warning(
                    "Prerequisito legacy ammesso: %s %s (%s)",
                    waiver["layer"],
                    waiver["year"],
                    waiver["reason"],
                )
            if waivers:
                pipeline.record_stage(
                    "prerequisite",
                    execution="SUCCESS",
                    validation="PASSED",
                    publication="NOT_APPLICABLE",
                    validation_summary={"waived": waivers},
                )

        for year in selected_years:
            results["steps"][str(year)] = {"run": "running", "validate": "running"}
            ctx = run_year(
                cfg,
                year,
                step=step,
                dry_run=dry_run,
                logger=logger,
                sample_rows=sample_rows,
                sample_bytes=sample_bytes,
                smoke=smoke,
                pipeline=pipeline,
                echo=echo_fn,
                print_plan=print_plan,
            )
            if ctx is not None:
                _record_year_child(
                    pipeline, cfg=cfg, year=year, context=ctx, logger=logger, dry_run=dry_run
                )
                if not dry_run:
                    required = tuple(validation_layers)
                    all_passed = all(
                        ctx.validations.get(layer, {}).get("passed", False) for layer in required
                    )
                    results["steps"][str(year)] = {
                        "run": "ok",
                        "validate": "passed" if all_passed else "failed",
                        "validations": ctx.validations,
                    }
                    if not all_passed and cfg.validation.fail_on_error:
                        results["status"] = "failed"
                        pipeline_error = pipeline_error or f"year {year} validation failed"
        if step in ("all", "mart"):
            multi_ok = maybe_run_multi_year_mart(
                cfg,
                selected_years,
                dry_run=dry_run,
                logger=logger,
                sampling_active=bool(sampling_active),
                pipeline=pipeline,
                echo=echo_fn,
            )
            if cfg.has_multi_year_mart and not dry_run:
                results["multi_year_mart"] = "failed" if multi_ok is False else "ok"
        _finalize_result(pipeline, results, dry_run=dry_run, error=pipeline_error)
        return results
    except BaseException as exc:
        finalize_pipeline_on_error(pipeline, exc)
        raise


def run_full(
    cfg,
    logger,
    selected_years: list[int],
    *,
    config: str | None = None,
    years_arg: str | None = None,
    step: str = "all",
    smoke: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    sampling_active: bool = False,
    root: str | None = None,
    dry_run: bool = False,
    refresh_support: bool = False,
    print_plan: Callable[..., None] | None = None,
    config_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if cfg is None:
        return _invalid_config_result(
            config,
            logger,
            root=root,
            config_report=config_report or {"ok": False, "errors": [], "warnings": [], "slug": "?"},
            step=step,
            smoke=smoke,
        )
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
        cfg_ok, _ = _config_check_stage(
            pipeline,
            cfg,
            logger,
            config,
            results,
            log_error=True,
            config_report=config_report,
        )
        if not cfg_ok:
            return results

        if not dry_run:
            from toolkit.domain.preflight import run_preflight_loaded

            preflight = run_preflight_loaded(
                cfg, results["config_check"], config_label=config, years_arg=years_arg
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

        support_status = resolve_and_run_support(
            cfg,
            logger=logger,
            dry_run=dry_run,
            smoke=smoke,
            sample_rows=sample_rows,
            sample_bytes=sample_bytes,
            sample_mode=sampling_active,
            refresh=refresh_support,
            run_year_fn=run_year,
            load_cfg_fn=_load_cfg_and_logger,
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

        candidate_blocked = results["status"] == "failed" and not dry_run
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
                        dry_run=dry_run,
                        logger=logger,
                        sample_rows=sample_rows,
                        sample_bytes=sample_bytes,
                        smoke=smoke,
                        pipeline=pipeline,
                        print_plan=print_plan,
                    )
                except Exception as exc:
                    safe_exc = redact_exception(exc)
                    error_text = safe_error_text(safe_exc)
                    logger.error("Run %s year=%s fallito: %s", run_step, year, error_text)
                    failed_ctx = getattr(safe_exc, "context", None)
                    if failed_ctx is not None:
                        _record_year_child(
                            pipeline,
                            cfg=cfg,
                            year=year,
                            context=failed_ctx,
                            logger=logger,
                            dry_run=dry_run,
                        )
                    failed_validations = (
                        failed_ctx.validations
                        if isinstance(safe_exc, RunContextError) and failed_ctx is not None
                        else {}
                    )
                    results["steps"][str(year)] = {
                        "run": "failed",
                        "validate": "failed",
                        "error": error_text,
                        "validations": failed_validations,
                    }
                    results["status"] = "failed"
                    pipeline_error = pipeline_error or error_text
                    break
                if ctx is not None:
                    _record_year_child(
                        pipeline, cfg=cfg, year=year, context=ctx, logger=logger, dry_run=dry_run
                    )
                if not dry_run:
                    required_layers: tuple[str, ...]
                    required_map = {"raw": ("raw",), "clean": ("clean",), "mart": ("mart",)}
                    if run_step in required_map:
                        required_layers = required_map[run_step]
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
                and not dry_run
                and step in ("all", "mart")
                and cfg.has_multi_year_mart
            ):
                try:
                    multi_ok = maybe_run_multi_year_mart(
                        cfg,
                        selected_years,
                        dry_run=False,
                        logger=logger,
                        sampling_active=sampling_active,
                        pipeline=pipeline,
                    )
                    results["multi_year_mart"] = "failed" if multi_ok is False else "ok"
                except Exception as exc:
                    safe_exc = redact_exception(exc)
                    error_text = safe_error_text(safe_exc)
                    results["multi_year_mart"] = f"failed: {error_text}"
                    pipeline_error = pipeline_error or error_text
                    if fail_on_error_flag:
                        results["status"] = "failed"

            if not dry_run:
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

        _finalize_result(pipeline, results, dry_run=dry_run, error=pipeline_error)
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
                        dry_run=dry_run,
                    )
                except Exception as persist_exc:
                    logger.warning(
                        "Persistenza esito anno fallita (%s): %s", failed_year, persist_exc
                    )
        finalize_pipeline_on_error(pipeline, exc)
        raise


def run_preflight(
    config: str | Path | None = None,
    *,
    years_arg: str | None = None,
    sql_check: bool = False,
    sql_only: bool = False,
) -> dict[str, Any]:
    from toolkit.domain.preflight import run_preflight as _run_preflight

    return _run_preflight(config, years_arg=years_arg, sql_check=sql_check, sql_only=sql_only)
