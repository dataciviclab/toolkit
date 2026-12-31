from __future__ import annotations

import functools
import inspect
import json
from collections.abc import Callable
from typing import Any, NamedTuple

import duckdb
import typer

from toolkit.core.config import ensure_dict, load_config
from toolkit.core.exceptions import RunContextError, ValidationGateError
from toolkit.core.logging import get_logger
from toolkit.core.publication import PublicationIntegrityError

__all__ = [
    "cli_guard",
    "echo_json",
    "emit_cli_error",
    "ensure_dict",
    "load_cfg_and_logger",
    "resolve_run_context",
]

_EXPECTED_CLI_ERRORS = (
    FileNotFoundError,
    OSError,
    ValueError,
    TypeError,
    PublicationIntegrityError,
    ValidationGateError,
    RunContextError,
    duckdb.Error,
)


def emit_cli_error(exc: BaseException, *, json_output: bool) -> None:
    """Formato unico errori CLI: JSON pulito con --json, messaggio senza traceback."""
    message = str(exc).strip() or type(exc).__name__
    if json_output:
        echo_json({"error": message, "error_type": type(exc).__name__})
    else:
        typer.echo(f"error: {message}", err=True)


def cli_guard(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Decorator per comandi Typer: errori attesi → JSON o messaggio pulito."""
    signature = inspect.signature(fn)

    def _json_output_requested(args: tuple[Any, ...], kwargs: dict[str, Any]) -> bool:
        try:
            bound = signature.bind_partial(*args, **kwargs)
            bound.apply_defaults()
            return bool(bound.arguments.get("json_output", bound.arguments.get("as_json", False)))
        except Exception:
            return bool(kwargs.get("json_output", kwargs.get("as_json", False)))

    @functools.wraps(fn)
    def _wrapped(*args: Any, **kwargs: Any) -> Any:
        try:
            return fn(*args, **kwargs)
        except typer.Exit:
            raise
        except typer.BadParameter as exc:
            if _json_output_requested(args, kwargs):
                emit_cli_error(exc, json_output=True)
                raise typer.Exit(code=2) from exc
            raise
        except _EXPECTED_CLI_ERRORS as exc:
            emit_cli_error(exc, json_output=_json_output_requested(args, kwargs))
            raise typer.Exit(code=1) from exc

    return _wrapped


def echo_json(data: Any, *, compact: bool = False) -> None:
    """Dump JSON to stdout via typer."""
    if compact:
        typer.echo(json.dumps(data, ensure_ascii=False, default=str))
    else:
        typer.echo(json.dumps(data, indent=2, ensure_ascii=False, default=str))


def load_cfg_and_logger(
    config_path: str | None = None,
    *,
    verbose: bool = False,
    quiet: bool = False,
    root_override: str | None = None,
):
    cfg = load_config(config_path, root_override=root_override)
    if verbose and quiet:
        raise ValueError("verbose and quiet cannot both be true")

    level: str | int = "INFO"
    if verbose:
        level = "DEBUG"
    elif quiet:
        level = "WARNING"

    logger = get_logger(level=level)
    return cfg, logger


class RunContextParams(NamedTuple):
    """Resolved parameters for a pipeline run."""

    cfg: Any
    logger: Any
    sample_rows: int | None
    sample_bytes: int | None
    sampling_active: bool
    dry_run: bool


def resolve_run_context(
    config: str | None,
    *,
    smoke: bool = False,
    sample_rows: int | None = None,
    sample_bytes: int | None = None,
    root: str | None = None,
    dry_run: bool = False,
) -> RunContextParams:
    """Resolve effective sampling params, root override, and load config + logger.

    Shared by CLI subcommands (``_make_step_cmd``) and pipeline orchestrator
    (``_run_pipeline``) to avoid duplicating smoke→defaults and root→smoke logic.
    """
    dry_flag = dry_run if isinstance(dry_run, bool) else False
    sample_rows_final = 1000 if smoke else sample_rows
    sample_bytes_final = 1048576 if smoke else sample_bytes
    sampling_active = sample_rows_final is not None or sample_bytes_final is not None

    root_override_final = root
    if sampling_active and not root and config is not None:
        _cfg0, _ = load_cfg_and_logger(config)
        root_override_final = str(_cfg0.root / "smoke")

    cfg, logger = load_cfg_and_logger(
        config,
        root_override=root_override_final,
    )

    return RunContextParams(
        cfg=cfg,
        logger=logger,
        sample_rows=sample_rows_final,
        sample_bytes=sample_bytes_final,
        sampling_active=sampling_active,
        dry_run=dry_flag,
    )
