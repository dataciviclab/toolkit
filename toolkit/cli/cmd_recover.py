"""``toolkit recover`` — ispezione e recovery esplicita dei record RUNNING."""

from __future__ import annotations

import typer

from toolkit.cli.common import echo_json, load_cfg_and_logger
from toolkit.core.recovery import (
    RECOVERY_STATUSES,
    RecoveryError,
    list_running_records,
    recover_pipeline_run,
    recover_year_run,
)


def _print_report(dataset: str, records: list[dict]) -> None:
    if not records:
        typer.echo(f"Nessun record RUNNING per {dataset}.")
        return
    typer.echo(f"Record RUNNING per {dataset}: {len(records)}")
    typer.echo(
        "Nessuna chiusura automatica: usare --run-id/--pipeline-run-id con --apply "
        "per una recovery esplicita."
    )
    typer.echo("")
    for item in records:
        legacy = " legacy/indeterminato" if item.get("legacy") else ""
        year = f"/{item.get('year')}" if item.get("year") is not None else ""
        typer.echo(
            f"  {item.get('kind'):12} {item.get('id')}  {dataset}{year}  "
            f"started={item.get('started_at')}{legacy}  ({item.get('classification')})"
        )


def _print_result(result: dict) -> None:
    if result.get("applied"):
        state = "chiuso"
    elif result.get("would_change"):
        state = "dry-run (nessuna modifica; aggiungere --apply)"
    else:
        state = "nessuna modifica"
    typer.echo(f"{result.get('kind')} {result.get('id')}: {state}")
    typer.echo(f"  status: {result.get('previous_status')} -> {result.get('status')}")
    if result.get("reason"):
        typer.echo(f"  reason: {result.get('reason')}")
    for warning in result.get("warnings") or []:
        typer.echo(f"  warning: {warning}")


def recover(
    config: str | None = typer.Option(None, "--config", "-c", help="Path o slug dataset.yml"),
    year: int | None = typer.Option(None, "--year", "-y", help="Anno del run annuale"),
    run_id: str | None = typer.Option(None, "--run-id", help="Run annuale RUNNING da recuperare"),
    pipeline_run_id: str | None = typer.Option(
        None, "--pipeline-run-id", help="PipelineRun RUNNING da recuperare"
    ),
    status: str = typer.Option(
        "ABORTED",
        "--status",
        help=f"Stato finale della recovery: {', '.join(RECOVERY_STATUSES)}",
    ),
    reason: str | None = typer.Option(None, "--reason", help="Motivo della recovery esplicita"),
    apply: bool = typer.Option(
        False, "--apply", help="Scrive la chiusura; senza questo flag è solo dry-run"
    ),
    allow_legacy: bool = typer.Option(
        False,
        "--allow-legacy",
        help="Consenti la chiusura esplicita di record legacy/indeterminati",
    ),
    json_output: bool = typer.Option(False, "--json", help="Output JSON"),
):
    """Elenca i record RUNNING e chiude esplicitamente un singolo run.

    Senza ``--run-id`` né ``--pipeline-run-id`` mostra solo il report (read-only).
    La chiusura richiede ``--apply`` e un record preciso; i record legacy
    richiedono anche ``--allow-legacy``.
    """
    if run_id and pipeline_run_id:
        raise typer.BadParameter("Specificare solo uno tra --run-id e --pipeline-run-id")

    try:
        cfg, _logger = load_cfg_and_logger(config, quiet=json_output)
    except (FileNotFoundError, ValueError) as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc

    if not run_id and not pipeline_run_id:
        records = list_running_records(cfg.root, cfg.dataset)
        report = {
            "dataset": cfg.dataset,
            "root": str(cfg.root),
            "count": len(records),
            "running": records,
            "policy": {
                "auto_close": False,
                "note": "nessuna chiusura automatica; richiedere run_id e --apply",
            },
        }
        if json_output:
            echo_json(report)
        else:
            _print_report(cfg.dataset, records)
        return

    try:
        if run_id:
            result = recover_year_run(
                cfg.root,
                cfg.dataset,
                run_id,
                year=year,
                status=status,
                reason=reason,
                apply=apply,
                allow_legacy=allow_legacy,
            )
        else:
            assert pipeline_run_id is not None
            result = recover_pipeline_run(
                cfg.root,
                cfg.dataset,
                pipeline_run_id,
                status=status,
                reason=reason,
                apply=apply,
                allow_legacy=allow_legacy,
            )
    except RecoveryError as exc:
        typer.echo(str(exc), err=True)
        raise typer.Exit(code=1) from exc

    if json_output:
        echo_json(result)
    else:
        _print_result(result)


def register(app: typer.Typer) -> None:
    """Register ``toolkit recover`` command."""
    app.command("recover")(recover)
