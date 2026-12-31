"""inspect runs — cronologia ed elenco dei run di un dataset."""

from __future__ import annotations

import typer

from toolkit.core.config import load_config
from toolkit.core.pipeline_run import (
    list_pipeline_runs,
    read_pipeline_run,
)
from toolkit.core.run_records import get_run_dir, read_run_record


def _print_pipeline_run(record: dict) -> None:
    typer.echo(f"pipeline_run_id: {record.get('pipeline_run_id')}")
    typer.echo(f"status:          {record.get('status')}")
    typer.echo(f"dataset:         {record.get('dataset')}")
    typer.echo(f"started:         {record.get('started_at')}")
    typer.echo(f"completed:       {record.get('finished_at')}")
    if record.get("error"):
        typer.echo(f"error:           {record.get('error')}")
    children = record.get("children") or []
    if children:
        typer.echo("")
        typer.echo("children:")
        for child in children:
            if child.get("kind") == "support_pipeline":
                typer.echo(
                    f"  support {child.get('dataset')}: {child.get('status')} "
                    f"({child.get('pipeline_run_id')})"
                )
            else:
                typer.echo(
                    f"  year {child.get('year')}: {child.get('status')} ({child.get('run_id')})"
                )
    stages = record.get("stages") or []
    if stages:
        typer.echo("")
        typer.echo("stages:")
        for stage in stages:
            typer.echo(
                f"  {stage.get('name')}: execution={stage.get('execution')} "
                f"validation={stage.get('validation')} publication={stage.get('publication')}"
            )


def runs(
    config: str | None = typer.Option(None, "--config", "-c", help="Path or slug to dataset.yml"),
    year: int | None = typer.Option(None, "--year", "-y", help="Dataset year (default: first)"),
    run_id: str | None = typer.Option(None, "--run-id", help="Specific run id"),
    pipeline_run_id: str | None = typer.Option(
        None, "--pipeline-run-id", help="Specific PipelineRun id"
    ),
    limit: int = typer.Option(10, "--limit", help="Max runs da elencare"),
    json_output: bool = typer.Option(False, "--json", help="Output JSON"),
):
    """Mostra cronologia run e dettagli di un run specifico.

    Esempi:
        toolkit inspect runs -c dataset.yml                    # elenca ultimi run
        toolkit inspect runs -c dataset.yml --run-id <id>      # dettaglio specifico
        toolkit inspect runs -c dataset.yml --pipeline-run-id <id>
    """
    if run_id and pipeline_run_id:
        raise typer.BadParameter("Specificare solo uno tra --run-id e --pipeline-run-id")

    cfg = load_config(config)
    if pipeline_run_id:
        try:
            record = read_pipeline_run(cfg.root, cfg.dataset, pipeline_run_id)
        except FileNotFoundError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc
        if json_output:
            from toolkit.cli.common import echo_json

            echo_json(record)
        else:
            _print_pipeline_run(record)
        return

    yr = year if year is not None else (cfg.years[0] if cfg.years else None)
    if yr is None:
        raise typer.BadParameter(f"No years configured in {config}")

    run_dir = get_run_dir(cfg.root, cfg.dataset, yr)

    # Show specific run
    if run_id:
        try:
            record = read_run_record(run_dir, run_id)
        except FileNotFoundError as exc:
            typer.echo(str(exc), err=True)
            raise typer.Exit(code=1) from exc

        if json_output:
            from toolkit.cli.common import echo_json

            echo_json(record)
        else:
            layers_info = record.get("layers", {})
            typer.echo(f"run_id:    {record.get('run_id')}")
            typer.echo(f"status:    {record.get('status')}")
            typer.echo(f"dataset:   {record.get('dataset')}")
            typer.echo(f"year:      {record.get('year')}")
            typer.echo(f"started:   {record.get('started_at')}")
            typer.echo(f"completed: {record.get('completed_at')}")
            if record.get("error"):
                typer.echo(f"error:     {record.get('error')}")
            typer.echo("")
            typer.echo("layers:")
            for lname in ("raw", "clean", "mart"):
                li = layers_info.get(lname, {})
                status = li.get("status", "PENDING")
                typer.echo(f"  {lname}: {status}")
        return

    # List recent runs (YearRun e PipelineRun sono due viste dello stesso dataset)
    run_files = sorted(run_dir.glob("*.json"), reverse=True)[:limit] if run_dir.exists() else []
    records = []
    for f in run_files:
        rid = f.stem
        try:
            rec = read_run_record(run_dir, rid)
            records.append(rec)
        except (FileNotFoundError, ValueError):
            continue

    if json_output:
        from toolkit.cli.common import echo_json

        echo_json(records)
        return

    pipeline_runs = list_pipeline_runs(cfg.root, cfg.dataset, limit=limit)
    if not records and not pipeline_runs:
        typer.echo("Nessun run trovato.")
        return

    if records:
        typer.echo(f"Ultimi {len(records)} run per {cfg.dataset}/{yr}:")
        typer.echo("")
        for rec in records:
            rid = (rec.get("run_id") or "?")[:12]
            status = rec.get("status", "?")
            started = (rec.get("started_at") or "?")[:19]
            layers = rec.get("layers", {})
            layer_status = ",".join(
                f"{ln}:{layers.get(ln, {}).get('status', '?')[:4]}"
                for ln in ("raw", "clean", "mart")
            )
            typer.echo(f"  {rid}  {status:<20} {started}  {layer_status}")

    if pipeline_runs:
        if records:
            typer.echo("")
        typer.echo(f"Pipeline run recenti per {cfg.dataset}:")
        for rec in pipeline_runs:
            pid = rec.get("pipeline_run_id") or "?"
            status = rec.get("status", "?")
            started = (rec.get("started_at") or "?")[:19]
            typer.echo(f"  {pid}  {status:<20} {started}")
