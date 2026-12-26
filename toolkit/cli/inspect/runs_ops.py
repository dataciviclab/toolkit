"""inspect runs — cronologia ed elenco dei run di un dataset."""

from __future__ import annotations

import typer

from toolkit.core.config import load_config
from toolkit.core.pipeline_run import list_pipeline_runs, read_pipeline_run
from toolkit.core.run_records import get_run_dir, list_runs, read_run_record


def _record_sort_key(record: dict) -> str:
    return str(record.get("started_at") or "")


def _print_annual_detail(record: dict) -> None:
    layers_info = record.get("layers", {})
    typer.echo(f"run_id:    {record.get('run_id')}")
    if record.get("pipeline_run_id"):
        typer.echo(f"pipeline:  {record.get('pipeline_run_id')}")
    typer.echo(f"status:    {record.get('status')}")
    typer.echo(f"dataset:   {record.get('dataset')}")
    typer.echo(f"year:      {record.get('year')}")
    typer.echo(f"started:   {record.get('started_at')}")
    typer.echo(f"completed: {record.get('finished_at') or record.get('completed_at')}")
    if record.get("error"):
        typer.echo(f"error:     {record.get('error')}")
    typer.echo("")
    typer.echo("layers:")
    for lname in ("raw", "clean", "mart"):
        li = layers_info.get(lname, {})
        status = li.get("status", "PENDING")
        typer.echo(f"  {lname}: {status}")


def _print_pipeline_detail(record: dict) -> None:
    typer.echo(f"pipeline_run_id: {record.get('pipeline_run_id')}")
    typer.echo(f"status:          {record.get('status')}")
    if record.get("failure_kind"):
        typer.echo(f"failure_kind:    {record.get('failure_kind')}")
    typer.echo(f"dataset:         {record.get('dataset')}")
    typer.echo(f"steps:           {', '.join(str(s) for s in (record.get('steps') or []))}")
    typer.echo(f"started:         {record.get('started_at')}")
    typer.echo(f"completed:       {record.get('finished_at')}")
    if record.get("error"):
        typer.echo(f"error:           {record.get('error')}")

    stages = record.get("stages") or []
    typer.echo("")
    typer.echo(f"stages ({len(stages)}):")
    for stage in stages:
        if not isinstance(stage, dict):
            continue
        year = f"[{stage.get('year')}]" if stage.get("year") is not None else ""
        typer.echo(
            f"  {stage.get('name')}{year}: "
            f"execution={stage.get('execution')} validation={stage.get('validation')} "
            f"publication={stage.get('publication')}"
            + (f" failure={stage.get('failure_kind')}" if stage.get("failure_kind") else "")
            + (f" error={stage.get('error')}" if stage.get("error") else "")
        )

    children = record.get("children") or []
    typer.echo("")
    typer.echo(f"children ({len(children)}):")
    for child in children:
        if not isinstance(child, dict):
            continue
        typer.echo(
            f"  year={child.get('year')} run_id={child.get('run_id')} status={child.get('status')}"
        )


def _print_pipeline_list(record: dict) -> None:
    stages = [s for s in (record.get("stages") or []) if isinstance(s, dict)]
    summarized = []
    for stage in stages:
        year = f"[{stage.get('year')}]" if stage.get("year") is not None else ""
        summarized.append(
            f"{stage.get('name')}{year}:{stage.get('execution')}/{stage.get('validation')}/"
            f"{stage.get('publication')}"
        )
    children = record.get("children") or []
    typer.echo(
        f"  {record.get('pipeline_run_id')}  {str(record.get('status')):<20} "
        f"{str(record.get('started_at') or '?')[:19]}  children={len(children)}  "
        f"stages={', '.join(summarized)}"
    )


def runs(
    config: str | None = typer.Option(None, "--config", "-c", help="Path or slug to dataset.yml"),
    year: int | None = typer.Option(None, "--year", "-y", help="Dataset year (default: latest)"),
    run_id: str | None = typer.Option(
        None, "--run-id", help="Specific run id (annuale o pipeline)"
    ),
    pipeline_run_id: str | None = typer.Option(
        None, "--pipeline-run-id", help="Specific PipelineRun id"
    ),
    limit: int = typer.Option(10, "--limit", help="Max runs da elencare"),
    json_output: bool = typer.Option(False, "--json", help="Output JSON"),
):
    """Mostra cronologia run annuali e pipeline, con dettaglio di un run.

    Esempi:
        toolkit inspect runs -c dataset.yml                    # elenca run annuali + pipeline
        toolkit inspect runs -c dataset.yml --run-id <id>      # dettaglio annuale o pipeline
        toolkit inspect runs -c dataset.yml --pipeline-run-id <id>  # dettaglio PipelineRun
    """
    if run_id and pipeline_run_id:
        raise typer.BadParameter("Usare solo uno tra --run-id e --pipeline-run-id")

    cfg = load_config(config)
    yr = year if year is not None else (max(cfg.years) if cfg.years else None)

    if pipeline_run_id or run_id:
        target_id = pipeline_run_id or run_id
        assert target_id is not None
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
                _print_pipeline_detail(record)
            return

        if yr is None:
            raise typer.BadParameter(f"No years configured in {config}")
        run_dir = get_run_dir(cfg.root, cfg.dataset, yr)
        try:
            record = read_run_record(run_dir, target_id)
        except FileNotFoundError:
            try:
                record = read_pipeline_run(cfg.root, cfg.dataset, target_id)
            except FileNotFoundError as exc:
                typer.echo(str(exc), err=True)
                raise typer.Exit(code=1) from exc
            if json_output:
                from toolkit.cli.common import echo_json

                echo_json(record)
            else:
                _print_pipeline_detail(record)
            return

        if json_output:
            from toolkit.cli.common import echo_json

            echo_json(record)
        else:
            _print_annual_detail(record)
        return

    if yr is None:
        raise typer.BadParameter(f"No years configured in {config}")
    run_dir = get_run_dir(cfg.root, cfg.dataset, yr)
    annual_records = list_runs(run_dir) if run_dir.exists() else []
    pipeline_records = list_pipeline_runs(cfg.root, cfg.dataset)

    combined = [*annual_records, *pipeline_records]
    combined.sort(key=_record_sort_key, reverse=True)
    combined = combined[:limit]

    if json_output:
        from toolkit.cli.common import echo_json

        echo_json(combined)
        return

    if not combined:
        typer.echo("Nessun run trovato.")
        return

    if pipeline_records:
        typer.echo(f"Pipeline run recenti per {cfg.dataset}:")
        typer.echo("")
        for rec in pipeline_records[:limit]:
            _print_pipeline_list(rec)
        typer.echo("")

    if annual_records:
        records = annual_records[:limit]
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
    elif not pipeline_records:
        typer.echo("Nessun run trovato.")
