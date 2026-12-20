"""Motore condiviso per i comandi CLI che accettano ``--batch FILE``.

La lista di config, il report aggregato (JSON o tabella) e la policy dei
fallimenti vivono qui una sola volta: un comando che supporta il batch fornisce
solo il loop per-config e la forma della riga.
"""

from __future__ import annotations

import contextlib
import io
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import typer

PASS_STATUSES = ("SUCCESS", "DRY_RUN")


def read_config_list(configs_file: Path) -> list[Path]:
    """Read a text file with one dataset.yml path per line."""
    if not configs_file.exists():
        raise FileNotFoundError(f"Config list not found: {configs_file}")

    config_paths: list[Path] = []
    for raw_line in configs_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        config_path = Path(line)
        if not config_path.is_absolute():
            cwd_resolved = (Path.cwd() / config_path).resolve()
            if cwd_resolved.exists():
                config_path = cwd_resolved
            else:
                config_path = (configs_file.parent / config_path).resolve()
        config_paths.append(config_path)

    if not config_paths:
        raise ValueError(f"No config paths found in {configs_file}")

    return config_paths


def fallback_label(config_path: Path) -> str:
    """Etichetta robusta quando il config non è stato (ancora) caricato.

    Lo stem di ``dataset.yml`` è sempre ``dataset``: il nome della directory
    del config è il fallback utile nel report.
    """
    return config_path.parent.name or config_path.stem


@contextlib.contextmanager
def stdout_guard(json_output: bool) -> Iterator[None]:
    """In modalità ``--json`` isola eventuali stampe dei runner dal report."""
    if json_output:
        with contextlib.redirect_stdout(io.StringIO()):
            yield
    else:
        yield


def finish_batch_report(
    rows: list[dict[str, Any]],
    failures: list[dict[str, Any]],
    *,
    headers: list[str],
    title: str = "Batch Report",
    details: list[str] | None = None,
    json_output: bool = False,
) -> None:
    """Stampa il report aggregato ed esce 1 se una config è fallita."""
    if json_output:
        from toolkit.cli.common import echo_json

        echo_json(
            {
                "summary": {
                    "total": len(rows),
                    "passed": sum(1 for r in rows if r["status"] in PASS_STATUSES),
                    "failed": sum(1 for r in rows if r["status"] not in PASS_STATUSES),
                },
                "rows": rows,
                "failures": failures,
            }
        )
    else:
        widths = {h: len(h) for h in headers}
        for row in rows:
            for h in headers:
                widths[h] = max(widths[h], len(str(row.get(h, ""))))
        typer.echo(title)
        typer.echo("  ".join(h.ljust(widths[h]) for h in headers))
        typer.echo("  ".join("-" * widths[h] for h in headers))
        for row in rows:
            typer.echo("  ".join(str(row.get(h, "")).ljust(widths[h]) for h in headers))
        if details:
            typer.echo("")
            for line in details:
                typer.echo(line)
        if failures:
            typer.echo("")
            typer.echo("Failures")
            for f in failures:
                typer.echo(f"- config={f['config']} dataset={f['dataset']} error={f['error']}")

    if failures or any(r["status"] not in PASS_STATUSES for r in rows):
        raise typer.Exit(code=1)
