from __future__ import annotations

import os

import typer

from toolkit.cli.cmd_run import register as register_run
from toolkit.cli.cmd_inspect import register as register_inspect
from toolkit.cli.cmd_contract import register as register_contract
from toolkit.cli.cmd_scout import register as register_scout
from toolkit.cli.cmd_registry import register as register_registry
from toolkit.cli.cmd_column_values import register as register_column_values
from toolkit.cli.cmd_validate import register as register_validate
from toolkit.cli.cmd_recover import register as register_recover
from toolkit.cli.cmd_profile import register as register_profile
from toolkit.version import __version__

# Identità del client nei usage log GCS: la pipeline dichiara sé stessa invece
# di presentarsi come `duckdb/vX python/3.12` (impossibile da attribuire).
# Va impostata prima di qualunque connessione DuckDB.
os.environ.setdefault("DCL_CLIENT_NAME", f"dcl-toolkit/{__version__}")

app = typer.Typer(no_args_is_help=True, add_completion=False)


@app.callback(invoke_without_command=True)
def _main_options(
    version: bool = typer.Option(False, "--version", help="Mostra versione ed esci"),
) -> None:
    """Toolkit: pipeline RAW → CLEAN → MART per il DataCivicLab."""
    if version:
        typer.echo(f"toolkit {__version__}")
        raise typer.Exit()


# registra comandi
register_run(app)
register_inspect(app)
register_contract(app)
register_scout(app)
register_registry(app)
register_column_values(app)
register_validate(app)
register_recover(app)
register_profile(app)


def main():
    app()


if __name__ == "__main__":
    main()
