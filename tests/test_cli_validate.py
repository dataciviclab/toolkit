"""Test contratto per il comando toolkit validate."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.helpers import write_parquet, write_text
from toolkit.cli.app import app

runner = CliRunner()


def _strip_ansi(text: str) -> str:
    """Rimuove sequenze ANSI escape dall'output."""
    return re.sub(r"\x1b\[[0-9;]*[a-zA-Z]", "", text)


@pytest.mark.contract
def test_validate_help_shows_usage():
    result = runner.invoke(app, ["validate", "--help"])
    assert result.exit_code == 0
    output = _strip_ansi(result.output)
    assert "validate" in output.lower()
    assert "--config" in output
    assert "--year" in output
    assert "--layer" in output
    assert "--json" in output


@pytest.mark.contract
def test_invalid_layer_rejected():
    result = runner.invoke(
        app, ["validate", "--layer", "invalid_layer", "-c", "examples/dataset_min.yml"]
    )
    assert result.exit_code != 0
    output = _strip_ansi(result.output)
    assert "Invalid layer" in output or "invalid" in output.lower()


@pytest.mark.pure_unit
def test_resolve_layers_default():
    from toolkit.cli.cmd_validate import _resolve_layers

    class FakeCfg:
        is_mart_only = False

        class mart:
            tables = [1]

    cfg = FakeCfg()
    assert _resolve_layers(None, cfg) == ["raw", "clean", "mart"]


@pytest.mark.pure_unit
def test_resolve_layers_single():
    from toolkit.cli.cmd_validate import _resolve_layers

    result = _resolve_layers("clean", None)
    assert result == ["clean"]


@pytest.mark.pure_unit
def test_resolve_layers_raw_disabled():
    from toolkit.cli.cmd_validate import _resolve_layers

    class FakeCfg:
        is_mart_only = False
        raw_disabled = True

        class mart:
            tables = [1]

    cfg = FakeCfg()
    assert _resolve_layers(None, cfg) == ["clean", "mart"]


@pytest.mark.pure_unit
def test_resolve_layers_mart_only():
    from toolkit.cli.cmd_validate import _resolve_layers

    class FakeCfg:
        is_mart_only = True

        class mart:
            tables = []

    cfg = FakeCfg()
    assert _resolve_layers(None, cfg) == ["raw"]


@pytest.mark.pure_unit
def test_run_layer_validation_unknown_raises():
    from toolkit.cli.cmd_validate import _run_layer_validation

    with pytest.raises(ValueError, match="Unknown layer"):
        _run_layer_validation("unknown", None, 2024, None)


@pytest.mark.contract
def test_validate_mart_all_flat_does_not_require_year_dir(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_flat.sql", "select 1 as k, 10 as v")
    write_text(
        project / "dataset.yml",
        """
        root: "out"
        dataset:
          name: demo
          years: [2022]
        raw:
          sources:
            - type: local_file
              args:
                path: "unused.csv"
        clean:
          sql: "sql/clean.sql"
        mart:
          tables:
            - name: mart_flat
              sql: "sql/mart_flat.sql"
              years: [2022]
          validate:
            table_rules:
              mart_flat:
                primary_key: [k]
        """,
    )
    flat_dir = project / "out" / "data" / "mart" / "demo"
    flat_dir.mkdir(parents=True)
    write_parquet(
        flat_dir / "mart_flat.parquet",
        "CREATE TABLE t AS SELECT 1 AS k, 10 AS v",
    )

    result = runner.invoke(
        app,
        [
            "validate",
            "-c",
            str(project / "dataset.yml"),
            "-y",
            "2022",
            "--layer",
            "mart",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["status"] == "passed"
    mart = payload["results"]["2022"]["mart"]
    assert mart["passed"] is True
    assert mart["errors"] == []
    assert mart["summary"]["tables"] == ["mart_flat"]
    assert mart["summary"]["row_counts"]["mart_flat"] == 1
