"""F3/F4 — contratto errori CLI e validate clean standalone senza RAW."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from tests.helpers import NoopLogger, write_parquet
from toolkit.cli.app import app
from toolkit.clean.validate import run_clean_validation
from toolkit.core.config import load_config

pytestmark = [pytest.mark.contract, pytest.mark.core]

runner = CliRunner()


def _assert_json_error(result, *, contains: str | None = None) -> dict:
    assert result.exit_code == 1, result.output
    assert "Traceback" not in result.output
    payload = json.loads(result.stdout)
    assert isinstance(payload, dict)
    assert isinstance(payload.get("error"), str) and payload["error"]
    assert isinstance(payload.get("error_type"), str) and payload["error_type"]
    if contains:
        assert contains in payload["error"], payload["error"]
    return payload


def _project_with_clean_output(tmp_path: Path) -> tuple[Path, Path]:
    project = tmp_path / "project"
    project.mkdir()
    (project / "sql").mkdir()
    (project / "sql" / "clean.sql").write_text("SELECT 1 AS x", encoding="utf-8")
    (project / "sql" / "mart.sql").write_text("SELECT * FROM clean_input", encoding="utf-8")
    cfg_path = project / "dataset.yml"
    cfg_path.write_text(
        yaml.safe_dump(
            {
                "root": "out",
                "dataset": {"name": "demo", "years": [2022]},
                "raw": {"sources": [{"type": "local_file", "args": {"path": "unused.csv"}}]},
                "clean": {"sql": "sql/clean.sql"},
                "mart": {"tables": [{"name": "mart_x", "sql": "sql/mart.sql"}]},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    clean_dir = project / "out" / "data" / "clean" / "demo" / "2022"
    clean_dir.mkdir(parents=True)
    parquet = clean_dir / "demo_2022_clean.parquet"
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS x UNION ALL SELECT 2")
    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "dataset": "demo",
                "year": 2022,
                "output_profile": {
                    "row_count": 2,
                    "columns": [{"name": "x", "type": "INTEGER"}],
                },
                "outputs": ["demo_2022_clean.parquet"],
            }
        ),
        encoding="utf-8",
    )
    return cfg_path, project


@pytest.mark.parametrize(
    "args",
    [
        ["inspect", "-c", "{missing}", "--json"],
        ["inspect", "config", "-c", "{missing}", "--json"],
        ["inspect", "provenance", "-c", "{missing}", "--json"],
        ["validate", "-c", "{missing}", "--layer", "clean", "--json"],
        ["column-values", "-c", "{missing}", "--json"],
        ["profile", "config", "-c", "{missing}", "--json"],
        ["recover", "-c", "{missing}", "--json"],
    ],
)
def test_cli_missing_config_json_error_is_uniform(tmp_path: Path, args: list[str]) -> None:
    missing = str(tmp_path / "nope" / "dataset.yml")
    result = runner.invoke(app, [item.format(missing=missing) for item in args])
    _assert_json_error(result, contains="non trovato")


def test_cli_error_without_json_has_no_traceback(tmp_path: Path) -> None:
    missing = str(tmp_path / "nope" / "dataset.yml")
    for args in (
        ["validate", "-c", missing, "--layer", "clean"],
        ["column-values", "-c", missing],
    ):
        result = runner.invoke(app, args)
        assert result.exit_code == 1
        assert "Traceback" not in result.output
        assert "error:" in result.output.lower() or "non trovato" in result.output.lower()


def test_inspect_provenance_missing_metadata_json_error(tmp_path: Path) -> None:
    cfg_path, project = _project_with_clean_output(tmp_path)
    (project / "out" / "data" / "clean" / "demo" / "2022" / "metadata.json").unlink()
    result = runner.invoke(
        app,
        [
            "inspect",
            "provenance",
            "-c",
            str(cfg_path),
            "--year",
            "2022",
            "--layer",
            "clean",
            "--source",
            "local",
            "--json",
        ],
    )
    payload = _assert_json_error(result, contains="metadata.json non trovato")
    assert payload["error_type"] == "ValueError"


def test_inspect_config_bad_sql_json_error_without_traceback(tmp_path: Path) -> None:
    cfg_path, _project = _project_with_clean_output(tmp_path)
    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "clean",
            "--mode",
            "sql",
            "--year",
            "2022",
            "--sql",
            "SELEC rotta",
            "--json",
        ],
    )
    payload = _assert_json_error(result)
    assert payload["error_type"].endswith("ParserException") or "Parser" in payload["error"]


def test_validate_clean_standalone_without_raw_warns_but_passes(tmp_path: Path) -> None:
    cfg_path, project = _project_with_clean_output(tmp_path)
    cfg = load_config(str(cfg_path))
    noop = NoopLogger()

    # Pipeline/runtime resta strict di default.
    strict = run_clean_validation(cfg, 2022, noop)
    assert strict["passed"] is False
    assert any("Missing RAW dir" in err for err in strict["errors"])

    # validate standalone degrada a warning e valida il clean pubblicato.
    standalone = run_clean_validation(cfg, 2022, noop, require_raw=False)
    assert standalone["passed"] is True
    assert standalone["errors_count"] == 0
    assert any("Missing RAW dir" in warning for warning in standalone["warnings"])

    cli_result = runner.invoke(
        app,
        ["validate", "-c", str(cfg_path), "--layer", "clean", "--year", "2022", "--json"],
    )
    assert cli_result.exit_code == 0, cli_result.output
    report = json.loads(cli_result.stdout)
    summary = report["results"]["2022"]["clean"]
    assert summary["passed"] is True
    assert any("Missing RAW dir" in w for w in summary["warnings"])


def test_bad_parameter_with_json_emits_json_and_exit_2(tmp_path: Path) -> None:
    cfg_path, _project = _project_with_clean_output(tmp_path)
    result = runner.invoke(
        app,
        ["validate", "-c", str(cfg_path), "--layer", "bogus", "--year", "2022", "--json"],
    )
    assert result.exit_code == 2, result.output
    assert "Traceback" not in result.output
    payload = json.loads(result.stdout)
    assert payload["error"]
    assert payload["error_type"] == "BadParameter"
