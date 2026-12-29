from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit.cli.app import app

pytestmark = pytest.mark.contract


def test_inspect_paths_reports_dataset_repo_layout_from_other_cwd(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    config_path = project_example / "dataset.yml"

    run_result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
        ],
    )
    assert run_result.exit_code == 0, run_result.output

    result = runner.invoke(
        app,
        [
            "inspect",
            "--config",
            str(config_path),
            "--year",
            "2022",
            "--json",
        ],
    )

    assert result.exit_code == 0, result.output
    data = json.loads(result.stdout)
    assert isinstance(data, dict)
    assert data.get("dataset") == "project_example"
    assert data.get("year") == 2022


def test_inspect_paths_json_is_notebook_friendly(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """``inspect --json`` produce output parsabile."""
    config_path = project_example / "dataset.yml"

    result = runner.invoke(
        app,
        [
            "inspect",
            "--json",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["dataset"] == "project_example"
    assert payload["year"] == 2022
    assert "layers" in payload


def test_inspect_config_schema_mart_name_selects_table(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """``--mode schema --mart-name`` deve selezionare davvero la tabella scelta."""
    config_path = project_example / "dataset.yml"
    run_result = runner.invoke(app, ["run", "--config", str(config_path)])
    assert run_result.exit_code == 0, run_result.output

    for table in ("rd_by_regione", "rd_by_provincia"):
        result = runner.invoke(
            app,
            [
                "inspect",
                "config",
                "--config",
                str(config_path),
                "--layer",
                "mart",
                "--mode",
                "schema",
                "--mart-name",
                table,
                "--year",
                "2022",
                "--json",
            ],
        )
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert Path(payload["path"]).name == f"{table}.parquet"
        assert "warning" not in payload

    missing = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--config",
            str(config_path),
            "--layer",
            "mart",
            "--mode",
            "schema",
            "--mart-name",
            "inesistente",
            "--year",
            "2022",
            "--json",
        ],
    )
    assert missing.exit_code == 1, missing.output
    assert "non dichiarata" in missing.stdout


@pytest.mark.parametrize(
    ("mart_index", "expected_name"),
    [
        (0, "rd_by_regione.parquet"),
        (1, "rd_by_provincia.parquet"),
        (99, None),
    ],
)
def test_inspect_config_schema_mart_index_selects_table(
    project_example: Path,
    runner,
    chdir_tmp: Path,
    mart_index: int,
    expected_name: str | None,
) -> None:
    """``--mode schema --mart-index`` valido seleziona la tabella; fuori range errore."""
    config_path = project_example / "dataset.yml"
    run_result = runner.invoke(app, ["run", "--config", str(config_path)])
    assert run_result.exit_code == 0, run_result.output

    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--config",
            str(config_path),
            "--layer",
            "mart",
            "--mode",
            "schema",
            "--mart-index",
            str(mart_index),
            "--year",
            "2022",
            "--json",
        ],
    )
    if expected_name is None:
        assert result.exit_code == 1, result.output
        assert f"Indice mart {mart_index} non valido" in result.stdout
    else:
        assert result.exit_code == 0, result.output
        payload = json.loads(result.stdout)
        assert Path(payload["path"]).name == expected_name
        if mart_index != 0:
            assert "warning" not in payload
