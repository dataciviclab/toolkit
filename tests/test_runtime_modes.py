"""S3 — kernel unico, modalità, prerequisiti fail-closed e guard CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from toolkit import runtime
from toolkit.cli import cmd_run
from toolkit.cli.app import app
from toolkit.core.pipeline_run import list_pipeline_runs, read_pipeline_run
from toolkit.core.publication import PUBLICATION_MARKER
from tests.helpers import write_parquet

pytestmark = [pytest.mark.contract, pytest.mark.core]
runner = CliRunner()


def _dataset(tmp_path: Path, *, years=None, multi_year=False) -> tuple[Path, Path]:
    years = years or [2024]
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "input.csv").write_text("valore\n10\n20\n", encoding="utf-8")
    (tmp_path / "sql" / "clean.sql").write_text(
        "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input", encoding="utf-8"
    )
    (tmp_path / "sql" / "mart.sql").write_text(
        "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
    )
    tables = [{"name": "totale", "sql": "sql/mart.sql"}]
    if multi_year:
        tables = [{"name": "totale", "sql": "sql/mart.sql", "years": years}]
    config = {
        "root": str(tmp_path / "out"),
        "dataset": {"name": "demo", "years": years},
        "raw": {
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {"path": "data/input.csv", "filename": "input.csv"},
                }
            ]
        },
        "clean": {
            "sql": "sql/clean.sql",
            "read": {"delim": ",", "encoding": "utf-8"},
            "required_columns": ["valore"],
        },
        "mart": {"tables": tables},
        "validation": {"fail_on_error": True},
    }
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return config_path, tmp_path / "out"


def _invoke(args: list[str]):
    return runner.invoke(app, args, catch_exceptions=False)


def _assert_json_error(result, *, exit_code: int = 1) -> dict:
    assert result.exit_code == exit_code, result.output
    assert "Traceback" not in result.output
    payload = json.loads(result.stdout)
    assert payload["error"] and payload["error_type"]
    return payload


def _latest_pipeline(root: Path) -> dict:
    return list_pipeline_runs(root, "demo", limit=1)[0]


def _prereq_failed(root: Path, run: str = "demo", year: int = 2024) -> dict:
    pipeline = _latest_pipeline(root)
    assert pipeline["status"] == "FAILED"
    stage = next(s for s in pipeline["stages"] if s["name"] == "prerequisite")
    assert stage["execution"] == "FAILED"
    assert not (root / "data" / "clean" / run / str(year)).exists()
    if (root / "data" / "mart").exists():
        assert not any((root / "data" / "mart").rglob("*.parquet"))
    assert not any((root / "data" / ".staging").rglob("*"))
    return stage


def test_mode_matrix_step_records_and_returns_structured_result(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    result = cmd_run.run(step="raw", config=str(config_path))
    assert result["status"] == "passed"
    assert result["steps"]["2024"]["run"] == "ok"
    assert read_pipeline_run(root, "demo", result["pipeline_run_id"])["status"] == "SUCCESS"
    clean = cmd_run.run(step="clean", config=str(config_path))
    assert clean["status"] == "passed"
    mart = cmd_run.run(step="mart", config=str(config_path))
    assert mart["status"] == "passed"
    assert mart["prerequisites"]["ok"] is True
    assert len(list_pipeline_runs(root, "demo")) == 3


def test_mode_matrix_preflight_calls_domain_service(tmp_path: Path) -> None:
    config_path, _ = _dataset(tmp_path)
    report = runtime.run_preflight(config_path, sql_check=True, sql_only=True)
    assert report["status"] == "passed"
    assert report["sql_syntax"]["ok"] is True


def test_step_clean_missing_raw_fails_without_output(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    result = _invoke(["run", "clean", "--config", str(config_path)])
    assert result.exit_code == 1
    _prereq_failed(root)


def test_step_mart_missing_clean_fails_without_output(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    result = _invoke(["run", "mart", "--config", str(config_path)])
    assert result.exit_code == 1
    _prereq_failed(root)


def test_step_prerequisite_tampered_publication_is_incoherent(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    assert _invoke(["run", "raw", "--config", str(config_path)]).exit_code == 0
    raw_file = root / "data" / "raw" / "demo" / "2024" / "input.csv"
    raw_file.write_text("valore\n999\n", encoding="utf-8")
    result = _invoke(["run", "clean", "--config", str(config_path)])
    assert result.exit_code == 1
    assert "incoherent" in result.output
    _prereq_failed(root)


def test_step_prerequisite_legacy_requires_explicit_opt_in(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    assert _invoke(["run", "raw", "--config", str(config_path)]).exit_code == 0
    meta_path = root / "data" / "raw" / "demo" / "2024" / "metadata.json"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    meta.pop(PUBLICATION_MARKER, None)
    meta["outputs"] = [{"file": "input.csv"}]
    meta_path.write_text(json.dumps(meta), encoding="utf-8")

    denied = _invoke(["run", "clean", "--config", str(config_path)])
    assert denied.exit_code == 1
    assert "legacy" in denied.output
    _prereq_failed(root)

    allowed = _invoke(["run", "clean", "--config", str(config_path), "--allow-legacy"])
    assert allowed.exit_code == 0, allowed.output
    assert (root / "data" / "clean" / "demo" / "2024").is_dir()
    pipeline = _latest_pipeline(root)
    stage = next(s for s in pipeline["stages"] if s["name"] == "prerequisite")
    assert stage["validation"] == "PASSED"
    assert stage["validation_summary"]["waived"][0]["reason"] == "allow_legacy"


def test_step_prerequisite_stale_config_hash(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    assert _invoke(["run", "raw", "--config", str(config_path)]).exit_code == 0
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["dataset"]["tags"] = ["modificato"]
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    result = _invoke(["run", "clean", "--config", str(config_path)])
    assert result.exit_code == 1
    assert "stale" in result.output
    _prereq_failed(root)


def test_dry_run_step_reports_same_prerequisite_failure(tmp_path: Path) -> None:
    config_path, root = _dataset(tmp_path)
    result = _invoke(["run", "clean", "--config", str(config_path), "--dry-run"])
    assert result.exit_code == 1
    assert "prerequisito" in result.output
    pipeline = _latest_pipeline(root)
    assert pipeline["status"] == "FAILED"
    assert not (root / "data" / "_runs" / "demo" / "2024").exists()


def test_mart_multi_year_prerequisite_requires_all_table_years(tmp_path: Path) -> None:
    config_path, _root = _dataset(tmp_path, years=[2024, 2025], multi_year=True)
    assert _invoke(["run", "raw", "--config", str(config_path), "--year", "2024"]).exit_code == 0
    assert _invoke(["run", "clean", "--config", str(config_path), "--year", "2024"]).exit_code == 0
    result = _invoke(["run", "mart", "--config", str(config_path), "--year", "2024"])
    assert result.exit_code == 1
    assert "clean 2025" in result.output


@pytest.mark.parametrize(
    "args",
    [
        ["run", "-c", "{missing}", "--json"],
        ["run", "preflight", "-c", "{missing}", "--json"],
        ["run", "--batch", "{missing}", "--json"],
        ["inspect", "-c", "{missing}", "--json"],
        ["inspect", "config", "-c", "{missing}", "--json"],
        ["inspect", "provenance", "-c", "{missing}", "--json"],
        ["validate", "-c", "{missing}", "--layer", "clean", "--json"],
        ["column-values", "-c", "{missing}", "--json"],
    ],
)
def test_cli_missing_config_errors_are_uniform(tmp_path: Path, args: list[str]) -> None:
    missing = str(tmp_path / "ghost" / "dataset.yml")
    _assert_json_error(_invoke([item.format(missing=missing) for item in args]))


def test_cli_bad_parameter_with_json_is_parseable(tmp_path: Path) -> None:
    config_path, _ = _dataset(tmp_path)
    result = _invoke(
        ["validate", "-c", str(config_path), "--layer", "bogus", "--year", "2024", "--json"]
    )
    payload = _assert_json_error(result, exit_code=2)
    assert payload["error_type"] == "BadParameter"


def test_step_smoke_support_prerequisite_uses_smoke_root(tmp_path: Path) -> None:
    main = tmp_path / "main"
    sup = tmp_path / "sup"
    (main / "data").mkdir(parents=True)
    (main / "sql").mkdir()
    (main / "data" / "input.csv").write_text("valore\n10\n20\n", encoding="utf-8")
    (main / "sql" / "clean.sql").write_text(
        "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input", encoding="utf-8"
    )
    (sup / "sql").mkdir(parents=True)
    (sup / "sql" / "lookup.sql").write_text("SELECT 1 AS id", encoding="utf-8")
    sup_cfg = sup / "dataset.yml"
    sup_cfg.write_text(
        yaml.safe_dump(
            {
                "root": str(sup / "out"),
                "dataset": {"name": "sup_ds", "years": [2022]},
                "raw": {
                    "sources": [
                        {
                            "name": "dummy",
                            "type": "local_file",
                            "args": {"path": "data/input.csv", "filename": "input.csv"},
                        }
                    ]
                },
                "mart": {"tables": [{"name": "lookup", "sql": "sql/lookup.sql"}]},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    main_cfg = main / "dataset.yml"
    main_cfg.write_text(
        yaml.safe_dump(
            {
                "root": str(main / "out"),
                "dataset": {"name": "demo", "years": [2022]},
                "raw": {
                    "sources": [
                        {
                            "name": "input",
                            "type": "local_file",
                            "args": {"path": "data/input.csv", "filename": "input.csv"},
                        }
                    ]
                },
                "clean": {
                    "sql": "sql/clean.sql",
                    "read": {"delim": ",", "encoding": "utf-8"},
                    "required_columns": ["valore"],
                },
                "support": [
                    {"name": "lookup", "type": "dataset", "config": str(sup_cfg), "years": [2022]}
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    non_smoke = sup / "out" / "data" / "mart" / "sup_ds" / "2022" / "lookup.parquet"
    non_smoke.parent.mkdir(parents=True)
    write_parquet(non_smoke, "CREATE TABLE t AS SELECT 1 AS id")

    assert _invoke(["run", "raw", "-c", str(main_cfg), "--year", "2022", "--smoke"]).exit_code == 0
    denied = _invoke(
        ["run", "clean", "-c", str(main_cfg), "--year", "2022", "--smoke", "--dry-run"]
    )
    assert denied.exit_code == 1
    assert "support" in denied.output

    smoke_output = sup / "out" / "smoke" / "data" / "mart" / "sup_ds" / "2022" / "lookup.parquet"
    smoke_output.parent.mkdir(parents=True)
    write_parquet(smoke_output, "CREATE TABLE t AS SELECT 1 AS id")
    allowed = _invoke(["run", "clean", "-c", str(main_cfg), "--year", "2022", "--smoke"])
    assert allowed.exit_code == 0, allowed.output
    assert (main / "out" / "smoke" / "data" / "clean" / "demo" / "2022").is_dir()
