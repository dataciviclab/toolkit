"""Test di integrazione PipelineRun nell'orchestrazione (blocco A — 2.b)."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from tests.contract_schemas import validate_pipeline_run_record
from toolkit.cli.app import app
from toolkit.cli.cmd_run import _run_pipeline
from toolkit.cli import cmd_run
from toolkit.core.pipeline_run import list_pipeline_runs, read_pipeline_run

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _write_dataset(
    tmp_path: Path,
    *,
    name: str = "demo",
    years: list[int] | None = None,
    fail_on_error: bool = True,
    clean_sql: str = "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input",
    required_columns: list[str] | None = None,
    mart_tables: list[dict] | None = None,
) -> tuple[Path, Path]:
    years = years or [2024]
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "input.csv").write_text("valore\n10\n20\n", encoding="utf-8")
    (tmp_path / "sql" / "clean.sql").write_text(clean_sql, encoding="utf-8")
    (tmp_path / "sql" / "mart.sql").write_text(
        "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
    )
    tables = mart_tables or [{"name": "totale", "sql": "sql/mart.sql"}]
    config: dict = {
        "root": str(tmp_path / "out"),
        "dataset": {"name": name, "years": years},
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
            "required_columns": required_columns or ["valore"],
        },
        "mart": {"tables": tables},
        "validation": {"fail_on_error": fail_on_error},
    }
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return config_path, tmp_path / "out"


def _assert_valid_pipeline(root: Path, pipeline_id: str, dataset: str = "demo") -> dict:
    record = read_pipeline_run(root, dataset, pipeline_id)
    assert validate_pipeline_run_record(record) == []
    return record


def test_run_records_pipeline_children_and_layer_stages(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path, years=[2024, 2025])

    results = _run_pipeline(str(config_path), dry_run=False)

    assert results["status"] == "passed"
    pipeline_id = results["pipeline_run_id"]
    record = _assert_valid_pipeline(root, pipeline_id)
    assert record["status"] == "SUCCESS"
    assert record["finished_at"] is not None
    assert record["steps"] == ["all"]
    assert {c["year"] for c in record["children"]} == {2024, 2025}
    assert all(c["kind"] == "year_run" for c in record["children"])
    assert all(c["status"] == "SUCCESS" for c in record["children"])
    # i child path puntano ai run annuali reali
    for child in record["children"]:
        assert (root / child["path"]).is_file()

    assert {s["name"] for s in record["stages"]} == {"raw", "clean", "mart"}
    assert {s["year"] for s in record["stages"]} == {2024, 2025}
    assert all(s["execution"] == "SUCCESS" for s in record["stages"])
    assert all(s["validation"] == "PASSED" for s in record["stages"])
    assert all(s["publication"] == "PUBLISHED" for s in record["stages"])
    assert set(record["validations"]) == {"2024", "2025"}
    assert len(list_pipeline_runs(root, "demo")) == 1


def test_dry_run_records_dry_run_parent_and_children(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path, years=[2024])

    results = _run_pipeline(str(config_path), dry_run=True)

    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "DRY_RUN"
    assert record["finished_at"] is not None
    assert len(record["children"]) == 1
    assert record["children"][0]["status"] == "DRY_RUN"


def test_multi_year_validation_failure_marks_pipeline_failed(tmp_path: Path) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        years=[2024, 2025],
        fail_on_error=True,
        mart_tables=[{"name": "totale", "sql": "sql/mart.sql", "years": [2024, 2025]}],
    )
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["mart"]["validate"] = {
        "table_rules": {
            "totale": {
                "required_columns": ["totale", "colonna_mancante"],
                "min_rows": 1,
            }
        }
    }
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = _run_pipeline(str(config_path), dry_run=False)

    assert results["status"] == "failed"
    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert all(c["status"] == "SUCCESS" for c in record["children"])
    multi = [s for s in record["stages"] if s["name"] == "mart_multi_year"]
    assert len(multi) == 1
    assert multi[0]["execution"] == "SUCCESS"
    assert multi[0]["validation"] == "FAILED"
    assert multi[0]["publication"] == "NOT_PUBLISHED"


def test_multi_year_validation_failure_fail_on_error_false_parent_failed(
    tmp_path: Path,
) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        years=[2024, 2025],
        fail_on_error=False,
        mart_tables=[{"name": "totale", "sql": "sql/mart.sql", "years": [2024, 2025]}],
    )
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["mart"]["validate"] = {
        "table_rules": {
            "totale": {
                "required_columns": ["totale", "colonna_mancante"],
                "min_rows": 1,
            }
        }
    }
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = _run_pipeline(str(config_path), dry_run=False)

    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    multi = [s for s in record["stages"] if s["name"] == "mart_multi_year"]
    assert multi and multi[0]["validation"] == "FAILED"


def test_clean_validation_failure_fail_on_error_false_parent_failed(
    tmp_path: Path,
) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        fail_on_error=False,
        required_columns=["valore", "colonna_mancante"],
    )

    results = _run_pipeline(str(config_path), dry_run=False)

    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert record["children"][0]["status"] == "SUCCESS_WITH_WARNINGS"
    clean_stages = [s for s in record["stages"] if s["name"] == "clean"]
    assert len(clean_stages) == 1
    assert clean_stages[0]["execution"] == "SUCCESS"
    assert clean_stages[0]["validation"] == "FAILED"
    assert clean_stages[0]["publication"] == "NOT_PUBLISHED"


def test_clean_execution_failure_parent_failed_with_failed_child(tmp_path: Path) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        fail_on_error=True,
        clean_sql="SELEC sintassi_rotta FROM raw_input",
    )

    results = _run_pipeline(str(config_path), dry_run=False)

    assert results["status"] == "failed"
    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert record["children"][0]["status"] == "FAILED"
    clean_stages = [s for s in record["stages"] if s["name"] == "clean"]
    assert clean_stages and clean_stages[0]["execution"] == "FAILED"
    assert clean_stages[0]["publication"] == "NOT_PUBLISHED"


def test_config_check_failure_writes_failed_pipeline_record(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["dataset"]["years"] = []
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = _run_pipeline(str(config_path), dry_run=False)

    assert results["status"] == "failed"
    record = _assert_valid_pipeline(root, results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert record["children"] == []
    config_stage = [s for s in record["stages"] if s["name"] == "config_check"]
    assert config_stage and config_stage[0]["validation"] == "FAILED"


def test_step_commands_record_pipeline_runs(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    runner = CliRunner()
    for step in ("raw", "clean", "mart"):
        result = runner.invoke(app, ["run", step, "--config", str(config_path), "--year", "2024"])
        assert result.exit_code == 0, result.output

    records = list_pipeline_runs(root, "demo")
    assert len(records) == 3
    by_step = {r["steps"][0]: r for r in records}
    assert set(by_step) == {"raw", "clean", "mart"}
    for step, record in by_step.items():
        assert validate_pipeline_run_record(record) == []
        assert record["status"] == "SUCCESS"
        assert len(record["children"]) == 1
        assert record["children"][0]["status"] == "SUCCESS"
        assert {s["name"] for s in record["stages"]} == {step}


def test_python_run_wrapper_records_pipeline(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)

    cmd_run.run(step="all", config=str(config_path))

    records = list_pipeline_runs(root, "demo")
    assert len(records) == 1
    record = records[0]
    assert validate_pipeline_run_record(record) == []
    assert record["status"] == "SUCCESS"
    assert record["steps"] == ["all"]
    assert [c["year"] for c in record["children"]] == [2024]
    assert {s["name"] for s in record["stages"]} == {"raw", "clean", "mart"}


def test_support_dataset_gets_own_pipeline_run(tmp_path: Path) -> None:
    candidate_dir = tmp_path / "candidate"
    support_dir = tmp_path / "support_ds"
    candidate_config, candidate_root = _write_dataset(candidate_dir, name="candidate")
    support_config, support_root = _write_dataset(support_dir, name="support_ds")

    config = yaml.safe_load(candidate_config.read_text(encoding="utf-8"))
    config["support"] = [
        {
            "name": "sup",
            "type": "dataset",
            "config": str(support_config),
            "years": [2024],
        }
    ]
    candidate_config.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = _run_pipeline(str(candidate_config), dry_run=False)

    assert results["status"] == "passed"
    candidate_records = list_pipeline_runs(candidate_root, "candidate")
    assert len(candidate_records) == 1
    assert validate_pipeline_run_record(candidate_records[0]) == []
    assert candidate_records[0]["status"] == "SUCCESS"

    support_records = list_pipeline_runs(support_root, "support_ds")
    assert len(support_records) == 1
    support_record = support_records[0]
    assert validate_pipeline_run_record(support_record) == []
    assert support_record["status"] == "SUCCESS"
    assert [c["year"] for c in support_record["children"]] == [2024]
    assert {s["name"] for s in support_record["stages"]} == {"raw", "clean", "mart"}
