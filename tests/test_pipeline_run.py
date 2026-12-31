"""Contratto PipelineRun e integrazione S2 con YearRun/support/multi-year."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from toolkit import runtime
from toolkit.cli import cmd_run
from toolkit.cli.app import app
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    get_pipeline_run_dir,
    latest_pipeline_run,
    list_pipeline_runs,
    read_pipeline_run,
)
from toolkit.core.run_context import RunContext
from toolkit.core.run_records import get_run_dir_dataset, list_runs

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _write_dataset(
    tmp_path: Path,
    *,
    name: str = "demo",
    years: list[int] | None = None,
    fail_on_error: bool = True,
    required_columns: list[str] | None = None,
    mart_tables: list[dict] | None = None,
) -> tuple[Path, Path]:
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
    tables = mart_tables or [{"name": "totale", "sql": "sql/mart.sql"}]
    config: dict = {
        "root": str(tmp_path / "out"),
        "dataset": {"name": name, "years": years},
        "raw": {
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {
                        "path": str(tmp_path / "data" / "input.csv"),
                        "filename": "input.csv",
                    },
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


def test_pipeline_run_lifecycle_and_no_year_layer_copy(tmp_path: Path) -> None:
    pipeline = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    pipeline.add_child(year=2024, run_id="r1", status="RUNNING")
    pipeline.add_child(year=2024, run_id="r1", status="SUCCESS")
    pipeline.record_stage(
        "mart_multi_year",
        execution="SUCCESS",
        validation="PASSED",
        publication="PUBLISHED",
    )
    data = pipeline.finish()
    assert data["status"] == "SUCCESS"
    assert len(data["children"]) == 1
    assert data["children"][0]["status"] == "SUCCESS"
    assert [s["name"] for s in data["stages"]] == ["mart_multi_year"]
    # il padre non copia i layer/validazioni annuali
    assert "validations" not in data


@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        ("success", "SUCCESS"),
        ("child_warning", "SUCCESS_WITH_WARNINGS"),
        ("child_failed", "FAILED"),
        ("child_aborted", "ABORTED"),
        ("stage_failed", "FAILED"),
        ("stage_not_published", "FAILED"),
        ("stage_aborted", "ABORTED"),
        ("stage_non_blocking", "SUCCESS_WITH_WARNINGS"),
    ],
)
def test_pipeline_aggregation(tmp_path: Path, setup: str, expected: str) -> None:
    pipeline = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    if setup == "success":
        pipeline.add_child(year=2024, run_id="r1", status="SUCCESS")
    elif setup == "child_warning":
        pipeline.add_child(year=2024, run_id="r1", status="SUCCESS_WITH_WARNINGS")
    elif setup == "child_failed":
        pipeline.add_child(year=2024, run_id="r1", status="FAILED")
    elif setup == "child_aborted":
        pipeline.add_child(year=2024, run_id="r1", status="ABORTED")
    elif setup == "stage_failed":
        pipeline.record_stage(
            "mart_multi_year", execution="SUCCESS", validation="FAILED", publication="NOT_PUBLISHED"
        )
    elif setup == "stage_not_published":
        pipeline.record_stage(
            "mart_multi_year", execution="SUCCESS", validation="PASSED", publication="NOT_PUBLISHED"
        )
    elif setup == "stage_aborted":
        pipeline.record_stage(
            "mart_multi_year",
            execution="ABORTED",
            validation="NOT_RUN",
            publication="NOT_PUBLISHED",
        )
    elif setup == "stage_non_blocking":
        pipeline.record_stage(
            "mart_multi_year",
            execution="SUCCESS",
            validation="FAILED",
            publication="NOT_PUBLISHED",
            failure_kind="non_blocking",
        )
    assert pipeline.finish()["status"] == expected


def test_pipeline_readers_and_legacy_list_runs_ignore_pipeline(tmp_path: Path) -> None:
    year_ctx = RunContext("demo", 2030, root=tmp_path)
    year_ctx.complete_run()
    pipeline = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    pipeline.add_child(year=2030, run_id=year_ctx.run_id, status="SUCCESS")
    pipeline.finish()

    read = read_pipeline_run(tmp_path, "demo", pipeline.pipeline_run_id)
    assert read["record_type"] == "pipeline_run"
    assert latest_pipeline_run(tmp_path, "demo")["pipeline_run_id"] == pipeline.pipeline_run_id

    dataset_records = list_runs(get_run_dir_dataset(tmp_path, "demo"))
    assert len(dataset_records) == 1
    assert dataset_records[0]["year"] == 2030
    assert "record_type" not in dataset_records[0]


def test_run_pipeline_records_parent_and_year_children(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path, years=[2024, 2025])
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "passed"
    pipeline_id = results["pipeline_run_id"]
    record = read_pipeline_run(root, "demo", pipeline_id)
    assert record["status"] == "SUCCESS"
    assert record["steps"] == ["all"]
    assert {c["year"] for c in record["children"]} == {2024, 2025}
    assert all(c["kind"] == "year_run" for c in record["children"])
    assert all(c["status"] == "SUCCESS" for c in record["children"])
    assert {s["name"] for s in record["stages"]} == {"config_check"}
    assert "validations" not in record
    for child in record["children"]:
        child_path = root / child["path"]
        child_record = json.loads(child_path.read_text(encoding="utf-8"))
        assert child_record["pipeline_run_id"] == pipeline_id


def test_run_pipeline_failure_keeps_failed_child_and_parent(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path, required_columns=["valore", "colonna_mancante"])
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert record["children"][0]["status"] == "FAILED"
    assert "validations" not in record
    assert not [s for s in record["stages"] if s["name"] in {"raw", "clean", "mart"}]


def test_run_pipeline_dry_run_records_dry_run_parent(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    results = cmd_run._run_pipeline(str(config_path), dry_run=True)
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "DRY_RUN"
    assert len(record["children"]) == 1
    assert record["children"][0]["status"] == "DRY_RUN"


def test_config_check_failure_records_failed_pipeline(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["dataset"]["years"] = []
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    assert record["children"] == []
    stage = next(s for s in record["stages"] if s["name"] == "config_check")
    assert stage["validation"] == "FAILED"


def test_multi_year_validation_failure_records_dataset_stage(tmp_path: Path) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        years=[2024, 2025],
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

    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    multi = [s for s in record["stages"] if s["name"] == "mart_multi_year"]
    assert len(multi) == 1
    assert multi[0]["execution"] == "SUCCESS"
    assert multi[0]["validation"] == "FAILED"
    assert multi[0]["publication"] == "NOT_PUBLISHED"
    # la validazione fallita non pubblica metadata
    assert not (root / "data" / "mart" / "demo" / "metadata.json").exists()


def test_multi_year_success_links_flat_metadata_to_pipeline(tmp_path: Path) -> None:
    config_path, root = _write_dataset(
        tmp_path,
        years=[2024, 2025],
        mart_tables=[{"name": "totale", "sql": "sql/mart.sql", "years": [2024, 2025]}],
    )
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "passed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "SUCCESS"
    multi = [s for s in record["stages"] if s["name"] == "mart_multi_year"]
    assert multi and multi[0]["publication"] == "PUBLISHED"
    flat_meta = json.loads((root / "data" / "mart" / "demo" / "metadata.json").read_text())
    assert flat_meta["pipeline_run_id"] == results["pipeline_run_id"]
    child_record = json.loads((root / record["children"][0]["path"]).read_text(encoding="utf-8"))
    assert child_record["layers"]["mart"]["status"] == "NOT_RUN"
    assert child_record["validations"]["mart"]["passed"] is True


def test_support_dataset_gets_linkable_pipeline_run(tmp_path: Path) -> None:
    candidate_dir = tmp_path / "candidate"
    support_dir = tmp_path / "support_ds"
    cand_cfg, cand_root = _write_dataset(candidate_dir, name="candidate")
    support_cfg, support_root = _write_dataset(support_dir, name="support_ds")
    config = yaml.safe_load(cand_cfg.read_text(encoding="utf-8"))
    config["support"] = [
        {
            "name": "sup",
            "type": "dataset",
            "config": str(support_cfg),
            "years": [2024],
        }
    ]
    cand_cfg.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = cmd_run._run_pipeline(str(cand_cfg), dry_run=False)
    assert results["status"] == "passed"
    candidate_pipe = read_pipeline_run(cand_root, "candidate", results["pipeline_run_id"])
    assert candidate_pipe["status"] == "SUCCESS"
    support_children = [
        c for c in candidate_pipe["children"] if c.get("kind") == "support_pipeline"
    ]
    assert len(support_children) == 1
    support_id = support_children[0]["pipeline_run_id"]
    support_pipe = read_pipeline_run(support_root, "support_ds", support_id)
    assert support_pipe["status"] == "SUCCESS"
    assert support_pipe["parent_pipeline_run_id"] == candidate_pipe["pipeline_run_id"]
    assert [c["year"] for c in support_pipe["children"]] == [2024]
    support_child = json.loads((support_root / support_pipe["children"][0]["path"]).read_text())
    assert support_child["pipeline_run_id"] == support_id


def test_step_commands_and_python_run_record_pipeline(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    runner = CliRunner()
    for step in ("raw", "clean", "mart"):
        result = runner.invoke(app, ["run", step, "--config", str(config_path), "--year", "2024"])
        assert result.exit_code == 0, result.output
    records = list_pipeline_runs(root, "demo")
    assert len(records) == 3
    assert {r["steps"][0] for r in records} == {"raw", "clean", "mart"}

    config_path2, root2 = _write_dataset(tmp_path / "py", name="demo_py")
    cmd_run.run(step="all", config=str(config_path2))
    py_records = list_pipeline_runs(root2, "demo_py")
    assert len(py_records) == 1
    assert py_records[0]["status"] == "SUCCESS"


def test_inspect_runs_exposes_pipeline_run_and_readiness_pipeline(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    pipeline_id = results["pipeline_run_id"]
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "inspect",
            "runs",
            "--config",
            str(config_path),
            "--pipeline-run-id",
            pipeline_id,
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["pipeline_run_id"] == pipeline_id
    assert payload["status"] == "SUCCESS"

    inspect_summary = runner.invoke(
        app, ["inspect", "-c", str(config_path), "-y", "2024", "--json"]
    )
    assert inspect_summary.exit_code == 0, inspect_summary.output
    summary_payload = json.loads(inspect_summary.output)
    assert summary_payload["pipeline_run"]["pipeline_run_id"] == pipeline_id


def test_readiness_config_valid_uses_config_check(tmp_path: Path, monkeypatch) -> None:
    from toolkit.domain import preflight, readiness

    config_path, _root = _write_dataset(tmp_path)
    monkeypatch.setattr(
        preflight,
        "run_config_check",
        lambda cfg, path: {"ok": False, "errors": ["config rotta"], "warnings": []},
    )
    review = readiness.review_readiness(str(config_path), 2024)
    config_check = next(c for c in review["checks"] if c["check"] == "config_valid")
    assert config_check["ok"] is False
    assert "config rotta" in config_check["detail"]


def test_pipeline_old_running_not_closed_automatically(tmp_path: Path) -> None:
    pipeline_dir = get_pipeline_run_dir(tmp_path, "demo")
    pipeline_dir.mkdir(parents=True)
    old_started = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    orphan = pipeline_dir / "20200101T000000Z_deadbeef.json"
    orphan.write_text(
        json.dumps(
            {
                "record_type": "pipeline_run",
                "record_schema_version": 1,
                "pipeline_run_id": "20200101T000000Z_deadbeef",
                "dataset": "demo",
                "status": "RUNNING",
                "started_at": old_started,
            }
        ),
        encoding="utf-8",
    )
    before = orphan.read_bytes()
    PipelineRunContext("demo", root=tmp_path, steps=["all"])
    assert orphan.read_bytes() == before


def test_step_marks_unrequested_layers_not_run(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    runner = CliRunner()
    expected = {
        "raw": {"raw": "SUCCESS", "clean": "NOT_RUN", "mart": "NOT_RUN"},
        "clean": {"raw": "NOT_RUN", "clean": "SUCCESS", "mart": "NOT_RUN"},
        "mart": {"raw": "NOT_RUN", "clean": "NOT_RUN", "mart": "SUCCESS"},
    }
    for step in ("raw", "clean", "mart"):
        result = runner.invoke(app, ["run", step, "--config", str(config_path), "--year", "2024"])
        assert result.exit_code == 0, result.output
        pipeline = latest_pipeline_run(root, "demo")
        child = pipeline["children"][0]
        child_record = json.loads((root / child["path"]).read_text(encoding="utf-8"))
        layer_statuses = {
            layer: child_record["layers"][layer]["status"] for layer in ("raw", "clean", "mart")
        }
        assert layer_statuses == expected[step]


def test_dry_run_marks_layers_not_run(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    results = cmd_run._run_pipeline(str(config_path), dry_run=True)
    pipeline = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    child = json.loads((root / pipeline["children"][0]["path"]).read_text(encoding="utf-8"))
    assert child["status"] == "DRY_RUN"
    assert {layer: child["layers"][layer]["status"] for layer in ("raw", "clean", "mart")} == {
        "raw": "NOT_RUN",
        "clean": "NOT_RUN",
        "mart": "NOT_RUN",
    }


def test_failed_step_marks_remaining_layers_skipped(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path, required_columns=["valore", "colonna_mancante"])
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    pipeline = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    child = json.loads((root / pipeline["children"][0]["path"]).read_text(encoding="utf-8"))
    assert child["status"] == "FAILED"
    assert child["layers"]["clean"]["status"] == "FAILED"
    assert child["layers"]["mart"]["status"] == "SKIPPED"


def test_inspect_runs_lists_pipeline_only_without_year_runs(tmp_path: Path) -> None:
    config_path, root = _write_dataset(tmp_path)
    pipeline = PipelineRunContext("demo", root=root, steps=["clean"])
    pipeline.record_stage(
        "config_check",
        execution="SUCCESS",
        validation="FAILED",
        publication="NOT_APPLICABLE",
        error="config rotta",
    )
    pipeline.finish(status="FAILED", error="config rotta")

    runner = CliRunner()
    result = runner.invoke(app, ["inspect", "runs", "-c", str(config_path)])
    assert result.exit_code == 0, result.output
    assert pipeline.pipeline_run_id in result.output
    assert "Pipeline run recenti" in result.output


def test_non_blocking_multi_year_failure_respects_fail_on_error_false(tmp_path: Path) -> None:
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
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "passed"
    assert results["multi_year_mart"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "SUCCESS_WITH_WARNINGS"
    assert all(c["status"] == "SUCCESS" for c in record["children"])
    stage = next(s for s in record["stages"] if s["name"] == "mart_multi_year")
    assert stage["validation"] == "FAILED"
    assert stage["publication"] == "NOT_PUBLISHED"
    assert stage["failure_kind"] == "non_blocking"


def test_exception_outside_layer_marks_child_failed(tmp_path: Path, monkeypatch) -> None:
    config_path, root = _write_dataset(tmp_path)

    def _boom(*args, **kwargs):
        raise RuntimeError("boom dopo raw")

    monkeypatch.setattr(runtime, "scaffold_clean_after_raw", _boom)
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    child = json.loads((root / record["children"][0]["path"]).read_text(encoding="utf-8"))
    assert child["status"] == "FAILED"
    assert "boom dopo raw" in (child.get("error") or "")
    assert child["layers"]["clean"]["status"] == "SKIPPED"
    assert child["layers"]["mart"]["status"] == "SKIPPED"


def test_probe_exception_finalizes_parent_and_child(tmp_path: Path, monkeypatch) -> None:
    config_path, root = _write_dataset(tmp_path)

    def _boom(*args, **kwargs):
        raise RuntimeError("boom probe")

    monkeypatch.setattr(runtime, "run_probe", _boom)
    results = cmd_run._run_pipeline(str(config_path), step="probe", dry_run=False)
    assert results["status"] == "failed"
    record = read_pipeline_run(root, "demo", results["pipeline_run_id"])
    assert record["status"] == "FAILED"
    child = json.loads((root / record["children"][0]["path"]).read_text(encoding="utf-8"))
    assert child["status"] == "FAILED"
    assert "boom probe" in (child.get("error") or "")
    assert "RUNNING" not in {child["status"], record["status"]}


def test_stage_aborted_keeps_pipeline_aborted(tmp_path: Path) -> None:
    pipeline = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    pipeline.record_stage(
        "mart_multi_year",
        execution="ABORTED",
        validation="NOT_RUN",
        publication="NOT_PUBLISHED",
    )
    data = pipeline.finish()
    assert data["status"] == "ABORTED"
    assert data["failure_kind"] is None

    pipeline2 = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    pipeline2.record_stage(
        "mart_multi_year",
        execution="ABORTED",
        validation="NOT_RUN",
        publication="NOT_PUBLISHED",
    )
    pipeline2.abort(error="interrotto")
    assert pipeline2.to_dict()["status"] == "ABORTED"
