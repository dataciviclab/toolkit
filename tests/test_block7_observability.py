"""Blocco 7 — observability pipeline: inspect runs, registry last_pipeline_run, errori CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from tests.helpers import write_parquet
from toolkit.cli.app import app
from toolkit.core.pipeline_run import PipelineRunContext
from toolkit.core.publication import PUBLICATION_MARKER
from toolkit.core.run_context import RunContext
from toolkit.registry.builders import build_registry
from toolkit.registry.layout import RepoLayout
from toolkit.registry.runs import last_pipeline_run

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _base_config(root: Path) -> dict:
    return {
        "root": str(root),
        "dataset": {"name": "demo", "years": [2024]},
        "raw": {
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {"path": "dummy.csv"},
                }
            ]
        },
        "clean": {"sql": "sql/clean.sql"},
    }


def _write_config(tmp_path: Path, name: str = "demo") -> tuple[Path, Path]:
    root = tmp_path / "out"
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql" / "clean.sql").write_text("SELECT 1 AS x", encoding="utf-8")
    data = _base_config(root)
    data["dataset"]["name"] = name
    cfg = tmp_path / "dataset.yml"
    cfg.write_text(yaml.safe_dump(data, sort_keys=False), encoding="utf-8")
    return cfg, root


def test_inspect_runs_lists_annual_and_pipeline_and_details(tmp_path: Path) -> None:
    cfg, root = _write_config(tmp_path)
    annual = RunContext("demo", 2024, root=root)
    annual.complete_run()
    pipeline = PipelineRunContext("demo", root=root, steps=["all"])
    pipeline.add_child(
        year=2024,
        run_id=annual.run_id,
        status="SUCCESS",
        path=f"data/_runs/demo/2024/{annual.run_id}.json",
    )
    pipeline.record_stage(
        "raw", year=2024, execution="SUCCESS", validation="PASSED", publication="PUBLISHED"
    )
    pipeline.finish()

    runner = CliRunner()
    listed = runner.invoke(app, ["inspect", "runs", "-c", str(cfg), "--json"])
    assert listed.exit_code == 0, listed.output
    records = json.loads(listed.output)
    ids = {r.get("run_id") or r.get("pipeline_run_id") for r in records}
    assert annual.run_id in ids
    assert pipeline.pipeline_run_id in ids
    pipe_entry = next(r for r in records if r.get("record_type") == "pipeline_run")
    assert pipe_entry["stages"]

    human = runner.invoke(app, ["inspect", "runs", "-c", str(cfg)])
    assert human.exit_code == 0, human.output
    assert pipeline.pipeline_run_id in human.output
    assert annual.run_id[:12] in human.output
    assert "Pipeline run recenti" in human.output

    annual_detail = runner.invoke(
        app, ["inspect", "runs", "-c", str(cfg), "--run-id", annual.run_id, "--json"]
    )
    assert annual_detail.exit_code == 0, annual_detail.output
    assert json.loads(annual_detail.output)["run_id"] == annual.run_id

    pipeline_by_run_id = runner.invoke(
        app, ["inspect", "runs", "-c", str(cfg), "--run-id", pipeline.pipeline_run_id]
    )
    assert pipeline_by_run_id.exit_code == 0, pipeline_by_run_id.output
    assert "pipeline_run_id:" in pipeline_by_run_id.output
    assert "stages (1):" in pipeline_by_run_id.output
    assert "children (1):" in pipeline_by_run_id.output

    pipeline_detail = runner.invoke(
        app,
        [
            "inspect",
            "runs",
            "-c",
            str(cfg),
            "--pipeline-run-id",
            pipeline.pipeline_run_id,
            "--json",
        ],
    )
    assert pipeline_detail.exit_code == 0, pipeline_detail.output
    assert json.loads(pipeline_detail.output)["pipeline_run_id"] == pipeline.pipeline_run_id


def test_inspect_runs_legacy_dataset_without_pipeline(tmp_path: Path) -> None:
    cfg, root = _write_config(tmp_path)
    annual = RunContext("demo", 2024, root=root)
    annual.complete_run()
    runner = CliRunner()
    result = runner.invoke(app, ["inspect", "runs", "-c", str(cfg), "--json"])
    assert result.exit_code == 0, result.output
    records = json.loads(result.output)
    assert [r["run_id"] for r in records] == [annual.run_id]
    human = runner.invoke(app, ["inspect", "runs", "-c", str(cfg)])
    assert human.exit_code == 0, human.output
    assert "Pipeline run recenti" not in human.output
    assert "demo/2024" in human.output


def _write_pipeline_record(
    root: Path, *, status: str = "SUCCESS", dataset: str = "my_dataset"
) -> dict:
    run_id = "20260101T000000Z_aaaaaaaa"
    record = {
        "record_type": "pipeline_run",
        "record_schema_version": 1,
        "pipeline_run_id": run_id,
        "dataset": dataset,
        "toolkit_version": "1.53.0",
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:05+00:00",
        "duration_seconds": 5.0,
        "status": status,
        "failure_kind": "blocking" if status == "FAILED" else None,
        "error": "boom" if status == "FAILED" else None,
        "smoke": False,
        "steps": ["all"],
        "children": [
            {
                "kind": "year_run",
                "year": 2024,
                "run_id": "annual1",
                "path": "data/_runs/my_dataset/2024/annual1.json",
                "status": "SUCCESS",
            },
            {
                "kind": "year_run",
                "year": 2025,
                "run_id": "annual2",
                "path": "data/_runs/my_dataset/2025/annual2.json",
                "status": "SUCCESS",
            },
        ],
        "stages": [],
        "validations": {},
    }
    p = root / "data" / "_runs" / dataset / "_pipeline" / f"{run_id}.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(record), encoding="utf-8")
    return record


def _registry_repo(tmp_path: Path, *, pipeline_status: str | None = "FAILED") -> RepoLayout:
    repo = tmp_path
    ds_dir = repo / "datasets" / "my-dataset"
    ds_dir.mkdir(parents=True)
    (ds_dir / "dataset.yml").write_text(
        yaml.safe_dump(
            {
                "root": "../../out",
                "schema_version": 1,
                "dataset": {
                    "name": "my_dataset",
                    "source_id": "src1",
                    "tags": ["test"],
                    "category": "economia",
                    "years": [2024, 2025],
                },
                "raw": {"sources": [{"type": "local_file", "args": {"path": "unused.csv"}}]},
                "clean": {"sql": "sql/clean.sql"},
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    (ds_dir / "sql").mkdir()
    (ds_dir / "sql" / "clean.sql").write_text("SELECT 1", encoding="utf-8")
    out = repo / "out"
    for year in (2024, 2025):
        p = out / "data" / "clean" / "my_dataset" / str(year) / f"my_dataset_{year}_clean.parquet"
        p.parent.mkdir(parents=True, exist_ok=True)
        write_parquet(p, "CREATE TABLE t AS SELECT 1 AS x")
    run_dir = out / "data" / "_runs" / "my_dataset" / "2024"
    run_dir.mkdir(parents=True, exist_ok=True)
    (run_dir / "annual1.json").write_text(
        json.dumps(
            {
                "dataset": "my_dataset",
                "year": 2024,
                "run_id": "annual1",
                "status": "SUCCESS",
                "started_at": "2026-01-01T00:00:00+00:00",
                "finished_at": "2026-01-01T00:00:02+00:00",
            }
        ),
        encoding="utf-8",
    )
    if pipeline_status is not None:
        _write_pipeline_record(out, status=pipeline_status)
    return RepoLayout(
        repo_root=repo,
        dataset_dirs=("datasets",),
        source_repo="dataciviclab/test",
    )


def test_registry_last_pipeline_run_parent_authoritative_and_schema_valid(tmp_path: Path) -> None:
    layout = _registry_repo(tmp_path, pipeline_status="FAILED")
    result = build_registry(layout)
    assert result["errors"]["registry"]["validation"] == []
    ds = next(d for d in result["registry"]["datasets"] if d["slug"] == "my_dataset")
    block = ds["last_pipeline_run"]
    assert block == {
        "pipeline_run_id": "20260101T000000Z_aaaaaaaa",
        "at": "2026-01-01T00:00:00+00:00",
        "status": "FAILED",
        "years": [2024, 2025],
    }
    # il padre FAILED non viene reinterpretato dai child SUCCESS
    assert ds["last_run"]["status"] == "SUCCESS"


def test_registry_last_pipeline_run_projection_and_preservation(tmp_path: Path) -> None:
    assert last_pipeline_run(None) is None
    assert last_pipeline_run({"status": "SUCCESS", "started_at": "x"}) is None
    assert last_pipeline_run(
        {
            "pipeline_run_id": "p1",
            "status": "SUCCESS",
            "started_at": "2026-01-01T00:00:00Z",
            "children": [{"year": 2024}, {"year": 2023}, {"year": "x"}, {"year": True}],
        }
    ) == {
        "pipeline_run_id": "p1",
        "at": "2026-01-01T00:00:00Z",
        "status": "SUCCESS",
        "years": [2023, 2024],
    }

    layout = _registry_repo(tmp_path, pipeline_status=None)
    existing = {
        "schema_version": 2,
        "datasets": [
            {
                "slug": "my_dataset",
                "last_run": {"at": "2025-12-31T00:00:00Z", "year": 2024, "status": "SUCCESS"},
                "last_pipeline_run": {
                    "pipeline_run_id": "old-pipeline",
                    "at": "2025-12-31T00:00:00Z",
                    "status": "SUCCESS",
                    "years": [2024],
                },
            }
        ],
    }
    result = build_registry(layout, existing=existing)
    ds = next(d for d in result["registry"]["datasets"] if d["slug"] == "my_dataset")
    assert ds["last_pipeline_run"]["pipeline_run_id"] == "old-pipeline"


def _tampered_project(tmp_path: Path) -> Path:
    config_path, root = _write_config(tmp_path)
    clean_dir = root / "data" / "clean" / "demo" / "2024"
    clean_dir.mkdir(parents=True)
    parquet = clean_dir / "demo_2024_clean.parquet"
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS x")
    metadata = {
        "layer": "clean",
        "dataset": "demo",
        "year": 2024,
        PUBLICATION_MARKER: 1,
        "outputs": [
            {
                "file": parquet.name,
                "sha256": "0" * 64,
                "bytes": parquet.stat().st_size,
            }
        ],
    }
    (clean_dir / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    return config_path


def test_cli_publication_integrity_errors_are_clean(tmp_path: Path) -> None:
    cfg = _tampered_project(tmp_path)
    runner = CliRunner()
    invocations = [
        ["inspect", "config", "-c", str(cfg), "--layer", "clean", "--mode", "preview", "--json"],
        ["inspect", "config", "-c", str(cfg), "--layer", "clean", "--mode", "schema", "--json"],
        ["profile", "config", "-c", str(cfg), "--layer", "clean", "--json"],
        ["column-values", "-c", str(cfg), "--json"],
    ]
    for args in invocations:
        result = runner.invoke(app, args)
        assert result.exit_code != 0, f"{args}: {result.output}"
        combined = result.output
        assert "Traceback" not in combined, f"{args}: traceback leaked: {combined}"
        assert "incoerente" in combined.lower(), f"{args}: mesaggio poco chiaro: {combined}"


def test_registry_build_cli_publication_error_is_clean(tmp_path: Path) -> None:
    _registry_repo(tmp_path, pipeline_status=None)
    clean_file = (
        tmp_path
        / "out"
        / "data"
        / "clean"
        / "my_dataset"
        / "2024"
        / "my_dataset_2024_clean.parquet"
    )
    metadata = {
        "layer": "clean",
        "dataset": "my_dataset",
        "year": 2024,
        PUBLICATION_MARKER: 1,
        "outputs": [
            {
                "file": clean_file.name,
                "sha256": "0" * 64,
                "bytes": clean_file.stat().st_size,
            }
        ],
    }
    (clean_file.parent / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    runner = CliRunner()
    result = runner.invoke(app, ["registry", "build", "--repo", str(tmp_path)])
    assert result.exit_code != 0, result.output
    assert "Traceback" not in result.output
    assert "incoerente" in result.output.lower()
