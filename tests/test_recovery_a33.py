"""A3.3 — recovery esplicita e conservativa dei record RUNNING."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.helpers import make_dataset_yml
from toolkit.cli.app import app
from toolkit.core.pipeline_run import PipelineRunContext
from toolkit.core.recovery import (
    RecoveryError,
    list_running_records,
    recover_pipeline_run,
    recover_year_run,
)
from toolkit.core.run_context import RunContext
from toolkit.core.run_records import get_run_dir, write_run_record

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _project(tmp_path: Path):
    root = tmp_path / "out"
    cfg_path = make_dataset_yml(
        tmp_path / "dataset.yml",
        name="demo",
        root=root,
        mart_tables=[("mart_example", "sql/mart/mart_example.sql")],
    )
    return cfg_path, root


def _write_legacy_running(root: Path, dataset: str = "demo", year: int = 2024) -> Path:
    run_dir = get_run_dir(root, dataset, year)
    run_id = "legacy-running"
    write_run_record(
        run_dir,
        run_id,
        {
            "dataset": dataset,
            "year": year,
            "run_id": run_id,
            "started_at": "2026-01-01T00:00:00+00:00",
            "finished_at": None,
            "status": "RUNNING",
            "layers": {},
            "validations": {},
            "error": None,
        },
    )
    return run_dir / f"{run_id}.json"


def test_list_running_records_is_read_only_and_classifies_records(tmp_path: Path) -> None:
    _cfg_path, root = _project(tmp_path)
    current = RunContext("demo", 2024, root=root, pipeline_run_id="pipe-current")
    legacy_path = _write_legacy_running(root)
    pipeline = PipelineRunContext("demo", root=root, steps=["all"])
    terminal = RunContext("demo", 2024, root=root, pipeline_run_id="pipe-current")
    terminal.complete_run()
    finished_pipeline = PipelineRunContext("demo", root=root, steps=["raw"])
    finished_pipeline.finish()

    snapshots = {
        path: path.read_bytes()
        for path in [
            current.path,
            legacy_path,
            pipeline.path,
            terminal.path,
            finished_pipeline.path,
        ]
    }
    found = list_running_records(root, "demo")

    kinds = {(item["kind"], item["id"]) for item in found}
    assert kinds == {
        ("year_run", current.run_id),
        ("year_run", "legacy-running"),
        ("pipeline_run", pipeline.pipeline_run_id),
    }
    by_id = {item["id"]: item for item in found}
    assert by_id["legacy-running"]["legacy"] is True
    assert by_id["legacy-running"]["classification"] == "legacy_indeterminate"
    assert by_id[current.run_id]["legacy"] is False
    assert by_id[current.run_id]["classification"] == "indeterminate"
    assert by_id[pipeline.pipeline_run_id]["kind"] == "pipeline_run"
    assert by_id[pipeline.pipeline_run_id]["legacy"] is False
    assert all("chiusura automatica" in item["note"] for item in found)
    # la lettura/report non modifica alcun file
    for path, content in snapshots.items():
        assert path.read_bytes() == content


def test_recover_year_run_apply_and_terminal_noop(tmp_path: Path) -> None:
    _cfg_path, root = _project(tmp_path)
    first = RunContext("demo", 2024, root=root, pipeline_run_id="pipe")
    second = RunContext("demo", 2024, root=root, pipeline_run_id="pipe")
    first_payload_before = json.loads(first.path.read_text(encoding="utf-8"))

    preview = recover_year_run(
        root,
        "demo",
        first.run_id,
        year=2024,
        status="ABORTED",
        reason="processo morto durante raw",
        apply=False,
    )
    assert preview["applied"] is False
    assert preview["would_change"] is True
    assert preview["status"] == "ABORTED"
    assert json.loads(first.path.read_text(encoding="utf-8"))["status"] == "RUNNING"

    applied = recover_year_run(
        root,
        "demo",
        first.run_id,
        year=2024,
        status="ABORTED",
        reason="processo morto durante raw",
        apply=True,
    )
    assert applied["applied"] is True
    assert applied["changed"] is True
    stored = json.loads(first.path.read_text(encoding="utf-8"))
    assert stored["status"] == "ABORTED"
    assert stored["finished_at"] is not None
    assert stored["duration_seconds"] is not None
    assert "processo morto durante raw" in stored["error"]
    assert stored["recovery"]["from_status"] == "RUNNING"
    assert stored["recovery"]["to_status"] == "ABORTED"
    assert stored["recovery"]["reason"] == "processo morto durante raw"
    for key, value in first_payload_before.items():
        if key not in {"status", "finished_at", "duration_seconds", "error", "recovery"}:
            assert stored[key] == value
    # solo il target è stato toccato
    assert json.loads(second.path.read_text(encoding="utf-8"))["status"] == "RUNNING"

    # terminal immutabile: nessuna modifica anche con status diverso
    again = recover_year_run(
        root,
        "demo",
        first.run_id,
        year=2024,
        status="FAILED",
        reason="tentativo successivo",
        apply=True,
    )
    assert again["applied"] is False
    assert again["changed"] is False
    assert again["status"] == "ABORTED"
    assert any("già terminale" in warning for warning in again["warnings"])
    assert json.loads(first.path.read_text(encoding="utf-8"))["status"] == "ABORTED"

    with pytest.raises(RecoveryError, match="status di recovery non valido"):
        recover_year_run(root, "demo", second.run_id, year=2024, status="SUCCESS")
    with pytest.raises(RecoveryError):
        recover_year_run(root, "demo", "../escape", year=2024, apply=True)


def test_recover_pipeline_run_and_running_children_warning(tmp_path: Path) -> None:
    _cfg_path, root = _project(tmp_path)
    pipeline = PipelineRunContext("demo", root=root, steps=["all"])
    child = RunContext("demo", 2024, root=root, pipeline_run_id=pipeline.pipeline_run_id)
    pipeline.add_child(
        year=2024,
        run_id=child.run_id,
        status="RUNNING",
        path=f"data/_runs/demo/2024/{child.run_id}.json",
    )

    result = recover_pipeline_run(
        root,
        "demo",
        pipeline.pipeline_run_id,
        status="FAILED",
        reason="orchestratore interrotto",
        apply=True,
    )
    assert result["applied"] is True
    record = json.loads(pipeline.path.read_text(encoding="utf-8"))
    assert record["status"] == "FAILED"
    assert record["failure_kind"] == "blocking"
    assert record["finished_at"] is not None
    assert "orchestratore interrotto" in record["error"]
    assert record["recovery"]["to_status"] == "FAILED"
    assert any("child run ancora RUNNING" in warning for warning in result["warnings"])
    # il figlio non viene chiuso implicitamente
    assert json.loads(child.path.read_text(encoding="utf-8"))["status"] == "RUNNING"

    pipeline2 = PipelineRunContext("demo", root=root, steps=["mart"])
    result2 = recover_pipeline_run(
        root,
        "demo",
        pipeline2.pipeline_run_id,
        status="ABORTED",
        apply=True,
    )
    record2 = json.loads(pipeline2.path.read_text(encoding="utf-8"))
    assert record2["status"] == "ABORTED"
    assert record2["failure_kind"] is None
    assert result2["applied"] is True


def test_legacy_record_requires_explicit_allow_legacy(tmp_path: Path) -> None:
    _cfg_path, root = _project(tmp_path)
    legacy_path = _write_legacy_running(root)

    with pytest.raises(RecoveryError, match="legacy/indeterminato"):
        recover_year_run(
            root,
            "demo",
            "legacy-running",
            year=2024,
            status="ABORTED",
            apply=True,
        )
    assert json.loads(legacy_path.read_text(encoding="utf-8"))["status"] == "RUNNING"

    result = recover_year_run(
        root,
        "demo",
        "legacy-running",
        year=2024,
        status="ABORTED",
        reason="pulizia legacy esplicita",
        apply=True,
        allow_legacy=True,
    )
    assert result["applied"] is True
    assert any("legacy/indeterminato" in warning for warning in result["warnings"])
    assert json.loads(legacy_path.read_text(encoding="utf-8"))["status"] == "ABORTED"


def test_cli_recover_report_dry_run_apply(tmp_path: Path) -> None:
    cfg_path, root = _project(tmp_path)
    year_ctx = RunContext("demo", 2024, root=root, pipeline_run_id="pipe-cli")
    pipeline = PipelineRunContext("demo", root=root, steps=["all"])
    runner = CliRunner()

    report = runner.invoke(app, ["recover", "-c", str(cfg_path), "--json"], catch_exceptions=False)
    assert report.exit_code == 0, report.output
    payload = json.loads(report.output)
    assert payload["count"] == 2
    assert payload["policy"]["auto_close"] is False
    assert {item["kind"] for item in payload["running"]} == {"year_run", "pipeline_run"}
    # report CLI read-only
    assert json.loads(year_ctx.path.read_text())["status"] == "RUNNING"
    assert json.loads(pipeline.path.read_text())["status"] == "RUNNING"

    dry_run = runner.invoke(
        app,
        [
            "recover",
            "-c",
            str(cfg_path),
            "--run-id",
            year_ctx.run_id,
            "--year",
            "2024",
            "--reason",
            "test cli",
            "--json",
        ],
        catch_exceptions=False,
    )
    assert dry_run.exit_code == 0, dry_run.output
    dry_payload = json.loads(dry_run.output)
    assert dry_payload["applied"] is False
    assert dry_payload["would_change"] is True
    assert json.loads(year_ctx.path.read_text())["status"] == "RUNNING"

    applied = runner.invoke(
        app,
        [
            "recover",
            "-c",
            str(cfg_path),
            "--run-id",
            year_ctx.run_id,
            "--status",
            "ABORTED",
            "--reason",
            "test cli",
            "--apply",
            "--json",
        ],
        catch_exceptions=False,
    )
    assert applied.exit_code == 0, applied.output
    applied_payload = json.loads(applied.output)
    assert applied_payload["applied"] is True
    assert applied_payload["year"] == 2024
    assert json.loads(year_ctx.path.read_text())["status"] == "ABORTED"

    pipeline_apply = runner.invoke(
        app,
        [
            "recover",
            "-c",
            str(cfg_path),
            "--pipeline-run-id",
            pipeline.pipeline_run_id,
            "--status",
            "FAILED",
            "--reason",
            "test pipeline",
            "--apply",
            "--json",
        ],
        catch_exceptions=False,
    )
    assert pipeline_apply.exit_code == 0, pipeline_apply.output
    assert json.loads(pipeline_apply.output)["applied"] is True
    stored_pipeline = json.loads(pipeline.path.read_text())
    assert stored_pipeline["status"] == "FAILED"
    assert stored_pipeline["failure_kind"] == "blocking"

    missing = runner.invoke(
        app,
        [
            "recover",
            "-c",
            str(cfg_path),
            "--run-id",
            "inesistente",
            "--year",
            "2024",
            "--apply",
        ],
        catch_exceptions=False,
    )
    assert missing.exit_code == 1
    assert "non trovato" in missing.output


def test_recovered_year_child_clears_parent_running_warning(tmp_path: Path) -> None:
    _cfg_path, root = _project(tmp_path)
    pipeline = PipelineRunContext("demo", root=root, steps=["all"])
    child = RunContext("demo", 2024, root=root, pipeline_run_id=pipeline.pipeline_run_id)
    child_rel = f"data/_runs/demo/2024/{child.run_id}.json"
    pipeline.add_child(
        year=2024,
        run_id=child.run_id,
        status="RUNNING",
        path=child_rel,
    )

    report = list_running_records(root, "demo")
    pipeline_report = next(item for item in report if item["kind"] == "pipeline_run")
    assert pipeline_report["children_running"] == 1

    recovered_child = recover_year_run(
        root,
        "demo",
        child.run_id,
        year=2024,
        status="ABORTED",
        reason="child interrotto",
        apply=True,
    )
    assert recovered_child["applied"] is True

    report_after = list_running_records(root, "demo")
    pipeline_after = next(item for item in report_after if item["kind"] == "pipeline_run")
    assert pipeline_after["children_running"] == 0

    recovered_parent = recover_pipeline_run(
        root,
        "demo",
        pipeline.pipeline_run_id,
        status="FAILED",
        reason="padre interrotto",
        apply=True,
    )
    assert recovered_parent["applied"] is True
    assert not any("child run ancora RUNNING" in w for w in recovered_parent["warnings"])
