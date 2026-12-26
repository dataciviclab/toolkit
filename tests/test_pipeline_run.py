"""Test del contratto PipelineRun (blocco A — Fase 2.6)."""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from tests.contract_schemas import validate_pipeline_run_record
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    get_pipeline_run_dir,
    latest_pipeline_run,
    list_pipeline_runs,
    pipeline_run_path,
    read_pipeline_run,
)
from toolkit.core.run_context import RunContext
from toolkit.core.run_records import get_run_dir_dataset, list_runs

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _read(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def test_pipeline_run_creates_record_in_pipeline_dir(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    expected = tmp_path / "data" / "_runs" / "demo" / "_pipeline" / f"{ctx.pipeline_run_id}.json"
    assert ctx.path == expected
    assert expected.is_file()

    stored = _read(ctx.path)
    assert stored["record_type"] == "pipeline_run"
    assert stored["record_schema_version"] == 1
    assert stored["pipeline_run_id"] == ctx.pipeline_run_id
    assert stored["dataset"] == "demo"
    assert stored["steps"] == ["all"]
    assert stored["status"] == "RUNNING"
    assert stored["finished_at"] is None
    assert stored["children"] == []
    assert stored["stages"] == []
    assert validate_pipeline_run_record(stored) == []


def test_pipeline_run_child_and_stage_lifecycle(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(
        year=2024,
        run_id="20261225T000000Z_11111111",
        status="SUCCESS",
    )
    ctx.record_stage(
        "mart_multi_year",
        validation="FAILED",
        execution="SUCCESS",
        publication="NOT_PUBLISHED",
        error="required_columns violata",
        validation_summary={"passed": False, "errors_count": 1},
    )
    data = ctx.finish()

    assert data["status"] == "FAILED"
    assert data["error"] is None
    stored = _read(ctx.path)
    assert validate_pipeline_run_record(stored) == []
    assert stored["status"] == "FAILED"
    assert stored["finished_at"] is not None
    assert stored["duration_seconds"] is not None
    assert stored["children"] == [
        {
            "kind": "year_run",
            "year": 2024,
            "run_id": "20261225T000000Z_11111111",
            "path": "data/_runs/demo/2024/20261225T000000Z_11111111.json",
            "status": "SUCCESS",
        }
    ]
    stage = stored["stages"][0]
    assert stage["name"] == "mart_multi_year"
    assert stage["validation"] == "FAILED"
    assert stage["publication"] == "NOT_PUBLISHED"
    assert stage["execution"] == "SUCCESS"
    assert stage["error"] == "required_columns violata"
    assert stage["validation_summary"] == {"passed": False, "errors_count": 1}


def test_child_and_stage_upsert_non_duplica(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    child = {"year": 2024, "run_id": "r1"}
    ctx.add_child(status="RUNNING", **child)
    ctx.add_child(status="SUCCESS", **child)
    ctx.record_stage("multi_year", execution="SUCCESS", validation="NOT_RUN")
    ctx.record_stage(
        "multi_year",
        execution="SUCCESS",
        validation="FAILED",
        publication="NOT_PUBLISHED",
    )
    stored = ctx.to_dict()
    assert len(stored["children"]) == 1
    assert stored["children"][0]["status"] == "SUCCESS"
    assert len(stored["stages"]) == 1
    assert stored["stages"][0]["validation"] == "FAILED"


@pytest.mark.parametrize(
    ("setup", "expected"),
    [
        ("success", "SUCCESS"),
        ("child_warning", "SUCCESS_WITH_WARNINGS"),
        ("child_failed", "FAILED"),
        ("child_aborted", "ABORTED"),
        ("execution_failed", "FAILED"),
        ("validation_failed", "FAILED"),
    ],
)
def test_finish_aggregates_children_and_stages(tmp_path: Path, setup: str, expected: str) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    if setup == "success":
        ctx.add_child(year=2024, run_id="r1", status="SUCCESS")
    elif setup == "child_warning":
        ctx.add_child(year=2024, run_id="r1", status="SUCCESS_WITH_WARNINGS")
    elif setup == "child_failed":
        ctx.add_child(year=2024, run_id="r1", status="FAILED")
    elif setup == "child_aborted":
        ctx.add_child(year=2024, run_id="r1", status="ABORTED")
    elif setup == "execution_failed":
        ctx.record_stage("stage_x", execution="FAILED", validation="NOT_RUN")
    elif setup == "validation_failed":
        ctx.record_stage("stage_x", execution="SUCCESS", validation="FAILED")
    assert ctx.finish()["status"] == expected


def test_abort_e_dry_run(tmp_path: Path) -> None:
    aborted = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    aborted.abort(error="interrotto")
    data = aborted.to_dict()
    assert data["status"] == "ABORTED"
    assert data["error"] == "interrotto"
    assert validate_pipeline_run_record(data) == []

    dry = PipelineRunContext("demo", root=tmp_path, steps=["all"], smoke=True)
    dry.mark_dry_run()
    data = dry.to_dict()
    assert data["status"] == "DRY_RUN"
    assert data["smoke"] is True
    assert validate_pipeline_run_record(data) == []


def test_record_stage_valida_enum(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    with pytest.raises(ValueError, match="execution non valido"):
        ctx.record_stage("x", execution="OK")
    with pytest.raises(ValueError, match="publication non valido"):
        ctx.record_stage("x", publication="DONE")
    with pytest.raises(ValueError, match="status figlio non valido"):
        ctx.add_child(year=2024, run_id="r1", status="OK")


def test_read_list_e_latest_pipeline_runs(tmp_path: Path) -> None:
    first = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    first.finish()
    second = PipelineRunContext("demo", root=tmp_path, steps=["raw"])
    second.add_child(year=2024, run_id="r1", status="SUCCESS")
    second.finish()

    read = read_pipeline_run(tmp_path, "demo", first.pipeline_run_id)
    assert read["pipeline_run_id"] == first.pipeline_run_id

    listed = list_pipeline_runs(tmp_path, "demo")
    assert {r["pipeline_run_id"] for r in listed} == {
        first.pipeline_run_id,
        second.pipeline_run_id,
    }
    assert latest_pipeline_run(tmp_path, "demo")["pipeline_run_id"] == second.pipeline_run_id
    assert pipeline_run_path(tmp_path, "demo", first.pipeline_run_id).is_file()

    with pytest.raises(FileNotFoundError, match="Pipeline run record not found"):
        read_pipeline_run(tmp_path, "demo", "inesistente")
    with pytest.raises(FileNotFoundError, match="No pipeline run records"):
        latest_pipeline_run(tmp_path / "vuoto", "demo")


def test_legacy_list_runs_ignora_pipeline(tmp_path: Path) -> None:
    year_ctx = RunContext("demo", 2030, root=tmp_path)
    year_ctx.complete_run()
    pipe = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    pipe.add_child(year=2030, run_id=year_ctx.run_id, status="SUCCESS")
    pipe.finish()

    dataset_records = list_runs(get_run_dir_dataset(tmp_path, "demo"))
    assert len(dataset_records) == 1
    assert dataset_records[0]["year"] == 2030
    assert "record_type" not in dataset_records[0]
    assert len(list_pipeline_runs(tmp_path, "demo")) == 1


def test_pipeline_running_vecchio_non_viene_chiuso_automaticamente(tmp_path: Path) -> None:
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
    payload = json.loads(orphan.read_text(encoding="utf-8"))
    assert payload["status"] == "RUNNING"
    assert payload.get("finished_at") is None


@pytest.mark.parametrize(
    ("stage_kwargs", "expected", "expected_failure_kind"),
    [
        (
            {
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "PUBLISHED",
            },
            "SUCCESS",
            None,
        ),
        (
            {
                "execution": "SUCCESS",
                "validation": "FAILED",
                "publication": "NOT_PUBLISHED",
            },
            "FAILED",
            "blocking",
        ),
        (
            {
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "NOT_PUBLISHED",
            },
            "FAILED",
            "blocking",
        ),
        (
            {
                "execution": "FAILED",
                "validation": "NOT_RUN",
                "publication": "NOT_PUBLISHED",
            },
            "FAILED",
            "blocking",
        ),
        (
            {
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "PUBLISHED",
                "failure_kind": "non_blocking",
                "error": "warning non bloccante",
            },
            "SUCCESS_WITH_WARNINGS",
            "non_blocking",
        ),
    ],
)
def test_aggregazione_stage_esplicita(
    tmp_path: Path, stage_kwargs: dict, expected: str, expected_failure_kind: str | None
) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.record_stage("stage_x", **stage_kwargs)
    data = ctx.finish()
    assert data["status"] == expected
    assert data["failure_kind"] == expected_failure_kind
    stage = data["stages"][0]
    assert stage["failure_kind"] == expected_failure_kind
    assert validate_pipeline_run_record(data) == []


def test_non_blocking_incoerente_con_stage_fallito(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    with pytest.raises(ValueError, match="failure_kind non_blocking incoerente"):
        ctx.record_stage(
            "x",
            execution="SUCCESS",
            validation="PASSED",
            publication="NOT_PUBLISHED",
            failure_kind="non_blocking",
        )


def test_precedenza_failed_aborted_warning_success(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="a", status="ABORTED")
    ctx.add_child(year=2025, run_id="b", status="FAILED")
    assert ctx.finish()["status"] == "FAILED"

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="a", status="ABORTED")
    ctx.add_child(year=2025, run_id="b", status="SUCCESS_WITH_WARNINGS")
    data = ctx.finish()
    assert data["status"] == "ABORTED"
    assert data["failure_kind"] is None

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="a", status="SUCCESS_WITH_WARNINGS")
    data = ctx.finish()
    assert data["status"] == "SUCCESS_WITH_WARNINGS"
    assert data["failure_kind"] == "non_blocking"


def test_finish_non_puo_degradare_a_success(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.record_stage(
        "clean",
        execution="SUCCESS",
        validation="PASSED",
        publication="NOT_PUBLISHED",
    )
    data = ctx.finish(status="SUCCESS")
    assert data["status"] == "FAILED"
    assert data["failure_kind"] == "blocking"


def test_finish_idempotente_non_modifica_record_concluso(tmp_path: Path) -> None:
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    first = ctx.finish(status="FAILED", error="primo")
    before = ctx.path.read_text(encoding="utf-8")
    second = ctx.finish(status="SUCCESS")
    assert second["status"] == "FAILED"
    assert second["failure_kind"] == "blocking"
    assert second["finished_at"] == first["finished_at"]
    assert second["error"] == "primo"
    assert ctx.path.read_text(encoding="utf-8") == before


def test_finish_con_save_fallito_resta_running_e_ritentabile(tmp_path: Path, monkeypatch) -> None:
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    real_write = pr.write_run_record

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        ctx.finish(status="FAILED", error="x")
    assert ctx.status == "RUNNING"
    assert ctx.finished_at is None
    assert ctx.error is None
    disk = read_pipeline_run(tmp_path, "demo", ctx.pipeline_run_id)
    assert disk["status"] == "RUNNING"

    monkeypatch.setattr(pr, "write_run_record", real_write)
    data = ctx.finish(status="FAILED", error="x")
    assert data["status"] == "FAILED"
    assert read_pipeline_run(tmp_path, "demo", ctx.pipeline_run_id)["status"] == "FAILED"


def test_finalize_pipeline_on_error_noop_su_record_concluso(tmp_path: Path) -> None:
    from toolkit.core.pipeline_run import finalize_pipeline_on_error

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.finish(status="SUCCESS")
    before = ctx.path.read_text(encoding="utf-8")
    finalize_pipeline_on_error(ctx, RuntimeError("tardi"))
    assert ctx.path.read_text(encoding="utf-8") == before


@pytest.mark.parametrize(
    ("legacy_status", "expected_failure_kind"),
    [("FAILED", "blocking"), ("SUCCESS_WITH_WARNINGS", "non_blocking"), ("SUCCESS", None)],
)
def test_reader_compatibile_con_record_legacy_senza_failure_kind(
    tmp_path: Path, legacy_status: str, expected_failure_kind: str | None
) -> None:
    from toolkit.core.pipeline_run import get_pipeline_run_dir
    from toolkit.core.run_records import write_run_record

    pipeline_dir = get_pipeline_run_dir(tmp_path, "demo")
    legacy = {
        "record_type": "pipeline_run",
        "record_schema_version": 1,
        "pipeline_run_id": "legacy1",
        "dataset": "demo",
        "toolkit_version": "1.53.0",
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:01+00:00",
        "duration_seconds": 1.0,
        "status": legacy_status,
        "error": None,
        "smoke": False,
        "steps": ["all"],
        "children": [],
        "stages": [],
        "validations": {},
    }
    write_run_record(pipeline_dir, "legacy1", legacy)

    record = read_pipeline_run(tmp_path, "demo", "legacy1")
    assert record["failure_kind"] == expected_failure_kind
    assert validate_pipeline_run_record(record) == []
    listed = list_pipeline_runs(tmp_path, "demo")
    assert listed[0]["failure_kind"] == expected_failure_kind
