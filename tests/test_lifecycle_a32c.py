"""A3.2.c — Contract test: nessuna chiusura automatica dei record RUNNING.

Verifica che la lettura/enumerazione e la costruzione di nuovi contesti non
modifichino record esistenti sulla sola base dell'età, di timestamp mancanti o
ambigui. Non richiede ancora una recovery sostitutiva.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from toolkit.core.pipeline_run import (
    PipelineRunContext,
    get_pipeline_run_dir,
    list_pipeline_runs,
    read_pipeline_run,
)
from toolkit.core.run_context import RunContext
from toolkit.core.run_records import get_run_dir, list_runs, read_run_record

pytestmark = pytest.mark.contract


def _old_started() -> str:
    return (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()


def _year_payload(*, started_at: str | None = _old_started(), naive: bool = False) -> dict:
    if naive and started_at is not None:
        started_at = started_at.replace("+00:00", "")
    return {
        "dataset": "ds",
        "year": 2024,
        "run_id": "old-run",
        "started_at": started_at,
        "finished_at": None,
        "status": "RUNNING",
        "layers": {
            "raw": {"status": "PENDING", "started_at": None, "finished_at": None, "metrics": {}},
            "clean": {"status": "PENDING", "started_at": None, "finished_at": None, "metrics": {}},
            "mart": {"status": "PENDING", "started_at": None, "finished_at": None, "metrics": {}},
        },
        "validations": {"raw": {}, "clean": {}, "mart": {}},
        "source_urls": [],
        "error": None,
        "smoke": False,
    }


def _pipeline_payload(*, started_at: str | None = _old_started(), naive: bool = False) -> dict:
    if naive and started_at is not None:
        started_at = started_at.replace("+00:00", "")
    return {
        "record_type": "pipeline_run",
        "record_schema_version": 1,
        "pipeline_run_id": "old-pipeline",
        "dataset": "ds",
        "toolkit_version": "1.53.0",
        "started_at": started_at,
        "finished_at": None,
        "duration_seconds": None,
        "status": "RUNNING",
        "error": None,
        "smoke": False,
        "steps": ["all"],
        "children": [],
        "stages": [],
        "validations": {},
    }


def _write_json(path: Path, payload: dict) -> bytes:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    return path.read_bytes()


def test_running_child_vecchio_resta_running_senza_modifiche(tmp_path: Path) -> None:
    """Un RUNNING vecchio non viene chiuso né riscritto dalla creazione di un run."""
    run_dir = get_run_dir(tmp_path, "ds", 2024)
    old_path = run_dir / "old-run.json"
    before = _write_json(old_path, _year_payload())

    ctx = RunContext("ds", 2024, root=tmp_path)

    assert ctx.status == "RUNNING"
    assert old_path.read_bytes() == before
    stored = json.loads(old_path.read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"
    assert stored["finished_at"] is None
    assert "error" not in stored or stored["error"] is None


def test_running_pipeline_vecchio_resta_running_senza_modifiche(tmp_path: Path) -> None:
    """Un PipelineRun vecchio non viene chiuso né riscritto dalla creazione del padre."""
    pipeline_dir = get_pipeline_run_dir(tmp_path, "ds")
    old_path = pipeline_dir / "old-pipeline.json"
    before = _write_json(old_path, _pipeline_payload())

    ctx = PipelineRunContext("ds", root=tmp_path, steps=["all"])

    assert ctx.status == "RUNNING"
    assert old_path.read_bytes() == before
    stored = json.loads(old_path.read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"
    assert stored["finished_at"] is None


def test_running_senza_started_at_non_viene_chiuso(tmp_path: Path) -> None:
    """L'assenza di started_at non è evidenza sufficiente per finalizzare."""
    year_path = get_run_dir(tmp_path, "ds", 2024) / "no-started.json"
    year_before = _write_json(year_path, _year_payload(started_at=None))
    pipeline_path = get_pipeline_run_dir(tmp_path, "ds") / "no-started.json"
    pipeline_before = _write_json(pipeline_path, _pipeline_payload(started_at=None))

    RunContext("ds", 2024, root=tmp_path)
    PipelineRunContext("ds", root=tmp_path, steps=["all"])

    assert year_path.read_bytes() == year_before
    assert pipeline_path.read_bytes() == pipeline_before
    assert json.loads(year_path.read_text(encoding="utf-8"))["status"] == "RUNNING"
    assert json.loads(pipeline_path.read_text(encoding="utf-8"))["status"] == "RUNNING"


def test_timestamp_naive_non_produce_eccezioni_né_modifiche(tmp_path: Path) -> None:
    """Un timestamp naive legacy non deve rompere lettura o costruzione contesto."""
    year_path = get_run_dir(tmp_path, "ds", 2024) / "naive.json"
    year_before = _write_json(year_path, _year_payload(naive=True))
    pipeline_path = get_pipeline_run_dir(tmp_path, "ds") / "naive.json"
    pipeline_before = _write_json(pipeline_path, _pipeline_payload(naive=True))

    assert read_run_record(year_path.parent, "naive")["status"] == "RUNNING"
    assert list_runs(year_path.parent)[0]["status"] == "RUNNING"
    assert read_pipeline_run(tmp_path, "ds", "naive")["status"] == "RUNNING"
    assert list_pipeline_runs(tmp_path, "ds")[0]["status"] == "RUNNING"

    RunContext("ds", 2024, root=tmp_path)
    PipelineRunContext("ds", root=tmp_path, steps=["all"])

    assert year_path.read_bytes() == year_before
    assert pipeline_path.read_bytes() == pipeline_before


def test_record_legacy_padre_e_figlio_restano_leggibili(tmp_path: Path) -> None:
    """I record legacy restano leggibili senza essere riscritti."""
    year_path = get_run_dir(tmp_path, "ds", 2024) / "legacy.json"
    year_before = _write_json(year_path, _year_payload())
    pipeline_legacy = _pipeline_payload(started_at="2026-01-01T00:00:00+00:00")
    # legacy: failure_kind assente, record già concluso
    pipeline_legacy["status"] = "FAILED"
    pipeline_legacy["finished_at"] = "2026-01-01T00:00:01+00:00"
    pipeline_path = get_pipeline_run_dir(tmp_path, "ds") / "legacy.json"
    pipeline_before = _write_json(pipeline_path, pipeline_legacy)

    year_record = read_run_record(year_path.parent, "legacy")
    listed = list_runs(year_path.parent)
    pipeline_record = read_pipeline_run(tmp_path, "ds", "legacy")
    pipelines = list_pipeline_runs(tmp_path, "ds")

    assert year_record["status"] == "RUNNING"
    assert listed[0]["status"] == "RUNNING"
    assert pipeline_record["failure_kind"] == "blocking"
    assert pipelines[0]["failure_kind"] == "blocking"
    assert year_path.read_bytes() == year_before
    assert pipeline_path.read_bytes() == pipeline_before


def test_lettura_enumerazione_non_producono_scritture(tmp_path: Path) -> None:
    """Leggere, elencare o cercare i record non modifica i file su disco."""
    year_path = get_run_dir(tmp_path, "ds", 2024) / "read-only.json"
    year_before = _write_json(year_path, _year_payload())
    pipeline_path = get_pipeline_run_dir(tmp_path, "ds") / "read-only.json"
    pipeline_before = _write_json(pipeline_path, _pipeline_payload())

    read_run_record(year_path.parent, "read-only")
    list_runs(year_path.parent)
    read_pipeline_run(tmp_path, "ds", "read-only")
    list_pipeline_runs(tmp_path, "ds")

    assert year_path.read_bytes() == year_before
    assert pipeline_path.read_bytes() == pipeline_before
    assert [p.name for p in year_path.parent.glob("*.json")] == ["read-only.json"]
    assert [p.name for p in pipeline_path.parent.glob("*.json")] == ["read-only.json"]


def test_nessuna_finalizzazione_automatica_dichiarata(tmp_path: Path) -> None:
    """La costruzione di nuovi contesti non dichiara finalizzazioni al posto di altri."""
    year_path = get_run_dir(tmp_path, "ds", 2024) / "still-running.json"
    _write_json(year_path, _year_payload())
    pipeline_path = get_pipeline_run_dir(tmp_path, "ds") / "still-running.json"
    _write_json(pipeline_path, _pipeline_payload())

    RunContext("ds", 2024, root=tmp_path)
    PipelineRunContext("ds", root=tmp_path, steps=["all"])

    for path in (year_path, pipeline_path):
        stored = json.loads(path.read_text(encoding="utf-8"))
        assert stored["status"] == "RUNNING"
        assert stored["finished_at"] is None
        assert stored.get("error") is None
