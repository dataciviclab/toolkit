"""A3.1.b — Contract test del lifecycle RunContext / PipelineRunContext.

Test isolati sul contratto A3.1. Non modificano il codice di produzione:
alcuni test fissano garanzie già rispettate, altri descrivono requisiti
futuri (A3.2/A3.3) che oggi falliscono.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from tests.contract_schemas import validate_pipeline_run_record
from tests.helpers import make_config
from toolkit import runtime
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    get_pipeline_run_dir,
    read_pipeline_run,
)
from toolkit.core.run_context import RunContext
from toolkit.core.run_records import (
    get_run_dir,
    list_runs,
    read_run_record,
    write_run_record,
)

pytestmark = pytest.mark.contract


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _pipeline_payload(
    *,
    status: str = "RUNNING",
    started_at: str | None = None,
    failure_kind_present: bool = False,
) -> dict:
    started = started_at or _now()
    finished = None if status == "RUNNING" else _now()
    payload = {
        "record_type": "pipeline_run",
        "record_schema_version": 1,
        "pipeline_run_id": "20261225T000000Z_abcdef12",
        "dataset": "demo",
        "toolkit_version": "1.53.0",
        "started_at": started,
        "finished_at": finished,
        "duration_seconds": None if finished is None else 1.0,
        "status": status,
        "error": None,
        "smoke": False,
        "steps": ["all"],
        "children": [],
        "stages": [],
        "validations": {},
    }
    if failure_kind_present:
        payload["failure_kind"] = "blocking" if status == "FAILED" else None
    return payload


# ── Stati e transizioni ────────────────────────────────────────────────────


def test_finish_terminale_idempotente_non_modifica_record() -> None:
    """I2: un record concluso non cambia stato né viene riscritto."""
    import tempfile

    with tempfile.TemporaryDirectory() as tmp:
        ctx = PipelineRunContext("demo", root=Path(tmp), steps=["all"])
        first = ctx.finish(status="FAILED", error="primo")
        before = ctx.path.read_text(encoding="utf-8")
        second = ctx.finish(status="SUCCESS")
        assert second["status"] == "FAILED"
        assert second["finished_at"] == first["finished_at"]
        assert second["error"] == "primo"
        assert ctx.path.read_text(encoding="utf-8") == before


def test_parent_terminale_non_accetta_nuovi_stage(tmp_path: Path) -> None:
    """I2/I9: dopo lo stato terminale del padre, figli/stage sono immutabili."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.finish(status="SUCCESS")
    before = ctx.to_dict()
    before_disk = ctx.path.read_text(encoding="utf-8")

    try:
        ctx.record_stage("dopo_finish", execution="FAILED", validation="NOT_RUN")
    except Exception:
        pass

    assert ctx.to_dict() == before
    assert ctx.path.read_text(encoding="utf-8") == before_disk


def test_child_terminale_non_accetta_nuove_transizioni(tmp_path: Path) -> None:
    """I2: un RunContext concluso non può cambiare stato."""
    ctx = RunContext("demo", 2024, root=tmp_path)
    ctx.complete_run()
    before = ctx.to_dict()
    before_disk = ctx.path.read_text(encoding="utf-8")

    try:
        ctx.fail_run("tardi")
    except Exception:
        pass

    assert ctx.to_dict() == before
    assert ctx.path.read_text(encoding="utf-8") == before_disk


def test_parent_non_degrada_failed_a_success(tmp_path: Path) -> None:
    """I8: finish esplicito non può nascondere un fallimento già aggregato."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.record_stage("clean", execution="FAILED", validation="NOT_RUN")
    data = ctx.finish(status="SUCCESS")
    assert data["status"] == "FAILED"
    assert data["failure_kind"] == "blocking"


# ── Aggregazione padre / figli / stage ─────────────────────────────────────


def test_stage_non_blocking_produce_warning_non_failed(tmp_path: Path) -> None:
    """I8: un esito non bloccante non diventa automaticamente fallimento padre."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.record_stage(
        "support_optional",
        execution="SKIPPED",
        validation="NOT_RUN",
        publication="NOT_PUBLISHED",
        failure_kind="non_blocking",
    )
    data = ctx.finish()
    assert data["status"] == "SUCCESS_WITH_WARNINGS"
    assert data["failure_kind"] == "non_blocking"
    assert validate_pipeline_run_record(data) == []


def test_child_con_warning_produce_warning_padre(tmp_path: Path) -> None:
    """I8: un warning di un figlio non diventa FAILED padre."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="r-warning", status="SUCCESS_WITH_WARNINGS")
    data = ctx.finish()
    assert data["status"] == "SUCCESS_WITH_WARNINGS"
    assert data["failure_kind"] == "non_blocking"


def test_child_failed_blocca_il_padre(tmp_path: Path) -> None:
    """I8: un figlio FAILED è un fallimento bloccante del padre."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="r-failed", status="FAILED")
    data = ctx.finish()
    assert data["status"] == "FAILED"
    assert data["failure_kind"] == "blocking"


def test_precedenza_failed_su_aborted(tmp_path: Path) -> None:
    """I8: la precedenza di aggregazione resta FAILED > ABORTED."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.add_child(year=2024, run_id="r-aborted", status="ABORTED")
    ctx.add_child(year=2025, run_id="r-failed", status="FAILED")
    data = ctx.finish()
    assert data["status"] == "FAILED"
    assert data["failure_kind"] == "blocking"


# ── Dry-run riuscito e fallito ─────────────────────────────────────────────


def test_dry_run_riuscito_produce_dry_run(tmp_path: Path) -> None:
    """I10: un dry-run riuscito è terminale DRY_RUN senza failure_kind."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"], smoke=True)
    ctx.add_child(year=2024, run_id="r-dry", status="DRY_RUN")
    ctx.mark_dry_run()
    data = ctx.to_dict()
    assert data["status"] == "DRY_RUN"
    assert data["failure_kind"] is None
    assert validate_pipeline_run_record(data) == []
    assert data["children"][0]["status"] == "DRY_RUN"


def test_dry_run_fallito_non_e_dry_run_riuscito(tmp_path: Path) -> None:
    """I10: un piano fallito non può essere rappresentato come DRY_RUN."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"], smoke=True)
    ctx.record_stage("year_run", execution="FAILED", validation="NOT_RUN")
    ctx.mark_dry_run()
    assert ctx.status == "FAILED"


def test_dry_run_finish_non_maschera_stage_fallito(tmp_path: Path) -> None:
    """I10: finish(status=DRY_RUN) non deve nascondere un fallimento bloccante."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.record_stage("year_run", execution="FAILED", validation="NOT_RUN")
    data = ctx.finish(status="DRY_RUN")
    assert data["status"] == "FAILED"


def test_dry_run_fallito_child_non_e_dry_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I10: anche il child di un dry-run fallito deve risultare FAILED."""
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def fail_validation(*args, **kwargs):
        raise ValueError("SQL dry-run non valida")

    monkeypatch.setattr(runtime, "validate_sql_dry_run", fail_validation)
    with pytest.raises(ValueError, match="SQL dry-run non valida"):
        runtime.run_year(
            cfg,
            2024,
            step="raw",
            dry_run=True,
            logger=logging.getLogger("test.a31"),
        )

    child_files = list(get_run_dir(tmp_path, "demo", 2024).glob("*.json"))
    assert len(child_files) == 1
    stored = json.loads(child_files[0].read_text(encoding="utf-8"))
    assert stored["status"] == "FAILED"


# ── Rollback in memoria in caso di errore di save ──────────────────────────


def test_pipeline_finish_rollback_su_save_fallito(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I1/I4: finish fallito non lascia il padre terminale in memoria."""
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        ctx.finish(status="FAILED", error="x")
    assert ctx.status == "RUNNING"
    assert ctx.finished_at is None
    assert ctx.error is None


def test_pipeline_record_stage_rollback_su_save_fallito(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I1: un record_stage fallito non deve mutare lo stato logico in memoria."""
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    before = ctx.to_dict()

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        ctx.record_stage("clean", execution="FAILED", validation="NOT_RUN")
    assert ctx.to_dict() == before


@pytest.mark.parametrize(
    ("method_name", "kwargs"),
    [
        ("add_child", {"year": 2024, "run_id": "r1", "status": "SUCCESS"}),
        (
            "record_stage",
            {
                "name": "clean",
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "PUBLISHED",
            },
        ),
        ("set_validation", {"name": "raw", "summary": {"passed": True}}),
    ],
)
def test_pipeline_ogni_mutazione_fa_rollback_su_save_fallito(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    kwargs: dict,
) -> None:
    """I1: ogni mutazione del padre è atomica rispetto al fallimento di save."""
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    before = ctx.to_dict()

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        getattr(ctx, method_name)(**kwargs)
    assert ctx.to_dict() == before


@pytest.mark.parametrize(
    ("method_name", "args", "kwargs"),
    [
        ("start_layer", ("raw",), {}),
        ("complete_layer", ("raw",), {}),
        ("fail_layer", ("raw", "boom"), {}),
        ("set_validation", ("raw", {"passed": False}), {}),
        (
            "set_layer_metrics",
            ("raw",),
            {"output_rows": 1, "source_urls": ["https://example.org/x.csv"]},
        ),
        ("complete_run", (), {}),
        ("fail_run", ("boom",), {}),
        ("abort_run", ("stop",), {}),
        ("mark_dry_run", (), {}),
    ],
)
def test_run_context_ogni_mutazione_fa_rollback_su_save_fallito(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    method_name: str,
    args: tuple,
    kwargs: dict,
) -> None:
    """I1: ogni mutazione del child è atomica rispetto al fallimento di save."""
    import toolkit.core.run_context as rc

    ctx = RunContext("demo", 2024, root=tmp_path)
    before = ctx.to_dict()

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(rc, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        getattr(ctx, method_name)(*args, **kwargs)
    assert ctx.to_dict() == before


@pytest.mark.parametrize(
    ("method_name", "kwargs"),
    [
        ("add_child", {"year": 2024, "run_id": "r1", "status": "SUCCESS"}),
        (
            "record_stage",
            {
                "name": "late",
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "PUBLISHED",
            },
        ),
        ("set_validation", {"name": "raw", "summary": {"passed": True}}),
    ],
)
def test_parent_terminale_non_accetta_figli_stage_o_validazioni(
    tmp_path: Path,
    method_name: str,
    kwargs: dict,
) -> None:
    """I2: dopo finish nessun metodo di aggiornamento del padre muta il record."""
    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    ctx.finish(status="SUCCESS")
    before = ctx.to_dict()
    before_disk = ctx.path.read_text(encoding="utf-8")

    try:
        getattr(ctx, method_name)(**kwargs)
    except Exception:
        pass

    assert ctx.to_dict() == before
    assert ctx.path.read_text(encoding="utf-8") == before_disk


def test_run_context_fail_run_rollback_su_save_fallito(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I1: fail_run fallito non deve lasciare il child FAILED in memoria."""
    import toolkit.core.run_context as rc

    ctx = RunContext("demo", 2024, root=tmp_path)
    before = ctx.to_dict()

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(rc, "write_run_record", fail_write)
    with pytest.raises(OSError, match="disk full"):
        ctx.fail_run("execution failed")
    assert ctx.to_dict() == before


# ── Preservazione dell'eccezione primaria ──────────────────────────────────


def test_finalize_pipeline_non_maschera_eccezione_originale(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I3/I4: errore di finalizzazione loggato, eccezione originale preservata."""
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    original = RuntimeError("errore originale")
    warnings: list[str] = []

    def fail_write(*args, **kwargs):
        raise OSError("finalization disk full")

    def capture_warning(message, *args, **kwargs):
        warnings.append(str(message) % args if args else str(message))

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    monkeypatch.setattr(pr.logger, "warning", capture_warning)
    finalize_pipeline_on_error(ctx, original)

    assert ctx.status == "RUNNING"
    assert any("Finalizzazione PipelineRun fallita" in message for message in warnings)


def test_interruzione_child_preserva_eccezione_primaria(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I3/I4: se il salvataggio di ABORTED fallisce, l'eccezione primaria resta."""
    import toolkit.core.run_context as rc

    real_write = rc.write_run_record

    def fail_abort_write(run_dir, run_id, payload):
        if payload.get("status") != "RUNNING":
            raise OSError("abort save failed")
        return real_write(run_dir, run_id, payload)

    monkeypatch.setattr(rc, "write_run_record", fail_abort_write)
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        runtime.run_year(
            cfg,
            2024,
            step="raw",
            logger=logging.getLogger("test.a31"),
            run_raw_fn=interrupt,
        )

    child_files = list(get_run_dir(tmp_path, "demo", 2024).glob("*.json"))
    assert len(child_files) == 1
    stored = json.loads(child_files[0].read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"


# ── Atomicità del singolo file ─────────────────────────────────────────────


def test_replace_fallito_lascia_il_target_precedente_intatto(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """I1: il fallimento del replace non deve corrompere il file già presente."""
    run_dir = tmp_path / "data" / "_runs" / "demo" / "2024"
    old_payload = {"run_id": "r1", "status": "RUNNING", "version": 1}
    new_payload = {"run_id": "r1", "status": "SUCCESS", "version": 2}
    write_run_record(run_dir, "r1", old_payload)

    real_replace = Path.replace

    def fail_replace(self: Path, target: Path) -> Path:
        if self.name.endswith(".tmp"):
            raise OSError("replace failed")
        return real_replace(self, target)

    monkeypatch.setattr(Path, "replace", fail_replace)
    with pytest.raises(OSError, match="replace failed"):
        write_run_record(run_dir, "r1", new_payload)

    target = run_dir / "r1.json"
    assert json.loads(target.read_text(encoding="utf-8")) == old_payload
    assert list(run_dir.glob("*.json")) == [target]


# ── Letture non mutanti e compatibilità legacy ─────────────────────────────


def test_read_e_list_non_modificano_il_file_legacy(tmp_path: Path) -> None:
    """I11/I12: lettura e migrazione path avvengono solo in memoria."""
    run_dir = tmp_path / "data" / "_runs" / "demo" / "2024"
    run_dir.mkdir(parents=True)
    path = run_dir / "legacy.json"
    payload = {
        "dataset": "demo",
        "year": 2024,
        "run_id": "legacy",
        "started_at": "2026-01-01T00:00:00+00:00",
        "finished_at": "2026-01-01T00:00:01+00:00",
        "status": "SUCCESS",
        "layers": {
            "raw": {
                "status": "SUCCESS",
                "artifact_path": str(tmp_path / "out" / "raw.parquet"),
            }
        },
        "validations": {"raw": {}, "clean": {}, "mart": {}},
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    before = path.read_bytes()

    record = read_run_record(run_dir, "legacy")
    listed = list_runs(run_dir)

    assert record["layers"]["raw"]["artifact_path"] == "out/raw.parquet"
    assert listed[0]["layers"]["raw"]["artifact_path"] == "out/raw.parquet"
    assert path.read_bytes() == before


def test_pipeline_legacy_senza_failure_kind_letta_senza_modifiche(tmp_path: Path) -> None:
    """I12: il record legacy viene normalizzato in lettura, non riscritto."""
    pipeline_dir = get_pipeline_run_dir(tmp_path, "demo")
    legacy = _pipeline_payload(status="FAILED", failure_kind_present=False)
    write_run_record(pipeline_dir, legacy["pipeline_run_id"], legacy)
    path = pipeline_dir / f"{legacy['pipeline_run_id']}.json"
    before = path.read_bytes()

    record = read_pipeline_run(tmp_path, "demo", legacy["pipeline_run_id"])

    assert record["failure_kind"] == "blocking"
    assert validate_pipeline_run_record(record) == []
    assert path.read_bytes() == before


# ── Recovery: test di specifica futura (nessuna implementazione richiesta) ──


def test_recovery_age_only_non_deve_chiudere_un_running(tmp_path: Path) -> None:
    """I5: l'età da sola non è evidenza sufficiente per chiudere un RUNNING."""
    runs_dir = tmp_path / "data" / "_runs" / "ds" / "2024"
    runs_dir.mkdir(parents=True)
    old_started = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat()
    old_record = runs_dir / "old.json"
    old_record.write_text(
        json.dumps({"dataset": "ds", "year": 2024, "status": "RUNNING", "started_at": old_started}),
        encoding="utf-8",
    )

    RunContext("ds", 2024, root=tmp_path)

    stored = json.loads(old_record.read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"


@pytest.mark.parametrize("started_at", [None, "2020-01-01T00:00:00"])
def test_recovery_evidenza_mancante_o_ambigua_non_chiude(
    tmp_path: Path, started_at: str | None
) -> None:
    """I5: timestamp mancante/ambiguo non autorizza chiusura né errori imprevisti."""
    runs_dir = tmp_path / "data" / "_runs" / "ds" / "2024"
    runs_dir.mkdir(parents=True)
    payload = {"dataset": "ds", "year": 2024, "status": "RUNNING"}
    if started_at is not None:
        payload["started_at"] = started_at
    old_record = runs_dir / "ambiguous.json"
    old_record.write_text(json.dumps(payload), encoding="utf-8")

    RunContext("ds", 2024, root=tmp_path)

    stored = json.loads(old_record.read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"


def test_recovery_non_modifica_running_recente(tmp_path: Path) -> None:
    """I5: un RUNNING recente non viene toccato dalla creazione di un nuovo run."""
    runs_dir = tmp_path / "data" / "_runs" / "ds" / "2024"
    runs_dir.mkdir(parents=True)
    recent = runs_dir / "recent.json"
    recent.write_text(
        json.dumps(
            {
                "dataset": "ds",
                "year": 2024,
                "status": "RUNNING",
                "started_at": _now(),
            }
        ),
        encoding="utf-8",
    )

    RunContext("ds", 2024, root=tmp_path)

    assert json.loads(recent.read_text(encoding="utf-8"))["status"] == "RUNNING"
