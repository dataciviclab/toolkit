"""A3.2.b — Contract test: preservazione dell'eccezione primaria.

Gli errori secondari di persistenza/finalizzazione devono essere osservabili
ma non sostituire mai l'eccezione che ha causato il fallimento.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from tests.helpers import make_config
from toolkit import runtime
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    get_pipeline_run_dir,
    read_pipeline_run,
)
from toolkit.core.run_records import get_run_dir

pytestmark = pytest.mark.contract


class _ListHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.messages: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.messages.append(record.getMessage())


def _logger(name: str) -> tuple[logging.Logger, _ListHandler]:
    logger = logging.getLogger(name)
    logger.setLevel(logging.WARNING)
    logger.propagate = False
    handler = _ListHandler()
    logger.handlers = [handler]
    return logger, handler


def _child_record(root: Path) -> dict:
    files = list(get_run_dir(root, "demo", 2024).glob("*.json"))
    assert len(files) == 1
    return json.loads(files[0].read_text(encoding="utf-8"))


def _fail_non_running_writer(real_write):
    def writer(run_dir, run_id, payload):
        if payload.get("status") != "RUNNING":
            raise OSError("persistenza secondaria fallita")
        return real_write(run_dir, run_id, payload)

    return writer


def test_abort_run_preserva_keyboard_interrupt(tmp_path: Path, monkeypatch) -> None:
    """I3: se il salvataggio di ABORTED fallisce, resta l'eccezione primaria."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.abort")
    monkeypatch.setattr(rc, "write_run_record", _fail_non_running_writer(rc.write_run_record))
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        runtime.run_year(cfg, 2024, step="raw", logger=logger, run_raw_fn=interrupt)

    assert any("Persistenza" in message for message in handler.messages)
    assert _child_record(tmp_path)["status"] == "RUNNING"


def test_fail_run_preserva_eccezione_primaria(tmp_path: Path, monkeypatch) -> None:
    """I3: fail_run con save fallito non sostituisce l'errore di esecuzione."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.fail_run")
    monkeypatch.setattr(rc, "write_run_record", _fail_non_running_writer(rc.write_run_record))
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def boom(*args, **kwargs):
        raise RuntimeError("errore layer primario")

    with pytest.raises(RuntimeError, match="errore layer primario") as exc:
        runtime.run_year(cfg, 2024, step="raw", logger=logger, run_raw_fn=boom)

    assert not isinstance(exc.value, OSError)
    assert any("Persistenza" in message for message in handler.messages)
    assert _child_record(tmp_path)["status"] == "RUNNING"


def test_fail_layer_non_sostituisce_eccezione_primaria(tmp_path: Path, monkeypatch) -> None:
    """I3: fail_layer con save fallito non nasconde l'errore del layer."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.fail_layer")
    real_write = rc.write_run_record

    def fail_layer_save(run_dir, run_id, payload):
        raw = (payload.get("layers") or {}).get("raw") or {}
        if raw.get("status") == "FAILED":
            raise OSError("persistenza fail_layer fallita")
        return real_write(run_dir, run_id, payload)

    monkeypatch.setattr(rc, "write_run_record", fail_layer_save)
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def boom(*args, **kwargs):
        raise RuntimeError("errore layer primario")

    with pytest.raises(RuntimeError, match="errore layer primario") as exc:
        runtime.run_year(cfg, 2024, step="raw", logger=logger, run_raw_fn=boom)

    assert not isinstance(exc.value, OSError)
    assert any("fail_layer" in message for message in handler.messages)


def test_complete_run_non_nasconde_errore_precedente(tmp_path: Path, monkeypatch) -> None:
    """I3: dopo un errore, complete_run non viene chiamato a mascherare l'esito."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.complete")
    monkeypatch.setattr(rc, "write_run_record", _fail_non_running_writer(rc.write_run_record))

    def forbidden_complete_run(self, *args, **kwargs):
        raise AssertionError("complete_run non deve essere chiamato dopo un errore")

    monkeypatch.setattr(rc.RunContext, "complete_run", forbidden_complete_run)
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def boom(*args, **kwargs):
        raise RuntimeError("errore primario prima di complete_run")

    with pytest.raises(RuntimeError, match="errore primario prima di complete_run"):
        runtime.run_year(cfg, 2024, step="raw", logger=logger, run_raw_fn=boom)

    assert any("Persistenza" in message for message in handler.messages)
    assert _child_record(tmp_path)["status"] == "RUNNING"


def test_dry_run_fallito_preserva_errore_sql(tmp_path: Path, monkeypatch) -> None:
    """I3/I10: errore SQL dry-run preservato anche se fail_run non salva."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.dry")
    monkeypatch.setattr(rc, "write_run_record", _fail_non_running_writer(rc.write_run_record))
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def bad_sql(*args, **kwargs):
        raise ValueError("SQL dry-run primaria")

    monkeypatch.setattr(runtime, "validate_sql_dry_run", bad_sql)

    with pytest.raises(ValueError, match="SQL dry-run primaria"):
        runtime.run_year(cfg, 2024, step="raw", dry_run=True, logger=logger)

    assert any("dry-run" in message for message in handler.messages)
    assert _child_record(tmp_path)["status"] == "RUNNING"


def test_probe_failure_preserva_eccezione_primaria(tmp_path: Path, monkeypatch) -> None:
    """I3: errore del probe preservato anche se fail_run non salva."""
    import toolkit.core.run_context as rc

    logger, handler = _logger("test.a32b.probe")
    monkeypatch.setattr(rc, "write_run_record", _fail_non_running_writer(rc.write_run_record))
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])

    def bad_probe(*args, **kwargs):
        raise RuntimeError("errore probe primario")

    with pytest.raises(RuntimeError, match="errore probe primario"):
        runtime.run_year(cfg, 2024, step="probe", logger=logger, probe_fn=bad_probe)

    assert any("Persistenza" in message for message in handler.messages)
    assert _child_record(tmp_path)["status"] == "RUNNING"


def test_step_error_preserva_eccezione_primaria(tmp_path: Path, monkeypatch) -> None:
    """I3: errore step preservato se il record del padre non riesce a salvare."""
    import toolkit.core.pipeline_run as pr

    logger, handler = _logger("test.a32b.step")
    cfg = make_config(root=tmp_path, base_dir=tmp_path, dataset="demo", years=[2024])
    pipeline = PipelineRunContext("demo", root=tmp_path, steps=["raw"])

    def fail_write(*args, **kwargs):
        raise OSError("persistenza padre fallita")

    monkeypatch.setattr(pr, "write_run_record", fail_write)

    def fail_year(*args, **kwargs):
        raise RuntimeError("errore anno primario")

    with pytest.raises(RuntimeError, match="errore anno primario"):
        runtime.execute_step_with_pipeline(
            cfg,
            logger,
            [2024],
            step="raw",
            dry_run=False,
            sample_rows=None,
            sample_bytes=None,
            smoke=False,
            pipeline=pipeline,
            run_year_fn=fail_year,
            maybe_multi_year_fn=lambda *args, **kwargs: None,
        )

    assert any("Persistenza" in message for message in handler.messages)
    assert pipeline.status == "RUNNING"
    assert read_pipeline_run(tmp_path, "demo", pipeline.pipeline_run_id)["status"] == "RUNNING"


def test_support_error_preserva_eccezione_primaria(tmp_path: Path, monkeypatch) -> None:
    """I3: l'errore del support preservato se il record support non salva."""
    import toolkit.core.pipeline_run as pr
    from tests.helpers import make_dataset_yml
    from toolkit.core.config import load_config
    from toolkit.domain.support import resolve_and_run_support

    logger, handler = _logger("test.a32b.support")
    support_config = make_dataset_yml(
        tmp_path / "support" / "dataset.yml",
        name="support_ds",
        years=[2024],
    )
    candidate_dir = tmp_path / "candidate"
    candidate_dir.mkdir()
    candidate_config = candidate_dir / "dataset.yml"
    candidate_config.write_text(
        json.dumps(
            {
                "root": str(tmp_path / "candidate" / "out"),
                "dataset": {"name": "candidate", "years": [2024]},
                "support": [
                    {
                        "name": "sup",
                        "type": "dataset",
                        "config": str(support_config),
                        "years": [2024],
                    }
                ],
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    cfg = load_config(str(candidate_config))
    support_cfg = make_config(
        root=tmp_path / "support" / "out",
        base_dir=tmp_path / "support",
        dataset="support_ds",
        years=[2024],
    )

    real_write = pr.write_run_record

    def fail_after_initial(run_dir, run_id, payload):
        if payload.get("status") != "RUNNING" or payload.get("stages"):
            raise OSError("persistenza support fallita")
        return real_write(run_dir, run_id, payload)

    monkeypatch.setattr(pr, "write_run_record", fail_after_initial)

    def fail_support(*args, **kwargs):
        raise RuntimeError("errore support primario")

    status = resolve_and_run_support(
        cfg,
        logger=logger,
        dry_run=False,
        smoke=False,
        sample_rows=None,
        sample_bytes=None,
        sample_mode=False,
        refresh=False,
        run_year_fn=fail_support,
        load_cfg_fn=lambda *args, **kwargs: (support_cfg, logger),
    )

    assert status == "failed"
    messages = " ".join(handler.messages)
    assert "errore support primario" in messages
    assert "Persistenza esito support fallita" in messages
    pipeline_files = list(get_pipeline_run_dir(support_cfg.root, "support_ds").glob("*.json"))
    assert pipeline_files
    stored = json.loads(pipeline_files[0].read_text(encoding="utf-8"))
    assert stored["status"] == "RUNNING"


def test_finalize_pipeline_multiple_attempts_preserva_originale(
    tmp_path: Path, monkeypatch
) -> None:
    """I3/I4: più tentativi falliti di finalizzazione padre non cambiano la causa."""
    import toolkit.core.pipeline_run as pr

    ctx = PipelineRunContext("demo", root=tmp_path, steps=["all"])
    warnings: list[str] = []

    def fail_write(*args, **kwargs):
        raise OSError("finalizzazione padre fallita")

    def capture_warning(message, *args, **kwargs):
        warnings.append(str(message) % args if args else str(message))

    monkeypatch.setattr(pr, "write_run_record", fail_write)
    monkeypatch.setattr(pr.logger, "warning", capture_warning)
    original = RuntimeError("causa originale")

    with pytest.raises(RuntimeError) as caught:
        try:
            raise original
        except BaseException as exc:
            finalize_pipeline_on_error(ctx, exc)
            finalize_pipeline_on_error(ctx, exc)
            raise

    assert caught.value is original
    assert len(warnings) == 2
    assert all("Finalizzazione PipelineRun fallita" in message for message in warnings)
    assert ctx.status == "RUNNING"
    assert read_pipeline_run(tmp_path, "demo", ctx.pipeline_run_id)["status"] == "RUNNING"
