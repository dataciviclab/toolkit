"""Pipeline-level run record (``PipelineRun``).

Un ``PipelineRun`` è il record padre di una invocazione di esecuzione: tiene
insieme i ``YearRun`` (record annuali in ``_runs/<dataset>/<year>/``) e gli
stage a livello dataset (es. MART multi-year), con i tre fatti distinti
``execution`` / ``validation`` / ``publication``.

Storage: ``<root>/data/_runs/<dataset>/_pipeline/<pipeline_run_id>.json``.
I record annuali restano invariati: i lettori legacy non devono vederli in
questa directory.
"""

from __future__ import annotations

import copy
import logging
import uuid
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from toolkit.core.paths import to_root_relative
from toolkit.core.run_context import _duration_seconds, _now_iso
from toolkit.core.run_records import read_run_record, write_run_record
from toolkit.version import __version__

logger = logging.getLogger(__name__)

PIPELINE_RUNS_DIRNAME = "_pipeline"
PIPELINE_RUN_RECORD_TYPE = "pipeline_run"
PIPELINE_RUN_SCHEMA_VERSION = 1

PIPELINE_RUN_STATUSES = frozenset(
    {"RUNNING", "SUCCESS", "SUCCESS_WITH_WARNINGS", "DRY_RUN", "FAILED", "ABORTED"}
)
STAGE_EXECUTION_STATES = frozenset({"SUCCESS", "FAILED", "SKIPPED", "NOT_RUN"})
STAGE_VALIDATION_STATES = frozenset({"PASSED", "FAILED", "NOT_RUN"})
STAGE_PUBLICATION_STATES = frozenset({"PUBLISHED", "NOT_PUBLISHED"})
FAILURE_KINDS = frozenset({"blocking", "non_blocking"})
_STATUS_RANK = {
    "SUCCESS": 0,
    "SUCCESS_WITH_WARNINGS": 1,
    "ABORTED": 2,
    "FAILED": 3,
}


def get_pipeline_run_dir(root: str | Path, dataset: str) -> Path:
    """Directory dei PipelineRun per un dataset."""
    return Path(root) / "data" / "_runs" / dataset / PIPELINE_RUNS_DIRNAME


def pipeline_run_path(root: str | Path, dataset: str, pipeline_run_id: str) -> Path:
    return get_pipeline_run_dir(root, dataset) / f"{pipeline_run_id}.json"


def _normalize_pipeline_record(record: dict[str, Any]) -> dict[str, Any]:
    """Compatibilità reader con record precedenti a ``failure_kind``."""
    if "failure_kind" not in record:
        status = record.get("status")
        if status == "FAILED":
            record["failure_kind"] = "blocking"
        elif status == "SUCCESS_WITH_WARNINGS":
            record["failure_kind"] = "non_blocking"
        else:
            record["failure_kind"] = None
    return record


def list_pipeline_runs(
    root: str | Path,
    dataset: str,
    *,
    limit: int | None = None,
) -> list[dict[str, Any]]:
    """Elenca i PipelineRun del dataset, più recenti prima."""
    pipeline_dir = get_pipeline_run_dir(root, dataset)
    if not pipeline_dir.is_dir():
        return []
    records: list[dict[str, Any]] = []
    for path in sorted(pipeline_dir.glob("*.json")):
        try:
            records.append(_normalize_pipeline_record(read_run_record(pipeline_dir, path.stem)))
        except Exception:
            continue
    records.sort(key=lambda r: str(r.get("started_at") or ""), reverse=True)
    if limit is not None:
        records = records[:limit]
    return records


def read_pipeline_run(root: str | Path, dataset: str, pipeline_run_id: str) -> dict[str, Any]:
    pipeline_dir = get_pipeline_run_dir(root, dataset)
    try:
        record = read_run_record(pipeline_dir, pipeline_run_id)
    except FileNotFoundError as exc:
        raise FileNotFoundError(
            f"Pipeline run record not found: {pipeline_run_path(root, dataset, pipeline_run_id)}"
        ) from exc
    return _normalize_pipeline_record(record)


def latest_pipeline_run(root: str | Path, dataset: str) -> dict[str, Any]:
    runs = list_pipeline_runs(root, dataset, limit=1)
    if not runs:
        raise FileNotFoundError(f"No pipeline run records found for dataset={dataset}")
    return runs[0]


class PipelineRunContext:
    """Lifecycle di un record ``PipelineRun`` (scrittura atomica a ogni cambio)."""

    def __init__(
        self,
        dataset: str,
        *,
        root: str | Path,
        steps: list[str] | tuple[str, ...],
        smoke: bool = False,
        pipeline_run_id: str | None = None,
    ) -> None:
        if not isinstance(dataset, str) or not dataset.strip():
            raise ValueError("dataset deve essere una stringa non vuota")
        if not isinstance(smoke, bool):
            raise ValueError("smoke deve essere un booleano")
        self.dataset = dataset
        self.root = Path(root)
        self.steps = [str(step) for step in steps]
        self.smoke = smoke
        self.pipeline_run_id = pipeline_run_id or (
            f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        )
        self.status = "RUNNING"
        self.failure_kind: str | None = None
        self.started_at = _now_iso()
        self.finished_at: str | None = None
        self.error: str | None = None
        self.children: list[dict[str, Any]] = []
        self.stages: list[dict[str, Any]] = []
        self.validations: dict[str, Any] = {}
        self._dir = get_pipeline_run_dir(self.root, self.dataset)
        self._path = self.save()

    @property
    def path(self) -> Path:
        return self._path

    def to_dict(self) -> dict[str, Any]:
        return {
            "record_type": PIPELINE_RUN_RECORD_TYPE,
            "record_schema_version": PIPELINE_RUN_SCHEMA_VERSION,
            "pipeline_run_id": self.pipeline_run_id,
            "dataset": self.dataset,
            "toolkit_version": __version__,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": _duration_seconds(self.started_at, self.finished_at),
            "status": self.status,
            "failure_kind": self.failure_kind,
            "error": self.error,
            "smoke": self.smoke,
            "steps": list(self.steps),
            "children": [dict(child) for child in self.children],
            "stages": [dict(stage) for stage in self.stages],
            "validations": dict(self.validations),
        }

    def save(self) -> Path:
        self._path = write_run_record(self._dir, self.pipeline_run_id, self.to_dict())
        return self._path

    def add_child(
        self,
        *,
        year: int,
        run_id: str,
        status: str,
        path: str | None = None,
        kind: str = "year_run",
    ) -> None:
        """Aggiunge/aggiorna un figlio annuale (idempotente su year+run_id).

        Se il padre è già terminale l'operazione è un no-op documentato.
        """
        if isinstance(year, bool) or not isinstance(year, int):
            raise ValueError("year deve essere un intero")
        if not str(run_id).strip():
            raise ValueError("run_id deve essere non vuoto")
        if status not in PIPELINE_RUN_STATUSES:
            raise ValueError(f"status figlio non valido: {status!r}")
        if self.status != "RUNNING":
            return
        before = copy.deepcopy(self.children)
        child_path = path or f"data/_runs/{self.dataset}/{year}/{run_id}.json"
        entry = {
            "kind": kind,
            "year": year,
            "run_id": str(run_id),
            "path": child_path,
            "status": status,
        }
        for index, child in enumerate(self.children):
            if child.get("year") == year and child.get("run_id") == run_id:
                self.children[index] = entry
                break
        else:
            self.children.append(entry)
        try:
            self.save()
        except Exception:
            self.children = before
            raise

    def record_stage(
        self,
        name: str,
        *,
        year: int | None = None,
        execution: str = "SUCCESS",
        validation: str = "NOT_RUN",
        publication: str = "NOT_PUBLISHED",
        failure_kind: str | None = None,
        error: str | None = None,
        validation_summary: Mapping[str, Any] | None = None,
    ) -> None:
        """Registra/aggiorna uno stage con i tre fatti distinti.

        Se il padre è già terminale l'operazione è un no-op documentato.
        """
        if not str(name).strip():
            raise ValueError("name dello stage deve essere non vuoto")
        if year is not None and (isinstance(year, bool) or not isinstance(year, int)):
            raise ValueError("year dello stage deve essere intero o None")
        if execution not in STAGE_EXECUTION_STATES:
            raise ValueError(f"execution non valido: {execution!r}")
        if validation not in STAGE_VALIDATION_STATES:
            raise ValueError(f"validation non valido: {validation!r}")
        if publication not in STAGE_PUBLICATION_STATES:
            raise ValueError(f"publication non valido: {publication!r}")
        if failure_kind is not None and failure_kind not in FAILURE_KINDS:
            raise ValueError(f"failure_kind non valido: {failure_kind!r}")
        if self.status != "RUNNING":
            return

        state_blocking = (
            execution == "FAILED"
            or validation == "FAILED"
            or (execution == "SUCCESS" and publication == "NOT_PUBLISHED")
        )
        if state_blocking and failure_kind == "non_blocking":
            raise ValueError(
                "failure_kind non_blocking incoerente con stage fallito "
                f"(execution={execution}, validation={validation}, publication={publication})"
            )
        effective_failure_kind = "blocking" if state_blocking else failure_kind

        before = copy.deepcopy(self.stages)
        entry: dict[str, Any] = {
            "name": str(name),
            "execution": execution,
            "validation": validation,
            "publication": publication,
            "failure_kind": effective_failure_kind,
        }
        if year is not None:
            entry["year"] = year
        if error is not None:
            entry["error"] = error
        if validation_summary is not None:
            entry["validation_summary"] = dict(validation_summary)
        for index, stage in enumerate(self.stages):
            if stage.get("name") == entry["name"] and stage.get("year") == year:
                self.stages[index] = entry
                break
        else:
            self.stages.append(entry)
        try:
            self.save()
        except Exception:
            self.stages = before
            raise

    def set_validation(self, name: str, summary: Mapping[str, Any]) -> None:
        """Salva una validazione; no-op documentato se il padre è terminale."""
        if self.status != "RUNNING":
            return
        before = copy.deepcopy(self.validations)
        self.validations[str(name)] = dict(summary)
        try:
            self.save()
        except Exception:
            self.validations = before
            raise

    @staticmethod
    def _stage_has_blocking_failure(stage: Mapping[str, Any]) -> bool:
        if stage.get("failure_kind") == "blocking":
            return True
        if stage.get("execution") == "FAILED" or stage.get("validation") == "FAILED":
            return True
        return stage.get("execution") == "SUCCESS" and stage.get("publication") == "NOT_PUBLISHED"

    def _aggregate_status(self) -> str:
        # Precedenza esplicita: FAILED > ABORTED > SUCCESS_WITH_WARNINGS > SUCCESS.
        child_failed = any(child.get("status") == "FAILED" for child in self.children)
        stage_failed = any(self._stage_has_blocking_failure(stage) for stage in self.stages)
        if child_failed or stage_failed:
            return "FAILED"
        if any(child.get("status") == "ABORTED" for child in self.children):
            return "ABORTED"
        if any(child.get("status") == "SUCCESS_WITH_WARNINGS" for child in self.children) or any(
            stage.get("failure_kind") == "non_blocking" for stage in self.stages
        ):
            return "SUCCESS_WITH_WARNINGS"
        return "SUCCESS"

    def finish(self, *, status: str | None = None, error: str | None = None) -> dict[str, Any]:
        """Chiude il PipelineRun (status esplicito o aggregato dai figli/stage).

        Idempotente: su un record già concluso non modifica nulla. Lo stato in
        memoria viene aggiornato solo dopo il salvataggio riuscito; in caso di
        errore di scrittura il contesto resta ``RUNNING`` e può essere ritentato.
        """
        if self.status != "RUNNING":
            return self.to_dict()
        if status is not None and (status == "RUNNING" or status not in PIPELINE_RUN_STATUSES):
            raise ValueError(f"status finale non valido: {status!r}")

        computed = self._aggregate_status()
        if status == "DRY_RUN":
            if error is not None or computed == "FAILED":
                final_status = "FAILED"
            elif computed == "ABORTED":
                final_status = "ABORTED"
            else:
                final_status = "DRY_RUN"
        elif status is None:
            final_status = "FAILED" if error is not None else computed
        else:
            final_status = status if _STATUS_RANK[status] >= _STATUS_RANK[computed] else computed

        if final_status == "FAILED":
            final_failure_kind = "blocking"
        elif final_status == "SUCCESS_WITH_WARNINGS":
            final_failure_kind = "non_blocking"
        else:
            final_failure_kind = None

        snapshot = (self.status, self.failure_kind, self.finished_at, self.error, self._path)
        self.status = final_status
        self.failure_kind = final_failure_kind
        self.finished_at = _now_iso()
        if error is not None:
            self.error = error
        try:
            self.save()
        except Exception:
            (
                self.status,
                self.failure_kind,
                self.finished_at,
                self.error,
                self._path,
            ) = snapshot
            raise
        return self.to_dict()

    def abort(self, *, error: str | None = None) -> None:
        self.finish(status="ABORTED", error=error)

    def mark_dry_run(self) -> None:
        self.finish(status="DRY_RUN")


def finalize_pipeline_on_error(pipeline: PipelineRunContext, exc: BaseException) -> None:
    """Finalizza un padre ancora RUNNING senza mascherare l'eccezione originale."""
    if pipeline.status != "RUNNING":
        return
    message = str(exc).strip() or type(exc).__name__
    try:
        if isinstance(exc, (KeyboardInterrupt, SystemExit)):
            pipeline.finish(status="ABORTED", error=message)
        else:
            pipeline.finish(status="FAILED", error=message)
    except Exception:
        logger.warning(
            "Finalizzazione PipelineRun fallita per %s: record lasciato RUNNING",
            pipeline.pipeline_run_id,
            exc_info=True,
        )


def record_year_run_in_pipeline(
    pipeline: PipelineRunContext,
    *,
    root: str | Path,
    year: int,
    run_context: Any,
    dry_run: bool = False,
) -> None:
    """Registra nel PipelineRun un child annuale e i tre fatti dei layer."""
    run_id = getattr(run_context, "run_id", None)
    if not run_id:
        return
    ctx_path = getattr(run_context, "path", None)
    rel_path: str | None = None
    if ctx_path is not None:
        try:
            rel_path = to_root_relative(Path(ctx_path), Path(root))
        except ValueError:
            rel_path = None
    status = getattr(run_context, "status", "SUCCESS")
    if status not in PIPELINE_RUN_STATUSES:
        status = "SUCCESS"
    pipeline.add_child(year=year, run_id=str(run_id), status=status, path=rel_path)
    if dry_run:
        return
    validations = getattr(run_context, "validations", None) or {}
    layers = getattr(run_context, "layers", None) or {}
    pipeline.set_validation(str(year), validations)
    for layer_name in ("raw", "clean", "mart"):
        layer_info = layers.get(layer_name) or {}
        val = validations.get(layer_name) or {}
        layer_status = layer_info.get("status")
        if (layer_status is None or layer_status == "PENDING") and not val:
            continue
        if layer_status == "FAILED":
            execution = "FAILED"
        elif layer_status == "SUCCESS":
            execution = "SUCCESS"
        else:
            execution = "NOT_RUN"
        passed = val.get("passed")
        if passed is True:
            validation = "PASSED"
        elif passed is False:
            validation = "FAILED"
        else:
            validation = "NOT_RUN"
        publication = (
            "PUBLISHED" if execution == "SUCCESS" and validation == "PASSED" else "NOT_PUBLISHED"
        )
        error: str | None = None
        if execution == "FAILED":
            error = getattr(run_context, "error", None)
        elif validation == "FAILED":
            errors = val.get("errors") or []
            error = str(errors[0]) if errors else None
        pipeline.record_stage(
            layer_name,
            year=year,
            execution=execution,
            validation=validation,
            publication=publication,
            error=error,
        )
