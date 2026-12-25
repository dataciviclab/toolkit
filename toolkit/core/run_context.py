"""Run context lifecycle management.

This module is the public facade for run lifecycle. Storage/query and portability
have been migrated to dedicated sub-modules:
- run_records: path resolution, write, read, query
- run_record_portability: absolute-to-relative path migration
"""

from __future__ import annotations

import copy
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from toolkit.core.run_records import get_run_dir, write_run_record
from toolkit.version import __version__ as _toolkit_version


# --- Module-level constants ---
_LAYER_NAMES = ("raw", "clean", "mart")


# --- Lifecycle helpers (remain here, tight coupling with RunContext) ---


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _duration_seconds(started: str | None, finished: str | None) -> float | None:
    if started is None or finished is None:
        return None
    try:
        s = datetime.fromisoformat(started)
        f = datetime.fromisoformat(finished)
        return round((f - s).total_seconds(), 3)
    except Exception:
        return None


def _empty_layer_metrics() -> dict[str, Any]:
    return {"output_rows": None, "output_bytes": None, "col_count": None, "tables_count": None}


# --- RunContext ---------------------------------------------------------------


class RunContext:
    def __init__(
        self,
        dataset: str,
        year: int,
        *,
        root: Path | str,
        smoke: bool = False,
        pipeline_run_id: str | None = None,
    ) -> None:
        self.dataset = dataset
        self.year = year
        self.root = Path(root)
        self.smoke = smoke
        self.pipeline_run_id = pipeline_run_id
        self.run_id = (
            f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        )
        self.started_at = _now_iso()
        self.finished_at: str | None = None
        self.status = "RUNNING"
        self.layers = {
            layer: {
                "status": "PENDING",
                "started_at": None,
                "finished_at": None,
                "metrics": _empty_layer_metrics(),
            }
            for layer in _LAYER_NAMES
        }
        self.validations: dict[str, dict[str, Any]] = {layer: {} for layer in _LAYER_NAMES}
        self.source_urls: list[str] = []
        self.error: str | None = None
        self._runs_dir = get_run_dir(self.root, self.dataset, self.year)
        self._path = self._runs_dir / f"{self.run_id}.json"
        self.save()

    @property
    def path(self) -> Path:
        return self._path

    def to_dict(self) -> dict[str, Any]:
        layers_out: dict[str, dict[str, Any]] = copy.deepcopy(self.layers)
        for info in layers_out.values():
            info["duration_seconds"] = _duration_seconds(
                info.get("started_at"),
                info.get("finished_at"),
            )
        return {
            "dataset": self.dataset,
            "year": self.year,
            "toolkit_version": _toolkit_version,
            "run_id": self.run_id,
            "pipeline_run_id": self.pipeline_run_id,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_seconds": _duration_seconds(self.started_at, self.finished_at),
            "status": self.status,
            "layers": layers_out,
            "validations": copy.deepcopy(self.validations),
            "source_urls": list(self.source_urls),
            "smoke": self.smoke,
            "error": self.error,
        }

    def _layer(self, layer: str) -> dict[str, Any]:
        if layer not in self.layers:
            raise ValueError(f"Unknown layer: {layer}")
        return self.layers[layer]

    def _snapshot_state(self) -> tuple[Any, ...]:
        return (
            self.status,
            self.finished_at,
            self.error,
            copy.deepcopy(self.layers),
            copy.deepcopy(self.validations),
            list(self.source_urls),
        )

    def _restore_state(self, snapshot: tuple[Any, ...]) -> None:
        (
            self.status,
            self.finished_at,
            self.error,
            self.layers,
            self.validations,
            self.source_urls,
        ) = snapshot

    def _save_or_rollback(self, snapshot: tuple[Any, ...]) -> None:
        try:
            self.save()
        except Exception:
            self._restore_state(snapshot)
            raise

    def _is_terminal(self) -> bool:
        return self.status != "RUNNING"

    def start_layer(self, layer: str) -> None:
        """Segna l'avvio del layer; no-op documentato se il run è terminale."""
        info = self._layer(layer)
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        now = _now_iso()
        if info["started_at"] is None:
            info["started_at"] = now
        info["status"] = "PENDING"
        self._save_or_rollback(snapshot)

    def complete_layer(self, layer: str) -> None:
        """Segna il layer completato; no-op documentato se il run è terminale."""
        info = self._layer(layer)
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        now = _now_iso()
        if info["started_at"] is None:
            info["started_at"] = now
        info["finished_at"] = now
        info["status"] = "SUCCESS"
        self._save_or_rollback(snapshot)

    def fail_layer(self, layer: str, error_msg: str) -> None:
        """Segna il layer fallito; no-op documentato se il run è terminale."""
        info = self._layer(layer)
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        now = _now_iso()
        if info["started_at"] is None:
            info["started_at"] = now
        info["finished_at"] = now
        info["status"] = "FAILED"
        self.error = error_msg
        self._save_or_rollback(snapshot)

    def set_validation(self, layer: str, summary: dict[str, Any]) -> None:
        """Salva la validazione; no-op documentato se il run è terminale."""
        if layer not in self.validations:
            raise ValueError(f"Unknown validation layer: {layer}")
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        self.validations[layer] = summary
        self._save_or_rollback(snapshot)

    def set_layer_metrics(
        self,
        layer: str,
        *,
        output_rows: int | None = None,
        output_bytes: int | None = None,
        col_count: int | None = None,
        tables_count: int | None = None,
        source_urls: list[str] | None = None,
        skipped_sources: list[dict[str, Any]] | None = None,
        reused_sources: list[dict[str, Any]] | None = None,
    ) -> None:
        """Salva metriche/sorgenti; no-op documentato se il run è terminale."""
        info = self._layer(layer)
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        info["metrics"] = {
            "output_rows": output_rows,
            "output_bytes": output_bytes,
            "col_count": col_count,
            "tables_count": tables_count,
        }
        # Sorgenti `optional` saltate: senza questo, un run che ha perso una
        # fonte sarebbe indistinguibile da uno che ha caricato tutto.
        if skipped_sources:
            info["metrics"]["skipped_sources"] = list(skipped_sources)
        # Fonti riusate per fingerprint: è la metrica che dice se il
        # risparmio c'è davvero (e quanto) senza leggere il layer.
        if reused_sources:
            info["metrics"]["reused_sources"] = list(reused_sources)
        if source_urls:
            self.source_urls = list(dict.fromkeys(self.source_urls + source_urls))
        self._save_or_rollback(snapshot)

    def complete_run(self, *, success_with_warnings: bool = False) -> None:
        """Chiude il run; no-op documentato se è già terminale."""
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        self.finished_at = _now_iso()
        self.status = "SUCCESS_WITH_WARNINGS" if success_with_warnings else "SUCCESS"
        self._save_or_rollback(snapshot)

    def fail_run(self, error_msg: str) -> None:
        """Chiude il run come FAILED; no-op documentato se è già terminale."""
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        self.finished_at = _now_iso()
        self.status = "FAILED"
        self.error = error_msg
        self._save_or_rollback(snapshot)

    def abort_run(self, error_msg: str) -> None:
        """Chiude il run come ABORTED; no-op documentato se è già terminale."""
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        self.finished_at = _now_iso()
        self.status = "ABORTED"
        self.error = error_msg
        self._save_or_rollback(snapshot)

    def mark_dry_run(self) -> None:
        """Chiude il run come DRY_RUN; no-op documentato se è già terminale."""
        if self._is_terminal():
            return
        snapshot = self._snapshot_state()
        self.finished_at = _now_iso()
        self.status = "DRY_RUN"
        self._save_or_rollback(snapshot)

    def save(self) -> None:
        self._path = write_run_record(self._runs_dir, self.run_id, self.to_dict())
