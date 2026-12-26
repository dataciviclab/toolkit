"""A3.3 — recovery esplicita e conservativa dei record ``RUNNING``.

Policy:

- nessuna chiusura automatica: leggere o elencare i record non modifica mai
  file;
- la lista dei ``RUNNING`` riporta ogni record come indeterminato (non esiste
  metadato di processo/PID/heartbeat) e richiede un'azione esplicita;
- la chiusura modifica **un solo record**, solo se è ancora ``RUNNING``, solo
  verso ``ABORTED`` o ``FAILED`` (mai ``SUCCESS``), con ``finished_at``,
  ``duration_seconds``, ``error`` e un blocco ``recovery``;
- i record legacy (senza schema/link correnti) restano ``RUNNING`` salvo
  richiesta esplicita aggiuntiva ``allow_legacy=True``;
- un record già terminale è un no-op documentato.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from toolkit.core.paths import to_root_relative
from toolkit.core.pipeline_run import PIPELINE_RUNS_DIRNAME, get_pipeline_run_dir
from toolkit.core.run_context import _duration_seconds, _now_iso
from toolkit.core.run_records import get_run_dir, write_run_record

RECOVERY_STATUSES = ("ABORTED", "FAILED")
_INDETERMINATE_NOTE = (
    "nessun metadato di processo (PID/heartbeat): record indeterminato; nessuna chiusura automatica"
)


class RecoveryError(ValueError):
    """Input o record non recuperabile in modo esplicito."""


def _validate_record_id(record_id: str) -> str:
    if not isinstance(record_id, str) or not record_id.strip():
        raise RecoveryError("record id mancante o vuoto")
    value = record_id.strip()
    if value in {".", ".."} or "/" in value or "\\" in value or "\x00" in value:
        raise RecoveryError(f"record id non valido: {record_id!r}")
    return value


def _read_raw_record(path: Path) -> dict[str, Any] | None:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, UnicodeDecodeError):
        return None
    return payload if isinstance(payload, dict) else None


def _rel_path(path: Path, root: Path) -> str:
    try:
        return to_root_relative(path, root)
    except ValueError:
        return str(path)


def _is_legacy_year(record: dict[str, Any]) -> bool:
    return not bool(record.get("pipeline_run_id"))


def _is_legacy_pipeline(record: dict[str, Any]) -> bool:
    return record.get("record_type") != "pipeline_run"


def _year_record_summary(
    path: Path,
    dataset: str,
    root: Path,
    record: dict[str, Any],
    *,
    year: int | str | None = None,
) -> dict[str, Any]:
    record_year = record.get("year", year)
    layers = record.get("layers") if isinstance(record.get("layers"), dict) else {}
    return {
        "kind": "year_run",
        "dataset": str(record.get("dataset") or dataset),
        "year": record_year,
        "id": str(record.get("run_id") or path.stem),
        "path": _rel_path(path, root),
        "status": record.get("status"),
        "started_at": record.get("started_at"),
        "finished_at": record.get("finished_at"),
        "error": record.get("error"),
        "pipeline_run_id": record.get("pipeline_run_id"),
        "legacy": _is_legacy_year(record),
        "classification": "legacy_indeterminate" if _is_legacy_year(record) else "indeterminate",
        "note": _INDETERMINATE_NOTE,
        "layers": {
            name: (layers.get(name) or {}).get("status")
            for name in ("raw", "clean", "mart")
            if isinstance(layers, dict)
        },
    }


def _effective_child_status(root: Path, dataset: str, child: dict[str, Any]) -> str | None:
    """Stato reale del child se il file esiste, altrimenti quello nel padre.

    Il child nel ``children[]`` del PipelineRun può essere rimasto ``RUNNING``
    dopo una recovery esplicita del record annuale: per warning/report si legge
    il record annuale effettivo (se disponibile).
    """
    recorded = child.get("status")
    candidates: list[Path] = []
    path_value = child.get("path")
    if isinstance(path_value, str) and path_value:
        p = Path(path_value)
        candidates.append(p if p.is_absolute() else root / p)
    year = child.get("year")
    run_id = child.get("run_id")
    if isinstance(year, int) and not isinstance(year, bool) and isinstance(run_id, str) and run_id:
        candidates.append(get_run_dir(root, dataset, year) / f"{run_id}.json")
    for candidate in candidates:
        if not candidate.is_file():
            continue
        payload = _read_raw_record(candidate)
        if payload is not None and isinstance(payload.get("status"), str):
            return str(payload["status"])
    return str(recorded) if isinstance(recorded, str) else None


def _pipeline_record_summary(
    path: Path,
    dataset: str,
    root: Path,
    record: dict[str, Any],
) -> dict[str, Any]:
    raw_children = record.get("children")
    children: list[Any] = raw_children if isinstance(raw_children, list) else []
    children_running = 0
    for child in children:
        if isinstance(child, dict) and _effective_child_status(root, dataset, child) == "RUNNING":
            children_running += 1
    return {
        "kind": "pipeline_run",
        "dataset": str(record.get("dataset") or dataset),
        "year": None,
        "id": str(record.get("pipeline_run_id") or path.stem),
        "path": _rel_path(path, root),
        "status": record.get("status"),
        "started_at": record.get("started_at"),
        "finished_at": record.get("finished_at"),
        "error": record.get("error"),
        "pipeline_run_id": None,
        "legacy": _is_legacy_pipeline(record),
        "classification": (
            "legacy_indeterminate" if _is_legacy_pipeline(record) else "indeterminate"
        ),
        "note": _INDETERMINATE_NOTE,
        "children_count": len(children),
        "children_running": children_running,
    }


def list_running_records(root: str | Path, dataset: str | None = None) -> list[dict[str, Any]]:
    """Elenca in sola lettura i record annuali e PipelineRun in stato RUNNING.

    Non modifica alcun file: restituisce evidenza e classificazione
    conservativa (tutti indeterminati, senza metadato di processo).
    """
    root_dir = Path(root)
    runs_root = root_dir / "data" / "_runs"
    if not runs_root.is_dir():
        return []

    if dataset is not None:
        dataset_dirs = [runs_root / dataset] if (runs_root / dataset).is_dir() else []
    else:
        dataset_dirs = sorted(
            path for path in runs_root.iterdir() if path.is_dir() and not path.name.startswith(".")
        )

    found: list[dict[str, Any]] = []
    for ds_dir in dataset_dirs:
        ds_name = ds_dir.name
        pipeline_dir = ds_dir / PIPELINE_RUNS_DIRNAME
        if pipeline_dir.is_dir():
            for path in sorted(pipeline_dir.glob("*.json")):
                record = _read_raw_record(path)
                if record is None or record.get("status") != "RUNNING":
                    continue
                found.append(_pipeline_record_summary(path, ds_name, root_dir, record))

        for year_dir in sorted(ds_dir.iterdir()):
            if not year_dir.is_dir() or year_dir.name == PIPELINE_RUNS_DIRNAME:
                continue
            for path in sorted(year_dir.glob("*.json")):
                record = _read_raw_record(path)
                if record is None or record.get("status") != "RUNNING":
                    continue
                year_value: int | str | None = (
                    int(year_dir.name) if year_dir.name.isdigit() else year_dir.name
                )
                found.append(_year_record_summary(path, ds_name, root_dir, record, year=year_value))

    found.sort(key=lambda item: (str(item.get("started_at") or ""), str(item.get("path") or "")))
    found.reverse()
    return found


def _normalize_target_status(status: str) -> str:
    value = str(status).strip().upper()
    if value not in RECOVERY_STATUSES:
        raise RecoveryError(
            f"status di recovery non valido: {status!r} (ammessi: {', '.join(RECOVERY_STATUSES)})"
        )
    return value


def _apply_record_recovery(
    path: Path,
    root: Path,
    record: dict[str, Any],
    *,
    run_dir_for_write: Path,
    record_id: str,
    kind: str,
    target_status: str,
    reason: str | None,
    apply: bool,
    allow_legacy: bool,
    legacy: bool,
    extra_warnings: list[str] | None = None,
) -> dict[str, Any]:
    warnings = list(extra_warnings or [])
    dataset = str(record.get("dataset") or "")
    year = record.get("year")
    summary: dict[str, Any] = {
        "kind": kind,
        "dataset": dataset,
        "year": year if kind == "year_run" else None,
        "id": record_id,
        "path": _rel_path(path, root),
        "previous_status": record.get("status"),
        "status": record.get("status"),
        "applied": False,
        "changed": False,
        "dry_run": not apply,
        "would_change": False,
        "reason": reason,
        "warnings": warnings,
    }

    if record.get("status") != "RUNNING":
        warnings.append(f"record già terminale (status={record.get('status')}): nessuna modifica")
        return summary

    if legacy and not allow_legacy:
        raise RecoveryError(
            f"record {kind} legacy/indeterminato {record_id}: resta RUNNING; "
            "per chiudere esplicitamente serve allow_legacy/--allow-legacy"
        )

    legacy_note = "record legacy/indeterminato: chiusura solo su richiesta esplicita"
    if legacy:
        warnings.append(legacy_note)
    else:
        warnings.append(
            "nessun metadato di processo: chiusura basata su richiesta esplicita dell'operatore"
        )

    finished_at = _now_iso()
    reason_text = (reason or "").strip() or "recovery esplicita"
    updated = dict(record)
    updated["status"] = target_status
    updated["finished_at"] = finished_at
    updated["duration_seconds"] = _duration_seconds(record.get("started_at"), finished_at)
    existing_error = record.get("error")
    if isinstance(existing_error, str) and existing_error.strip():
        updated["error"] = (
            existing_error if reason_text in existing_error else f"{existing_error}; {reason_text}"
        )
    else:
        updated["error"] = reason_text
    if kind == "pipeline_run":
        updated["failure_kind"] = "blocking" if target_status == "FAILED" else None
    updated["recovery"] = {
        "at": finished_at,
        "from_status": "RUNNING",
        "to_status": target_status,
        "reason": reason_text,
    }

    summary.update(
        {
            "status": target_status,
            "would_change": True,
            "reason": reason_text,
            "finished_at": finished_at,
            "warnings": warnings,
        }
    )
    if not apply:
        summary["planned_record"] = updated
        return summary

    write_run_record(run_dir_for_write, record_id, updated)
    summary.update({"applied": True, "changed": True, "record": updated})
    return summary


def recover_year_run(
    root: str | Path,
    dataset: str,
    run_id: str,
    *,
    year: int | None = None,
    status: str = "ABORTED",
    reason: str | None = None,
    apply: bool = False,
    allow_legacy: bool = False,
) -> dict[str, Any]:
    """Chiude esplicitamente un singolo record annuale RUNNING."""
    root_dir = Path(root)
    target_status = _normalize_target_status(status)
    record_id = _validate_record_id(run_id)

    if year is None:
        matches = [
            path
            for year_dir in sorted((root_dir / "data" / "_runs" / dataset).glob("*"))
            if year_dir.is_dir() and year_dir.name != PIPELINE_RUNS_DIRNAME
            for path in year_dir.glob(f"{record_id}.json")
        ]
        if not matches:
            raise RecoveryError(f"record annuale non trovato per dataset={dataset!r}: {record_id}")
        path = matches[0]
        run_dir_for_write = path.parent
        year_value: int | str | None = (
            int(path.parent.name) if path.parent.name.isdigit() else path.parent.name
        )
    else:
        run_dir_for_write = get_run_dir(root_dir, dataset, year)
        path = run_dir_for_write / f"{record_id}.json"
        year_value = year
        if not path.is_file():
            raise RecoveryError(f"record annuale non trovato: {path}")

    record = _read_raw_record(path)
    if record is None:
        raise RecoveryError(f"record annuale illeggibile o non JSON: {path}")

    return _apply_record_recovery(
        path,
        root_dir,
        record,
        run_dir_for_write=run_dir_for_write,
        record_id=record_id,
        kind="year_run",
        target_status=target_status,
        reason=reason,
        apply=apply,
        allow_legacy=allow_legacy,
        legacy=_is_legacy_year(record),
        extra_warnings=(
            [f"padre pipeline_run_id={record.get('pipeline_run_id')} non modificato"]
            if record.get("pipeline_run_id")
            else []
        ),
    ) | {"year": year_value}


def recover_pipeline_run(
    root: str | Path,
    dataset: str,
    pipeline_run_id: str,
    *,
    status: str = "ABORTED",
    reason: str | None = None,
    apply: bool = False,
    allow_legacy: bool = False,
) -> dict[str, Any]:
    """Chiude esplicitamente un singolo PipelineRun RUNNING."""
    root_dir = Path(root)
    target_status = _normalize_target_status(status)
    record_id = _validate_record_id(pipeline_run_id)
    pipeline_dir = get_pipeline_run_dir(root_dir, dataset)
    path = pipeline_dir / f"{record_id}.json"
    if not path.is_file():
        raise RecoveryError(f"PipelineRun non trovato: {path}")

    record = _read_raw_record(path)
    if record is None:
        raise RecoveryError(f"PipelineRun illeggibile o non JSON: {path}")

    raw_children = record.get("children")
    children: list[Any] = raw_children if isinstance(raw_children, list) else []
    running_children = 0
    for child in children:
        if (
            isinstance(child, dict)
            and _effective_child_status(root_dir, dataset, child) == "RUNNING"
        ):
            running_children += 1
    extra_warnings: list[str] = []
    if running_children:
        extra_warnings.append(
            f"{running_children} child run ancora RUNNING: non modificati dalla recovery del padre"
        )

    result = _apply_record_recovery(
        path,
        root_dir,
        record,
        run_dir_for_write=pipeline_dir,
        record_id=record_id,
        kind="pipeline_run",
        target_status=target_status,
        reason=reason,
        apply=apply,
        allow_legacy=allow_legacy,
        legacy=_is_legacy_pipeline(record),
        extra_warnings=extra_warnings,
    )
    result["year"] = None
    return result
