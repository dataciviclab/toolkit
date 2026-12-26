"""Blocco ``last_run`` del registry.

L'ultima esecuzione è letta da ``toolkit.domain.readiness.run_state`` (che
risolve i path dal config e legge i JSON dei run records) — qui solo la
proiezione compatta verso ``registry.schema.json``.

Contratto v2: solo i tre fatti che i consumer leggono davvero (freschezza,
partizione, esito). ``run_id``, ``quality_score``, ``output_bytes``,
``duration_seconds`` restano nel run record del toolkit (``toolkit inspect
runs``): nel registry occupavano 127 KB su 45 repo senza lettori.

``last_run`` è l'esecuzione più recente su **tutte** le partizioni (non quella
dell'anno più alto: per i dataset previsionali l'anno massimo è nel futuro).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from toolkit.core.config import load_config
from toolkit.core.pipeline_run import list_pipeline_runs
from toolkit.domain.readiness import run_state


def latest_run_record(yml_path: str) -> dict[str, Any] | None:
    """Ultimo run record del toolkit per il config (attraverso tutte le partizioni).

    Usa ``run_state`` e il campo ``latest_run_record_abs`` (massimo
    ``started_at`` su tutte le partizioni, esposto dal toolkit).
    """
    try:
        state = run_state(yml_path)
    except Exception:
        return None
    return state.get("latest_run_record_abs")


def last_run(run_record: dict[str, Any] | None) -> dict[str, Any] | None:
    """Proietta un run record nel blocco ``last_run`` del registry.

    Ritorna None se il record non ha i campi minimi (year e status).
    """
    if not run_record:
        return None
    year = run_record.get("year")
    status = run_record.get("status")
    at = run_record.get("started_at") or run_record.get("finished_at")
    if year is None or not status or not at:
        return None
    return {"at": at, "year": year, "status": status}


def latest_pipeline_run_record(cfg_or_path: Any) -> dict[str, Any] | None:
    """Ultimo PipelineRun del dataset (padre autorevole), o None.

    Accetta una ``PipelineConfig`` già caricata oppure un path a ``dataset.yml``.
    """
    try:
        cfg = load_config(str(cfg_or_path)) if isinstance(cfg_or_path, (str, Path)) else cfg_or_path
        runs = list_pipeline_runs(cfg.root, cfg.dataset, limit=1)
    except Exception:
        return None
    return runs[0] if runs else None


def last_pipeline_run(pipeline_record: dict[str, Any] | None) -> dict[str, Any] | None:
    """Proietta un PipelineRun nel blocco additivo ``last_pipeline_run``.

    Il padre è autorevole: non si deduce l'esito dai figli. ``years`` elenca
    gli anni dei child dichiarati nel record.
    """
    if not pipeline_record:
        return None
    pipeline_run_id = pipeline_record.get("pipeline_run_id")
    status = pipeline_record.get("status")
    at = pipeline_record.get("started_at") or pipeline_record.get("finished_at")
    if not pipeline_run_id or not status or not at:
        return None
    children = pipeline_record.get("children")
    years: list[int] = []
    if isinstance(children, list):
        for child in children:
            if not isinstance(child, dict):
                continue
            year = child.get("year")
            if isinstance(year, int) and not isinstance(year, bool):
                years.append(year)
    return {
        "pipeline_run_id": str(pipeline_run_id),
        "at": at,
        "status": status,
        "years": sorted(set(years)),
    }


__all__ = [
    "last_pipeline_run",
    "last_run",
    "latest_pipeline_run_record",
    "latest_run_record",
]
