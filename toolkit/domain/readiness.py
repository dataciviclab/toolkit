"""Diagnostica: summary layer, run_state, review_readiness.

Implementazione condivisa per la CLI.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none
from toolkit.core.metadata import operational_config_hash, sha256_file
from toolkit.core.paths import METADATA, layer_dataset_dir
from toolkit.core.publication import PublicationIntegrityError, verify_publication
from toolkit.core.run_records import get_run_dir, list_runs

from toolkit.domain.inspect_utils import (
    _check_run_record_coherence,
    _exists,
)
from toolkit.domain.path_resolver import payload_for_year as _payload_for_year
from toolkit.core.config import ensure_dict, load_config
from toolkit.core.duckdb_config import memory_limit_for
from toolkit.core.duckdb_shape import parquet_row_count
from toolkit.profile.raw import profile_warning_messages

_LAYER_NAMES = ("raw", "clean", "mart")


def _run_started_at(record: dict[str, Any]) -> datetime | None:
    """``started_at`` del run record normalizzato a UTC (None se assente/invalido)."""
    value = record.get("started_at")
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _run_file_started_at(path: Path) -> datetime | None:
    """Timestamp UTC dal prefisso del ``run_id`` nel nome file (fallback legacy)."""
    stem = path.name.split("_", 1)[0]
    try:
        return datetime.strptime(stem, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
    except ValueError:
        return None


# ---------------------------------------------------------------------------
# run_state
# ---------------------------------------------------------------------------


def run_state(
    config_path: str, year: int | None = None, *, _cfg: Any | None = None
) -> dict[str, Any]:
    """Stato della run directory: file presenti, latest run, anni visti.

    Returns:
        Dict con stato della run directory.

    Raises:
        FileNotFoundError: config o directory non trovata.
    """
    cfg = _cfg if _cfg is not None else load_config(config_path)
    _target_year: int = year if year is not None else (max(cfg.years) if cfg.years else 0)
    paths = _payload_for_year(cfg, _target_year, include_publication=False)

    run_dir = Path(paths["paths"]["run_dir"])
    run_files = sorted(run_dir.glob("*.json")) if run_dir.exists() else []

    latest_run = paths.get("latest_run")
    latest_payload: dict[str, Any] | None = None
    if latest_run and latest_run.get("path"):
        latest_path = Path(latest_run["path"])
        if latest_path.exists():
            latest_payload = read_json_or_none(latest_path)

    years_seen = (
        sorted({p.parent.name for p in run_dir.parent.glob("*/*.json") if p.parent.name.isdigit()})
        if run_dir.parent.exists()
        else []
    )

    # Ultimo run record assoluto: attraverso TUTTE le partizioni con run
    # records (non solo il target year). È l'esecuzione più recente per
    # ``started_at`` (con fallback al nome file se il campo manca o non è
    # parsabile). Non basta ordinare il nome file: due run nello stesso
    # secondo condividono il prefisso del ``run_id`` e il suffisso casuale
    # deciderebbe l'ordine, scegliendo anche una partizione più vecchia.
    # Usato dai consumer aggregati (registry builder).
    latest_run_record_abs: dict[str, Any] | None = None
    if years_seen:
        year_files = [
            path for path in sorted(run_dir.parent.glob("*/*.json")) if path.parent.name.isdigit()
        ]
        if year_files:
            epoca = datetime.min.replace(tzinfo=UTC)
            candidati: list[tuple[datetime, str, dict[str, Any]]] = []
            for path in year_files:
                record = read_json_or_none(path)
                if isinstance(record, dict):
                    started = _run_started_at(record) or _run_file_started_at(path) or epoca
                    candidati.append((started, path.name, record))
            if candidati:
                latest_run_record_abs = max(candidati, key=lambda c: (c[0], c[1]))[2]

    return {
        "dataset": paths.get("dataset"),
        "config_path": str(config_path),
        "requested_year": year,
        "run_dir": str(run_dir),
        "run_dir_exists": run_dir.exists(),
        "run_file_count": len(run_files),
        "years_seen": years_seen,
        "latest_run": latest_run,
        "latest_run_record": latest_payload,
        "latest_run_record_abs": latest_run_record_abs,
    }


# ---------------------------------------------------------------------------
# summary
# ---------------------------------------------------------------------------


def _layer_execution_history(run_dir: Path) -> dict[str, dict[str, Any]]:
    """Ultimo esito non-PENDING per layer attraverso i run record.

    Un run parziale (es. ``run mart``) lascia gli altri layer a ``PENDING``:
    non e' un'esecuzione di quei layer, quindi si scorrono i record dal piu'
    recente e si prende il primo esito reale per ciascun layer.
    """
    history: dict[str, dict[str, Any]] = {}
    for record in list_runs(run_dir):
        layers = record.get("layers") or {}
        validations = record.get("validations") or {}
        for layer_name in _LAYER_NAMES:
            if layer_name in history:
                continue
            info = layers.get(layer_name) or {}
            status = info.get("status")
            if not status or status == "PENDING":
                continue
            history[layer_name] = {
                "record": record,
                "layer": info,
                "validation": validations.get(layer_name) or {},
            }
    return history


def _layer_run_status(item: dict[str, Any]) -> dict[str, Any]:
    """Riassunto compatto dell'esecuzione di un layer da un record storico."""
    record = item["record"]
    layer_info = item["layer"]
    layer_val = item["validation"]
    metrics = layer_info.get("metrics") or {}
    layer_summary = (
        (layer_val.get("summary") or {}) if isinstance(layer_val.get("summary"), dict) else {}
    )
    stats = (
        (layer_summary.get("stats") or layer_val.get("stats") or {})
        if isinstance(layer_summary.get("stats"), dict) or isinstance(layer_val.get("stats"), dict)
        else {}
    )
    return {
        "status": layer_info.get("status", "PENDING"),
        "run_id": record.get("run_id"),
        "run_started_at": record.get("started_at"),
        "run_record_status": record.get("status"),
        "validation_passed": layer_val.get("passed"),
        "validation_errors": layer_val.get("errors_count", 0),
        "validation_warnings": layer_val.get("warnings_count", 0),
        "quality_score": layer_val.get("quality_score"),
        "output_rows": metrics.get("output_rows"),
        "col_count": metrics.get("col_count"),
        "output_bytes": metrics.get("output_bytes"),
        "tables_count": metrics.get("tables_count"),
        # Da clean validation stats
        "raw_rows": stats.get("raw_rows"),
        "clean_rows": stats.get("clean_rows"),
        "paqa_score": stats.get("paqa_score"),
        "row_drop_pct": stats.get("row_drop_pct"),
    }


def _effective_layer_state(
    *,
    applicable: bool,
    output_state: str,
    execution: dict[str, Any] | None,
    metadata: dict[str, Any] | None,
    current_operational_hash: str | None,
    upstream_problem: str | None = None,
    config_problem: str | None = None,
    publication: dict[str, Any] | None = None,
) -> tuple[str, str | None]:
    """Stato effettivo = esito esecuzione ∩ output presenti su disco.

    Stati: ``not_applicable``, ``failed``, ``missing``, ``partial``,
    ``stale``, ``present``. Il confronto di freschezza usa solo l'hash
    operativo del layer (non description/tags/category).
    """
    if not applicable:
        return "not_applicable", "layer non applicabile alla configurazione"

    execution = execution or {}
    metadata = metadata or {}
    if execution.get("status") == "FAILED" or execution.get("validation_passed") is False:
        if execution.get("validation_passed") is False:
            return "failed", "ultima validazione fallita"
        return "failed", "ultima esecuzione fallita"

    if output_state == "none":
        return "missing", "output atteso assente"
    if output_state == "partial":
        return "partial", "output atteso parziale"

    if publication and publication.get("status") == "incoherent":
        errors = publication.get("errors") or []
        reason = str(errors[0]) if errors else "pubblicazione incoerente (hash/bytes)"
        return "incoherent", reason

    if config_problem:
        return "stale", config_problem
    meta_hash = metadata.get("operational_config_hash")
    if meta_hash and current_operational_hash and meta_hash != current_operational_hash:
        return "stale", "operational_config_hash diverso dalla configurazione operativa corrente"
    if upstream_problem:
        return "stale", upstream_problem

    exec_run_id = execution.get("run_id")
    meta_run_id = metadata.get("run_id")
    if exec_run_id and meta_run_id and exec_run_id != meta_run_id:
        return "stale", f"run_id metadata {meta_run_id} != ultima esecuzione {exec_run_id}"

    return "present", None


def _files_by_name(directory: Path) -> dict[str, Path]:
    if not directory.is_dir():
        return {}
    return {path.name: path for path in directory.iterdir() if path.is_file()}


def _clean_files_by_name(root: Path, dataset: str) -> dict[str, Path]:
    clean_ds = layer_dataset_dir(root, "clean", dataset)
    files: dict[str, Path] = {}
    if clean_ds.is_dir():
        for path in clean_ds.glob("*/*.parquet"):
            if path.is_file():
                files[path.name] = path
    return files


def _input_hash_check(metadata: dict[str, Any], files_by_name: dict[str, Path]) -> dict[str, Any]:
    """Confronta gli input dichiarati nel metadata con i file upstream correnti.

    Distingue: verificato, parziale (alcuni input non risolvibili), mismatch,
    non verificato (nessun input verificabile).
    """
    checked = 0
    unchecked = 0
    for entry in metadata.get("inputs") or []:
        if not isinstance(entry, dict):
            continue
        name = entry.get("file")
        if not name:
            continue
        path = files_by_name.get(str(name))
        if path is None or not path.is_file():
            unchecked += 1
            continue
        expected = entry.get("sha256")
        if not expected:
            unchecked += 1
            continue
        expected_bytes = entry.get("bytes")
        if isinstance(expected_bytes, int):
            try:
                actual_bytes = path.stat().st_size
            except OSError:
                unchecked += 1
                continue
            if actual_bytes != expected_bytes:
                return {
                    "status": "mismatch",
                    "reason": f"upstream input cambiato: {name}",
                    "checked": checked + 1,
                    "unchecked": unchecked,
                }
        try:
            actual_sha = sha256_file(path)
        except OSError:
            unchecked += 1
            continue
        checked += 1
        if actual_sha != expected:
            return {
                "status": "mismatch",
                "reason": f"upstream input sha256 diverso: {name}",
                "checked": checked,
                "unchecked": unchecked,
            }
    if checked == 0:
        return {
            "status": "not_verified",
            "reason": "nessun input upstream verificabile",
            "checked": 0,
            "unchecked": unchecked,
        }
    if unchecked > 0:
        return {
            "status": "partial",
            "reason": f"{unchecked} input upstream non verificabili",
            "checked": checked,
            "unchecked": unchecked,
        }
    return {"status": "verified", "reason": None, "checked": checked, "unchecked": 0}


def _config_freshness(
    metadata: dict[str, Any],
    current_operational_hash: str | None,
    *,
    applicable: bool,
) -> dict[str, Any]:
    if not applicable:
        return {"status": "not_applicable", "reason": None}
    if not metadata:
        return {"status": "not_available", "reason": "metadata assente"}
    meta_hash = metadata.get("operational_config_hash")
    if not meta_hash:
        return {
            "status": "legacy_unverified",
            "reason": "operational_config_hash assente (metadata legacy)",
        }
    if current_operational_hash and meta_hash != current_operational_hash:
        return {"status": "mismatch", "reason": "operational_config_hash diverso"}
    return {"status": "verified", "reason": None}


def _mart_expected_layouts(mart_cfg: Any) -> tuple[bool, bool]:
    """Restituisce ``(annuale, flat)`` in base alle tabelle MART dichiarate."""
    has_per_year = False
    has_flat = False
    for table in getattr(mart_cfg, "tables", None) or []:
        if isinstance(table, dict):
            name = table.get("name")
            years = table.get("years")
        else:
            name = getattr(table, "name", None)
            years = getattr(table, "years", None)
        if not name:
            continue
        if years:
            has_flat = True
        else:
            has_per_year = True
    return has_per_year, has_flat


def _combine_config_freshness(
    items: list[tuple[str, dict[str, Any], str | None]],
) -> tuple[dict[str, Any], str | None]:
    """Combina la freshness di configurazione delle famiglie MART presenti."""
    if not items:
        return {"status": "not_applicable", "reason": None}, None
    evaluated: list[tuple[str, dict[str, Any]]] = [
        (label, _config_freshness(metadata, current_hash, applicable=True))
        for label, metadata, current_hash in items
    ]
    multi = len(evaluated) > 1

    def _label(label: str, reason: Any) -> str | None:
        if reason is None:
            return None
        return f"{label}: {reason}" if multi else str(reason)

    statuses = [str(fr.get("status") or "") for _label_name, fr in evaluated]
    if "mismatch" in statuses:
        status = "mismatch"
    elif "not_available" in statuses:
        status = "not_available"
    elif "legacy_unverified" in statuses:
        status = "legacy_unverified"
    else:
        status = "verified"

    reasons: list[str] = []
    mismatch_reasons: list[str] = []
    for label, fr in evaluated:
        if fr.get("status") == "verified":
            continue
        reason = _label(label, fr.get("reason"))
        if reason:
            reasons.append(reason)
            if fr.get("status") == "mismatch":
                mismatch_reasons.append(reason)
    if status == "verified":
        return {"status": "verified", "reason": None}, None
    problem = "; ".join(mismatch_reasons) if mismatch_reasons else None
    return {"status": status, "reason": "; ".join(reasons) or None}, problem


def _combine_mart_upstream_checks(
    items: list[tuple[str, dict[str, Any], dict[str, Path]]],
) -> tuple[dict[str, Any], str | None]:
    """Combina i check degli input upstream delle famiglie MART presenti."""
    if not items:
        return (
            {"status": "not_applicable", "reason": None, "checked": 0, "unchecked": 0},
            None,
        )
    evaluated: list[tuple[str, dict[str, Any]]] = [
        (label, _input_hash_check(metadata, files_by_name))
        for label, metadata, files_by_name in items
    ]
    multi = len(evaluated) > 1

    def _label(label: str, reason: Any) -> str | None:
        if reason is None:
            return None
        return f"{label}: {reason}" if multi else str(reason)

    checked = sum(int(fr.get("checked") or 0) for _label_name, fr in evaluated)
    unchecked = sum(int(fr.get("unchecked") or 0) for _label_name, fr in evaluated)
    statuses = [str(fr.get("status") or "") for _label_name, fr in evaluated]
    if "mismatch" in statuses:
        status = "mismatch"
    elif checked == 0:
        status = "not_verified"
    elif unchecked > 0 or any(item != "verified" for item in statuses):
        status = "partial"
    else:
        status = "verified"

    reasons: list[str] = []
    mismatch_reasons: list[str] = []
    for label, fr in evaluated:
        if fr.get("status") == "verified":
            continue
        reason = _label(label, fr.get("reason"))
        if reason:
            reasons.append(reason)
            if fr.get("status") == "mismatch":
                mismatch_reasons.append(reason)
    if status == "verified":
        return {"status": "verified", "reason": None, "checked": checked, "unchecked": 0}, None
    problem = "; ".join(mismatch_reasons) if mismatch_reasons else None
    return (
        {
            "status": status,
            "reason": "; ".join(reasons) or None,
            "checked": checked,
            "unchecked": unchecked,
        },
        problem,
    )


def _raw_output_state(
    raw_dir: Path,
    primary_output_path: str | None,
    primary_output_file: str | None,
) -> str:
    if primary_output_file:
        if _exists(primary_output_path):
            return "full"
        has_other = raw_dir.exists() and any(
            p.is_file() and p.name != METADATA for p in raw_dir.iterdir()
        )
        return "partial" if has_other else "none"
    has_files = raw_dir.exists() and any(
        p.is_file() and p.name != METADATA for p in raw_dir.iterdir()
    )
    return "full" if has_files else "none"


def _not_applicable_publication() -> dict[str, Any]:
    return {
        "status": "not_applicable",
        "errors": [],
        "warnings": [],
        "checked": 0,
        "outputs": [],
    }


def _publication_check(layer_dir: Path, *, applicable: bool = True) -> dict[str, Any]:
    if not applicable:
        return _not_applicable_publication()
    return verify_publication(layer_dir).to_dict()


def _publication_from_payload(
    paths: dict[str, Any],
    *,
    applicable: bool,
    layer_dir: Path,
) -> dict[str, Any]:
    if not applicable:
        return _not_applicable_publication()
    publication = paths.get("publication")
    if isinstance(publication, dict):
        return publication
    return _publication_check(layer_dir)


def _combine_publication_checks(
    checks: list[dict[str, Any]],
) -> dict[str, Any]:
    if not checks:
        return _not_applicable_publication()
    errors: list[str] = []
    warnings: list[str] = []
    outputs: list[dict[str, Any]] = []
    checked = 0
    statuses: list[str] = []
    for check in checks:
        statuses.append(str(check.get("status") or ""))
        errors.extend(str(item) for item in check.get("errors") or [])
        warnings.extend(str(item) for item in check.get("warnings") or [])
        checked += int(check.get("checked") or 0)
        for entry in check.get("outputs") or []:
            if isinstance(entry, dict):
                outputs.append(dict(entry))
    if "incoherent" in statuses:
        status = "incoherent"
    elif "valid" in statuses:
        status = "valid"
    elif "legacy" in statuses:
        status = "legacy"
    elif "missing_metadata" in statuses:
        status = "missing_metadata"
    else:
        return _not_applicable_publication()
    return {
        "status": status,
        "errors": errors,
        "warnings": warnings,
        "checked": checked,
        "outputs": outputs,
    }


def summary(
    config_path: str | None = None, year: int | None = None, *, _cfg: Any | None = None
) -> dict[str, Any]:
    """Layer-level overview with existence checks.

    Restituisce una panoramica dei layer raw/clean/mart: path, esistenza,
    validation, run status. Legge i dati dal disco, non esegue la pipeline.

    Returns:
        Dict con stato dei layer.

    Raises:
        FileNotFoundError: config non trovata.
    """
    cfg = _cfg if _cfg is not None else load_config(config_path)
    _target_year: int = year if year is not None else (max(cfg.years) if cfg.years else 0)
    paths = _payload_for_year(cfg, _target_year)

    raw_paths = paths["paths"]["raw"]
    clean_paths = paths["paths"]["clean"]
    mart_paths = paths["paths"]["mart"]
    run_dir = Path(paths["paths"]["run_dir"])

    raw_applicable = not (cfg.is_mart_only or cfg.raw_disabled)
    clean_applicable = not cfg.is_mart_only
    mart_applicable = bool(cfg.mart.tables)

    raw_dir = Path(raw_paths["dir"])
    clean_dir = Path(clean_paths["dir"])
    mart_dir = Path(mart_paths["dir"])
    mart_outputs = list(mart_paths.get("outputs") or [])
    missing_mart_outputs = [output for output in mart_outputs if not _exists(output)]

    raw_hints = (paths.get("raw_hints") or {}) if raw_applicable else {}
    primary_output_file = raw_hints.get("primary_output_file")
    primary_output_path = str(raw_dir / primary_output_file) if primary_output_file else None

    latest_run = paths.get("latest_run") or {}
    latest_run_path = latest_run.get("path")

    run_files = sorted(run_dir.glob("*.json")) if run_dir.exists() else []
    run_file_count = paths.get("run_file_count", len(run_files))
    years_seen = paths.get("years_seen", [])

    latest_run_record: dict[str, Any] | None = None
    if latest_run_path and Path(latest_run_path).exists():
        latest_run_record = read_json_or_none(Path(latest_run_path))

    raw_cfg = ensure_dict(cfg.raw) or {}
    clean_cfg = ensure_dict(cfg.clean) or {}
    mart_cfg = ensure_dict(cfg.mart) or {}
    support_cfg = ensure_dict(cfg.support) or []
    raw_operational_hash = operational_config_hash(
        "raw", dataset=cfg.dataset, year=_target_year, raw_cfg=raw_cfg
    )
    clean_operational_hash = operational_config_hash(
        "clean",
        dataset=cfg.dataset,
        year=_target_year,
        base_dir=cfg.base_dir,
        clean_cfg=clean_cfg,
        support_cfg=support_cfg,
    )
    mart_operational_hash_year = operational_config_hash(
        "mart",
        dataset=cfg.dataset,
        year=_target_year,
        base_dir=cfg.base_dir,
        mart_cfg=mart_cfg,
        support_cfg=support_cfg,
    )
    mart_operational_hash_flat = operational_config_hash(
        "mart",
        dataset=cfg.dataset,
        year=None,
        base_dir=cfg.base_dir,
        mart_cfg=mart_cfg,
        support_cfg=support_cfg,
    )
    raw_metadata = read_json_or_none(Path(raw_paths["metadata"])) or {} if raw_applicable else {}
    clean_metadata = (
        read_json_or_none(Path(clean_paths["metadata"])) or {} if clean_applicable else {}
    )
    per_year_mart_metadata = read_json_or_none(Path(mart_paths["metadata"])) or {}
    flat_mart_metadata = (
        read_json_or_none(layer_dataset_dir(cfg.root, "mart", cfg.dataset) / METADATA) or {}
    )
    per_year_mart_expected, flat_mart_expected = _mart_expected_layouts(cfg.mart)
    mart_families: list[tuple[str, dict[str, Any], str | None]] = []
    if mart_applicable:
        if per_year_mart_expected or (not per_year_mart_expected and not flat_mart_expected):
            mart_families.append(("per_year", per_year_mart_metadata, mart_operational_hash_year))
        if flat_mart_expected:
            mart_families.append(("flat", flat_mart_metadata, mart_operational_hash_flat))
    if per_year_mart_expected:
        mart_metadata = per_year_mart_metadata
    elif flat_mart_expected:
        mart_metadata = flat_mart_metadata
    else:
        mart_metadata = per_year_mart_metadata or flat_mart_metadata

    raw_publication = _publication_from_payload(
        raw_paths, applicable=raw_applicable, layer_dir=raw_dir
    )
    clean_publication = _publication_from_payload(
        clean_paths, applicable=clean_applicable, layer_dir=clean_dir
    )
    mart_publication = _publication_from_payload(
        mart_paths, applicable=mart_applicable, layer_dir=mart_dir
    )

    warnings: list[str] = []
    if raw_applicable and primary_output_file and not _exists(primary_output_path):
        warnings.append("raw_output_missing")
    if clean_applicable and not _exists(clean_paths.get("output")):
        warnings.append("clean_output_missing")
    if mart_applicable and missing_mart_outputs:
        warnings.append("mart_outputs_missing")
    if raw_publication.get("status") == "incoherent":
        warnings.append("raw_publication_incoherent")
    if clean_publication.get("status") == "incoherent":
        warnings.append("clean_publication_incoherent")
    if mart_publication.get("status") == "incoherent":
        warnings.append("mart_publication_incoherent")
    if latest_run_path and not _exists(latest_run_path):
        warnings.append("latest_run_record_missing")

    # Ultimo esito per layer aggregato attraverso run record parziali.
    history = _layer_execution_history(run_dir)
    layer_run_statuses: dict[str, dict[str, Any]] = {}
    layer_validations: dict[str, dict[str, Any]] = {}
    for layer_name in _LAYER_NAMES:
        item = history.get(layer_name)
        if item is None:
            continue
        layer_run_statuses[layer_name] = _layer_run_status(item)
        if item["validation"]:
            layer_validations[layer_name] = item["validation"]

    raw_output_state = (
        _raw_output_state(raw_dir, primary_output_path, primary_output_file)
        if raw_applicable
        else "none"
    )
    clean_output_state = (
        ("full" if _exists(clean_paths.get("output")) else "none") if clean_applicable else "none"
    )
    if not mart_applicable:
        mart_output_state = "none"
    elif not mart_outputs:
        mart_output_state = "none"
    elif not missing_mart_outputs:
        mart_output_state = "full"
    elif len(missing_mart_outputs) == len(mart_outputs):
        mart_output_state = "none"
    else:
        mart_output_state = "partial"

    raw_freshness = {
        "config": _config_freshness(raw_metadata, raw_operational_hash, applicable=raw_applicable),
        "upstream": {"status": "not_applicable", "reason": None, "checked": 0, "unchecked": 0},
        "publication": raw_publication,
    }
    raw_state, raw_state_reason = _effective_layer_state(
        applicable=raw_applicable,
        output_state=raw_output_state,
        execution=layer_run_statuses.get("raw"),
        metadata=raw_metadata,
        current_operational_hash=raw_operational_hash,
        publication=raw_publication,
    )

    clean_upstream_problem: str | None = None
    if not clean_applicable:
        clean_upstream_check = {
            "status": "not_applicable",
            "reason": None,
            "checked": 0,
            "unchecked": 0,
        }
    elif raw_applicable and raw_state != "present":
        clean_upstream_problem = f"upstream raw non aggiornato: {raw_state}"
        clean_upstream_check = {
            "status": "not_verified",
            "reason": clean_upstream_problem,
            "checked": 0,
            "unchecked": 0,
        }
    else:
        clean_upstream_check = _input_hash_check(
            clean_metadata, _files_by_name(raw_dir) if raw_applicable else {}
        )
        if clean_upstream_check.get("status") == "mismatch":
            reason = clean_upstream_check.get("reason")
            if isinstance(reason, str):
                clean_upstream_problem = reason
    clean_freshness = {
        "config": _config_freshness(
            clean_metadata, clean_operational_hash, applicable=clean_applicable
        ),
        "upstream": clean_upstream_check,
        "publication": clean_publication,
    }
    clean_state, clean_state_reason = _effective_layer_state(
        applicable=clean_applicable,
        output_state=clean_output_state,
        execution=layer_run_statuses.get("clean"),
        metadata=clean_metadata,
        current_operational_hash=clean_operational_hash,
        upstream_problem=clean_upstream_problem,
        publication=clean_publication,
    )

    mart_upstream_problem: str | None = None
    if not mart_applicable:
        mart_upstream_check = {
            "status": "not_applicable",
            "reason": None,
            "checked": 0,
            "unchecked": 0,
        }
    elif clean_applicable and clean_state != "present":
        mart_upstream_problem = f"upstream clean non aggiornato: {clean_state}"
        mart_upstream_check = {
            "status": "not_verified",
            "reason": mart_upstream_problem,
            "checked": 0,
            "unchecked": 0,
        }
    else:
        clean_files = _clean_files_by_name(Path(cfg.root), cfg.dataset) if clean_applicable else {}
        mart_upstream_check, mart_upstream_problem = _combine_mart_upstream_checks(
            [(label, metadata, clean_files) for label, metadata, _hash in mart_families]
        )
    mart_config_freshness, mart_config_problem = _combine_config_freshness(mart_families)
    mart_freshness = {
        "config": mart_config_freshness,
        "upstream": mart_upstream_check,
        "publication": mart_publication,
    }
    mart_state, mart_state_reason = _effective_layer_state(
        applicable=mart_applicable,
        output_state=mart_output_state,
        execution=layer_run_statuses.get("mart"),
        metadata=mart_metadata,
        current_operational_hash=None,
        upstream_problem=mart_upstream_problem,
        config_problem=mart_config_problem,
        publication=mart_publication,
    )

    return {
        "dataset": paths.get("dataset"),
        "config_path": str(config_path),
        "year": paths.get("year"),
        "layers": {
            "raw": {
                "state": raw_state,
                "state_reason": raw_state_reason,
                "freshness": raw_freshness,
                "applicable": raw_applicable,
                "dir": str(raw_dir),
                "dir_exists": raw_dir.exists(),
                "metadata_exists": _exists(raw_paths.get("metadata")),
                "publication": raw_publication,
                "primary_output_file": primary_output_file,
                "primary_output_exists": _exists(primary_output_path),
                "suggested_read_exists": raw_hints.get("suggested_read_exists"),
                "encoding_suggested": raw_hints.get("encoding"),
                "delim_suggested": raw_hints.get("delim"),
                "decimal_suggested": raw_hints.get("decimal"),
                "skip_suggested": raw_hints.get("skip"),
                "raw_warnings": raw_hints.get("warnings", []),
                "profile_status": raw_hints.get("profile_status"),
                "profile_columns": raw_hints.get("profile_columns"),
                "profile_warnings": raw_hints.get("profile_warnings", []),
                "run_status": layer_run_statuses.get("raw"),
                "validation": layer_validations.get("raw"),
            },
            "clean": {
                "state": clean_state,
                "state_reason": clean_state_reason,
                "freshness": clean_freshness,
                "applicable": clean_applicable,
                "dir": str(clean_dir),
                "dir_exists": clean_dir.exists(),
                "output": clean_paths.get("output"),
                "output_exists": _exists(clean_paths.get("output")),
                "metadata_exists": _exists(clean_paths.get("metadata")),
                "publication": clean_publication,
                "run_status": layer_run_statuses.get("clean"),
                "validation": layer_validations.get("clean"),
            },
            "mart": {
                "state": mart_state,
                "state_reason": mart_state_reason,
                "freshness": mart_freshness,
                "applicable": mart_applicable,
                "dir": str(mart_dir),
                "dir_exists": mart_dir.exists(),
                "outputs": mart_outputs,
                "output_count": len(mart_outputs),
                "output_exists_count": len(mart_outputs) - len(missing_mart_outputs),
                "missing_outputs": missing_mart_outputs,
                "metadata_exists": _exists(mart_paths.get("metadata"))
                or _exists(str(layer_dataset_dir(cfg.root, "mart", cfg.dataset) / METADATA)),
                "publication": mart_publication,
                "run_status": layer_run_statuses.get("mart"),
                "validation": layer_validations.get("mart"),
            },
        },
        "run": {
            "run_dir": str(run_dir),
            "run_dir_exists": run_dir.exists(),
            "run_file_count": run_file_count,
            "years_seen": years_seen,
            "latest_run": latest_run or None,
            "latest_run_record": latest_run_record,
        },
        "warnings": warnings,
        "multi_year_hint": paths.get("_year_resolution"),
    }


# ---------------------------------------------------------------------------
# review_readiness
# ---------------------------------------------------------------------------


def review_readiness(
    config_path: str | None = None, year: int | None = None, *, _cfg: Any | None = None
) -> dict[str, Any]:
    """Check minimale di readiness per review di intake/run candidate.

    Verifica:
    - il candidate e' runnabile almeno al minimo?
    - i layer attesi esistono davvero?
    - c'e' almeno un output leggibile?
    - il run record e' coerente con gli output presenti?

    Returns:
        Dict con readiness, checks, ok/fail count.

    Raises:
        FileNotFoundError: config non trovata.
    """
    cfg = _cfg if _cfg is not None else load_config(config_path)

    years = list(cfg.years or [])
    target_year = year if year is not None else (max(years) if years else None)

    checks: list[dict[str, Any]] = []

    # Un compose mart-only non ha RAW/CLEAN: quei check non sono fallimenti,
    # semplicemente non si applicano. Lo stesso vale per il RAW di un compose
    # con `raw.enabled: false`.
    mart_only = cfg.is_mart_only
    raw_disabled = bool(cfg.raw_disabled)

    # ── Helper: legge campi dal blocco summary con fallback su top-level ──
    def _val_field(validation: dict[str, Any], name: str) -> Any:
        """Campo da validation.summary (nuovo) o validation top-level (legacy)."""
        summary_block = validation.get("summary") or {}
        if isinstance(summary_block, dict) and name in summary_block:
            return summary_block.get(name)
        return validation.get(name)

    # --- Config check ---
    checks.append(
        {
            "check": "config_valid",
            "ok": True,
            "detail": "config parse ok",
        }
    )

    # --- Raw layer ---
    s = summary(str(config_path), target_year, _cfg=cfg)
    raw = s.get("layers", {}).get("raw", {})
    if not mart_only and not raw_disabled:
        raw_state = raw.get("state")
        raw_ok = raw_state == "present"
        if raw_ok:
            raw_detail = f"primary_output={raw.get('primary_output_file', 'unknown')}"
        elif raw_state in {"failed", "missing", "partial", "stale", "incoherent"}:
            raw_detail = f"{raw_state}: {raw.get('state_reason') or 'raw output non valido'}"
        else:
            raw_detail = "raw output mancante"
        checks.append(
            {
                "check": "raw_output_present",
                "ok": raw_ok,
                "detail": raw_detail,
            }
        )

    # --- Clean layer ---
    clean = s.get("layers", {}).get("clean", {})
    clean_val = clean.get("validation") or {}
    clean_rows = _val_field(clean_val, "row_count")
    # Fallback: se validation non disponibile, leggi dal parquet diretto
    if clean_rows is None:
        clean_path_str = clean.get("output")
        clean_path = Path(clean_path_str) if clean_path_str else None
        if (
            clean_path
            and clean_path.exists()
            and (clean.get("publication") or {}).get("status") != "incoherent"
        ):
            try:
                clean_rows = parquet_row_count(clean_path, memory_limit=memory_limit_for(cfg))
            except PublicationIntegrityError:
                clean_rows = None
    if not mart_only:
        clean_state = clean.get("state")
        clean_ok = (
            clean_state == "present" and clean.get("output_exists") and (clean_rows is not None)
        )
        if clean_ok:
            clean_detail = f"{clean_rows} rows"
        elif clean_state in {"failed", "missing", "partial", "stale", "incoherent"}:
            clean_detail = (
                f"{clean_state}: {clean.get('state_reason') or 'clean output non valido'}"
            )
        else:
            clean_detail = "clean output mancante o illeggibile"
        checks.append(
            {
                "check": "clean_output_readable",
                "ok": clean_ok,
                "detail": clean_detail,
            }
        )

    # --- Mart layer ---
    mart = s.get("layers", {}).get("mart", {})
    mart_val = mart.get("validation") or {}
    mart_outputs = mart.get("outputs", [])
    mart_checks: list[dict[str, Any]] = []
    for output_name in mart_outputs:
        o_path = Path(output_name)
        rows = _val_field(mart_val, "row_count") if o_path.exists() else None
        # Fallback: leggi dal parquet se validation non disponibile
        if rows is None and o_path.exists():
            try:
                rows = parquet_row_count(o_path, memory_limit=memory_limit_for(cfg))
            except PublicationIntegrityError:
                rows = None
        mart_checks.append(
            {
                "name": o_path.name,
                "exists": o_path.exists(),
                "readable": rows is not None,
                "rows": rows,
            }
        )
    mart_state = mart.get("state")
    mart_ok = (
        mart_state == "present"
        and len(mart_outputs) > 0
        and all(m.get("exists") and m.get("readable") for m in mart_checks)
    )
    if mart_ok:
        mart_detail: Any = mart_checks
    elif mart_state in {"failed", "missing", "partial", "stale", "incoherent", "not_applicable"}:
        mart_detail = f"{mart_state}: {mart.get('state_reason') or 'mart output non valido'}"
    else:
        mart_detail = mart_checks
    checks.append(
        {
            "check": "mart_outputs_readable",
            "ok": mart_ok,
            "detail": mart_detail,
        }
    )

    # --- Run record coherence ---
    rs = run_state(str(config_path), target_year, _cfg=cfg)
    run_record = rs.get("latest_run_record")
    coherence_hints = _check_run_record_coherence(run_record, s.get("layers", {}))
    run_coherent = len(coherence_hints) == 0
    if run_coherent:
        run_detail = (
            f"run record coerente ({run_record.get('status', 'unknown')})"
            if run_record
            else "nessun run record (ok se output presenti)"
        )
    else:
        run_detail = coherence_hints[0].get("message", "incoerenza run record")

    checks.append(
        {
            "check": "run_record_coherent",
            "ok": run_coherent,
            "detail": run_detail,
        }
    )

    # --- A. Clean column naming (snake_case check) ---
    clean_cols = _val_field(clean_val, "columns") or clean.get("columns")
    if clean_cols:
        _bad_naming: list[str] = []
        for col in clean_cols:
            norm = col.strip().replace(" ", "_").replace("-", "_").lower()
            if col != norm:
                _bad_naming.append(col)
        naming_ok = len(_bad_naming) == 0
        checks.append(
            {
                "check": "clean_columns_naming",
                "ok": naming_ok,
                "detail": "tutte snake_case"
                if naming_ok
                else f"{len(_bad_naming)} colonne non snake_case: {_bad_naming[:5]}",
            }
        )
    elif not mart_only:
        checks.append(
            {"check": "clean_columns_naming", "ok": None, "detail": "colonne clean non disponibili"}
        )

    # --- B. Validation rules coverage ---
    rules_obj = _val_field(clean_val, "rules") or clean.get("rules") or {}
    if clean_cols:
        covered_cols: set[str] = set()
        for rule_name, rule_vals in rules_obj.items():
            if isinstance(rule_vals, list):
                covered_cols.update(rule_vals)
            elif isinstance(rule_vals, dict):
                covered_cols.update(rule_vals.keys())
        coverage_pct = round(len(covered_cols) / len(clean_cols) * 100) if clean_cols else 0
        if coverage_pct >= 80:
            coverage_ok = True
            coverage_detail = f"{coverage_pct}% colonne coperte da regole"
        elif coverage_pct > 0:
            coverage_ok = False
            coverage_detail = (
                f"solo {coverage_pct}% colonne coperte da regole "
                f"({len(covered_cols)}/{len(clean_cols)})"
            )
        else:
            coverage_ok = False
            coverage_detail = "nessuna regola di validazione configurata"
        checks.append(
            {
                "check": "validation_rules_coverage",
                "ok": coverage_ok,
                "detail": coverage_detail,
            }
        )
    elif not mart_only:
        checks.append(
            {
                "check": "validation_rules_coverage",
                "ok": None,
                "detail": "colonne clean non disponibili",
            }
        )

    # --- C. Metadata completeness ---
    has_source_id = bool(cfg.source_id)
    checks.append(
        {
            "check": "metadata_complete",
            "ok": has_source_id,
            "detail": "source_id ✅"
            if has_source_id
            else "source_id ❌ (manca dataset.source_id in dataset.yml)",
        }
    )

    ok_count = sum(1 for c in checks if c["ok"] is True)
    fail_count = sum(1 for c in checks if c["ok"] is False)

    # --- Validation messages from run record ---
    raw_msgs: dict[str, list[str]] = {"errors": [], "warnings": []}
    clean_msgs: dict[str, list[str]] = {"errors": [], "warnings": []}
    mart_msgs: dict[str, list[str]] = {"errors": [], "warnings": []}
    if target_year is not None:
        run_dir = get_run_dir(cfg.root, cfg.dataset, target_year)
        if run_dir.exists():
            try:
                from toolkit.core.run_records import latest_run as _latest_run

                run_record = _latest_run(run_dir)
                for layer_name, msgs in [
                    ("raw", raw_msgs),
                    ("clean", clean_msgs),
                    ("mart", mart_msgs),
                ]:
                    val = (run_record.get("validations") or {}).get(layer_name, {})
                    msgs["errors"] = (val.get("errors") or [])[:3]
                    msgs["warnings"] = (val.get("warnings") or [])[:3]
            except (FileNotFoundError, OSError):
                pass

    # --- Extract rich layer info from summary (already computed) ---
    raw_val = raw.get("validation") or {}
    clean_val = clean.get("validation") or {}
    mart_val = mart.get("validation") or {}
    raw_profile_warnings = profile_warning_messages(
        list(raw.get("raw_warnings") or []) + list(raw.get("profile_warnings") or [])
    )
    if raw.get("profile_status") == "failed":
        raw_profile_empty = (
            "raw_profile_empty: il profilo RAW non ha prodotto colonne "
            f"({raw.get('profile_columns') or 0} colonne) — hint CLEAN ridotti allo sniff leggero"
        )
        if raw_profile_empty not in raw_profile_warnings:
            raw_profile_warnings.append(raw_profile_empty)
    raw_profile_hints = {
        "encoding": raw.get("encoding_suggested"),
        "delim": raw.get("delim_suggested"),
        "decimal": raw.get("decimal_suggested"),
        "skip": raw.get("skip_suggested"),
    }

    # Transition stats from clean validation
    # (nuovo: summary.stats.* — legacy: campi top-level della validation)
    raw_row_count = _val_field(clean_val, "raw_row_count") or (
        (clean_val.get("summary") or {}).get("stats") or {}
    ).get("raw_rows")
    clean_row_count = _val_field(clean_val, "clean_row_count") or (
        (clean_val.get("summary") or {}).get("stats") or {}
    ).get("clean_rows")
    col_drop = None
    row_drop_pct = None
    row_growth_pct = None
    row_ratio = None
    if raw_row_count is not None and clean_row_count is not None and raw_row_count > 0:
        row_drop_pct = round((raw_row_count - clean_row_count) / raw_row_count * 100, 1)
        row_ratio = round(clean_row_count / raw_row_count, 2)
        if clean_row_count > raw_row_count:
            row_growth_pct = round((clean_row_count - raw_row_count) / raw_row_count * 100, 1)
    raw_col_count = _val_field(raw_val, "col_count") or (
        (raw_val.get("summary") or {}).get("stats") or {}
    ).get("raw_cols")
    clean_col_count = _val_field(clean_val, "col_count") or (
        (clean_val.get("summary") or {}).get("stats") or {}
    ).get("clean_cols")
    if raw_col_count is not None and clean_col_count is not None:
        col_drop = raw_col_count - clean_col_count

    total_active = ok_count + fail_count
    if fail_count == 0:
        readiness = "ready"
    elif ok_count >= total_active - 1:
        readiness = "needs-review"
    else:
        readiness = "incomplete"

    return {
        "dataset": s.get("dataset"),
        "config_path": str(config_path),
        "year": s.get("year"),
        "readiness": readiness,
        "check_count": len(checks),
        "ok_count": ok_count,
        "fail_count": fail_count,
        "checks": checks,
        "layers": {
            "raw": {
                "validation": raw_val,
                "validation_msgs": raw_msgs,
                "profile": raw_profile_hints,
                "profile_warnings": raw_profile_warnings,
                "primary_output": raw.get("primary_output_file"),
                "publication": raw.get("publication"),
            },
            "clean": {
                "validation": clean_val,
                "validation_msgs": clean_msgs,
                "output": clean.get("output"),
                "publication": clean.get("publication"),
                "row_count": clean_rows,
                "columns": _val_field(clean_val, "columns") or clean.get("columns"),
                "rules": _val_field(clean_val, "rules") or clean.get("rules"),
                "transition": {
                    "raw_row_count": raw_row_count,
                    "clean_row_count": clean_row_count,
                    "row_drop_pct": row_drop_pct,
                    "row_growth_pct": row_growth_pct,
                    "row_ratio": row_ratio,
                    "col_drop": col_drop,
                },
            },
            "mart": {
                "validation": mart_val,
                "validation_msgs": mart_msgs,
                "tables": mart_checks,
                "publication": mart.get("publication"),
            },
        },
    }
