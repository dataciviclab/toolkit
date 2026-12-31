"""Diagnostica: summary layer, run_state, review_readiness.

Implementazione condivisa per la CLI.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none
from toolkit.core.metadata import read_layer_metadata
from toolkit.core.paths import METADATA, layer_dataset_dir
from toolkit.core.pipeline_run import latest_pipeline_run
from toolkit.core.publication import PublicationIntegrityError, verify_publication
from toolkit.core.run_records import get_run_dir

from toolkit.domain.inspect_utils import (
    _check_run_record_coherence,
    _exists,
)
from toolkit.domain.path_resolver import payload_for_year as _payload_for_year
from toolkit.core.config import load_config
from toolkit.core.duckdb_shape import parquet_row_count
from toolkit.profile.raw import profile_warning_messages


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


def _not_applicable_publication() -> dict[str, Any]:
    return {
        "status": "not_applicable",
        "errors": [],
        "warnings": [],
        "checked": 0,
        "outputs": [],
    }


def _publication_from_paths(
    layer_paths: dict[str, Any],
    *,
    applicable: bool,
    layer_dir: Path,
) -> dict[str, Any]:
    if not applicable:
        return _not_applicable_publication()
    publication = layer_paths.get("publication")
    if isinstance(publication, dict):
        return publication
    return verify_publication(layer_dir).to_dict()


def _derive_attempt_artifact(
    layer_name: str,
    latest_run_record: dict[str, Any] | None,
    metadata: dict[str, Any],
    publication: dict[str, Any],
) -> tuple[dict[str, Any] | None, dict[str, Any]]:
    """Vista derivata: ultimo tentativo YearRun vs artefatto corrente.

    Nessun nuovo dato persistito: il tentativo viene dal run record, il
    produttore dell'artefatto da ``metadata.run_id``.
    """
    attempt: dict[str, Any] | None = None
    if latest_run_record:
        layer_info = (latest_run_record.get("layers") or {}).get(layer_name) or {}
        layer_val = (latest_run_record.get("validations") or {}).get(layer_name) or {}
        attempt = {
            "run_id": latest_run_record.get("run_id"),
            "started_at": latest_run_record.get("started_at"),
            "status": latest_run_record.get("status"),
            "layer_status": layer_info.get("status"),
            "validation_passed": layer_val.get("passed"),
        }
    artifact = {
        "run_id": metadata.get("run_id") if isinstance(metadata, dict) else None,
        "pipeline_run_id": (
            metadata.get("pipeline_run_id") if isinstance(metadata, dict) else None
        ),
        "publication": publication,
    }
    return attempt, artifact


def _layer_state(
    *,
    applicable: bool,
    exists: bool,
    publication: dict[str, Any],
) -> str:
    if not applicable:
        return "not_applicable"
    status = publication.get("status")
    if status == "incoherent":
        return "incoherent"
    if not exists:
        return "missing"
    if status == "missing_metadata":
        return "missing_metadata"
    return "present"


# ---------------------------------------------------------------------------
# run_state
# ---------------------------------------------------------------------------


def run_state(config_path: str, year: int | None = None) -> dict[str, Any]:
    """Stato della run directory: file presenti, latest run, anni visti.

    Returns:
        Dict con stato della run directory.

    Raises:
        FileNotFoundError: config o directory non trovata.
    """
    cfg = load_config(config_path)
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


def summary(config_path: str | None = None, year: int | None = None) -> dict[str, Any]:
    """Layer-level overview with existence checks.

    Restituisce una panoramica dei layer raw/clean/mart: path, esistenza,
    validation, run status. Legge i dati dal disco, non esegue la pipeline.

    Returns:
        Dict con stato dei layer.

    Raises:
        FileNotFoundError: config non trovata.
    """
    cfg = load_config(config_path)
    _target_year: int = year if year is not None else (max(cfg.years) if cfg.years else 0)
    paths = _payload_for_year(cfg, _target_year)

    raw_paths = paths["paths"]["raw"]
    clean_paths = paths["paths"]["clean"]
    mart_paths = paths["paths"]["mart"]
    mart_tables = cfg.mart.tables
    run_dir = Path(paths["paths"]["run_dir"])

    raw_dir = Path(raw_paths["dir"])
    clean_dir = Path(clean_paths["dir"])
    mart_dir = Path(mart_paths["dir"])
    mart_outputs = list(mart_paths.get("outputs") or [])
    missing_mart_outputs = [output for output in mart_outputs if not _exists(output)]

    primary_output_file = (paths.get("raw_hints") or {}).get("primary_output_file")
    primary_output_path = str(raw_dir / primary_output_file) if primary_output_file else None

    latest_run = paths.get("latest_run") or {}
    latest_run_path = latest_run.get("path")

    run_files = sorted(run_dir.glob("*.json")) if run_dir.exists() else []
    run_file_count = paths.get("run_file_count", len(run_files))
    years_seen = paths.get("years_seen", [])

    latest_run_record: dict[str, Any] | None = None
    if latest_run_path and Path(latest_run_path).exists():
        latest_run_record = read_json_or_none(Path(latest_run_path))

    raw_applicable = not (cfg.is_mart_only or cfg.raw_disabled)
    clean_applicable = not cfg.is_mart_only
    mart_applicable = bool(mart_tables)
    raw_publication = _publication_from_paths(
        raw_paths, applicable=raw_applicable, layer_dir=raw_dir
    )
    clean_publication = _publication_from_paths(
        clean_paths, applicable=clean_applicable, layer_dir=clean_dir
    )
    mart_publication = _publication_from_paths(
        mart_paths, applicable=mart_applicable, layer_dir=mart_dir
    )
    raw_metadata = read_layer_metadata(raw_dir)
    clean_metadata = read_json_or_none(clean_dir / METADATA) or {}
    mart_metadata = read_json_or_none(mart_dir / METADATA) or {}
    if not mart_metadata and cfg.has_multi_year_mart:
        mart_metadata = (
            read_json_or_none(layer_dataset_dir(cfg.root, "mart", cfg.dataset) / METADATA) or {}
        )
    if not isinstance(clean_metadata, dict):
        clean_metadata = {}
    if not isinstance(mart_metadata, dict):
        mart_metadata = {}
    raw_attempt, raw_artifact = _derive_attempt_artifact(
        "raw", latest_run_record, raw_metadata, raw_publication
    )
    clean_attempt, clean_artifact = _derive_attempt_artifact(
        "clean", latest_run_record, clean_metadata, clean_publication
    )
    mart_attempt, mart_artifact = _derive_attempt_artifact(
        "mart", latest_run_record, mart_metadata, mart_publication
    )

    warnings: list[str] = []
    if raw_applicable and primary_output_file and not _exists(primary_output_path):
        warnings.append("raw_output_missing")
    if clean_applicable and not _exists(clean_paths.get("output")):
        warnings.append("clean_output_missing")
    if mart_applicable and mart_outputs and missing_mart_outputs:
        warnings.append("mart_outputs_missing")
    if latest_run_path and not _exists(latest_run_path):
        warnings.append("latest_run_record_missing")
    if raw_publication.get("status") == "incoherent":
        warnings.append("raw_publication_incoherent")
    if clean_publication.get("status") == "incoherent":
        warnings.append("clean_publication_incoherent")
    if mart_publication.get("status") == "incoherent":
        warnings.append("mart_publication_incoherent")

    # Estrai layer run status + validation completa dal run record (se presente)
    layer_run_statuses: dict[str, dict[str, Any]] = {}
    layer_validations: dict[str, dict[str, Any]] = {}
    if latest_run_record:
        for layer_name in ("raw", "clean", "mart"):
            layer_info = (latest_run_record.get("layers") or {}).get(layer_name, {})
            layer_val = (latest_run_record.get("validations") or {}).get(layer_name, {})
            metrics = layer_info.get("metrics") or {}
            # Summary completo (stats+columns+rules) con fallback su stats
            # appiattito per run record scritti prima della migrazione.
            layer_summary = (
                (layer_val.get("summary") or {})
                if isinstance(layer_val.get("summary"), dict)
                else {}
            )
            stats = (
                (layer_summary.get("stats") or layer_val.get("stats") or {})
                if isinstance(layer_summary.get("stats"), dict)
                or isinstance(layer_val.get("stats"), dict)
                else {}
            )
            layer_run_statuses[layer_name] = {
                "status": layer_info.get("status", "PENDING"),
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
            # Espone la validation completa del run record per i consumer
            # (review_readiness legge columns/rules/row_count da qui).
            if layer_val:
                layer_validations[layer_name] = layer_val

    latest_pipeline: dict[str, Any] | None = None
    try:
        latest_pipeline = latest_pipeline_run(cfg.root, cfg.dataset)
    except FileNotFoundError:
        latest_pipeline = None

    return {
        "dataset": paths.get("dataset"),
        "config_path": str(config_path),
        "year": paths.get("year"),
        "layers": {
            "raw": {
                "dir": str(raw_dir),
                "dir_exists": raw_dir.exists(),
                "metadata_exists": _exists(raw_paths.get("metadata")),
                "state": _layer_state(
                    applicable=raw_applicable,
                    exists=_exists(primary_output_path)
                    if primary_output_file
                    else raw_dir.exists(),
                    publication=raw_publication,
                ),
                "publication": raw_publication,
                "attempt": raw_attempt,
                "artifact": raw_artifact,
                "primary_output_file": primary_output_file,
                "primary_output_exists": _exists(primary_output_path),
                "suggested_read_exists": (paths.get("raw_hints") or {}).get(
                    "suggested_read_exists"
                ),
                "encoding_suggested": (paths.get("raw_hints") or {}).get("encoding"),
                "delim_suggested": (paths.get("raw_hints") or {}).get("delim"),
                "decimal_suggested": (paths.get("raw_hints") or {}).get("decimal"),
                "skip_suggested": (paths.get("raw_hints") or {}).get("skip"),
                "raw_warnings": (paths.get("raw_hints") or {}).get("warnings", []),
                "profile_status": (paths.get("raw_hints") or {}).get("profile_status"),
                "profile_columns": (paths.get("raw_hints") or {}).get("profile_columns"),
                "profile_warnings": (paths.get("raw_hints") or {}).get("profile_warnings", []),
                "run_status": layer_run_statuses.get("raw"),
                "validation": layer_validations.get("raw"),
            },
            "clean": {
                "dir": str(clean_dir),
                "dir_exists": clean_dir.exists(),
                "state": _layer_state(
                    applicable=clean_applicable,
                    exists=_exists(clean_paths.get("output")),
                    publication=clean_publication,
                ),
                "publication": clean_publication,
                "attempt": clean_attempt,
                "artifact": clean_artifact,
                "output": clean_paths.get("output"),
                "output_exists": _exists(clean_paths.get("output")),
                "metadata_exists": _exists(clean_paths.get("metadata")),
                "run_status": layer_run_statuses.get("clean"),
                "validation": layer_validations.get("clean"),
            },
            "mart": {
                "dir": str(mart_dir),
                "dir_exists": mart_dir.exists(),
                "state": _layer_state(
                    applicable=mart_applicable,
                    exists=any(_exists(o) for o in mart_outputs),
                    publication=mart_publication,
                ),
                "publication": mart_publication,
                "attempt": mart_attempt,
                "artifact": mart_artifact,
                "outputs": mart_outputs,
                "output_count": len(mart_outputs),
                "output_exists_count": len(mart_outputs) - len(missing_mart_outputs),
                "missing_outputs": missing_mart_outputs,
                "metadata_exists": _exists(mart_paths.get("metadata")),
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
            "latest_pipeline_run": latest_pipeline,
        },
        "warnings": warnings,
        "multi_year_hint": paths.get("_year_resolution"),
    }


# ---------------------------------------------------------------------------
# review_readiness
# ---------------------------------------------------------------------------


def review_readiness(config_path: str | None = None, year: int | None = None) -> dict[str, Any]:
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
    cfg = load_config(config_path)

    years = list(cfg.years or [])
    target_year = year or (years[0] if years else None)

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
    config_ok = True
    config_detail = "config parse ok"
    try:
        from toolkit.domain.preflight import run_config_check

        config_file = str(config_path) if config_path else str(cfg.base_dir / "dataset.yml")
        config_check = run_config_check(cfg, config_file)
        config_ok = bool(config_check.get("ok", False))
        if not config_ok:
            from toolkit.core.dataset_loader import issue_message

            errors = config_check.get("errors") or ["config non valido"]
            config_detail = "; ".join(issue_message(err) for err in errors[:3])
    except Exception as exc:
        config_ok = False
        config_detail = f"config check fallito: {exc}"
    checks.append(
        {
            "check": "config_valid",
            "ok": config_ok,
            "detail": config_detail,
        }
    )

    # --- Raw layer ---
    s = summary(str(config_path), target_year)
    raw = s.get("layers", {}).get("raw", {})
    if not mart_only and not raw_disabled:
        raw_primary = raw.get("primary_output_file")
        if raw_primary:
            raw_ok = raw.get("primary_output_exists")
        else:
            raw_dir_path = Path(raw.get("dir", ""))
            raw_ok = raw_dir_path.exists() and any(raw_dir_path.iterdir())
        checks.append(
            {
                "check": "raw_output_present",
                "ok": raw_ok,
                "detail": f"primary_output={raw.get('primary_output_file', 'unknown')}"
                if raw_ok
                else "raw output mancante",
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
                clean_rows = parquet_row_count(clean_path)
            except PublicationIntegrityError:
                clean_rows = None
    if not mart_only:
        clean_ok = clean.get("output_exists") and (clean_rows is not None)
        checks.append(
            {
                "check": "clean_output_readable",
                "ok": clean_ok,
                "detail": f"{clean_rows} rows"
                if clean_rows is not None
                else "clean output mancante o illeggibile",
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
                rows = parquet_row_count(o_path)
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
    mart_ok = len(mart_outputs) > 0 and all(
        m.get("exists") and m.get("readable") for m in mart_checks
    )
    checks.append(
        {
            "check": "mart_outputs_readable",
            "ok": mart_ok,
            "detail": mart_checks,
        }
    )

    # --- Run record coherence ---
    rs = run_state(str(config_path), target_year)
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

    # --- Publication integrity (separata da esecuzione/validazione) ---
    for layer_name, layer_data, applicable in (
        ("raw", raw, not mart_only and not raw_disabled),
        ("clean", clean, not mart_only),
        ("mart", mart, True),
    ):
        if not applicable:
            continue
        publication = layer_data.get("publication") or {}
        status = publication.get("status")
        if status in (None, "not_applicable"):
            continue
        if status == "valid":
            pub_ok: bool | None = True
        elif status == "legacy_unverified":
            pub_ok = None
        else:
            pub_ok = False
        detail = status
        errors = publication.get("errors") or []
        if errors:
            detail = f"{status}: {errors[0]}"
        checks.append(
            {
                "check": f"{layer_name}_publication_integrity",
                "ok": pub_ok,
                "detail": detail,
            }
        )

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
        "pipeline_run": s.get("run", {}).get("latest_pipeline_run"),
        "layers": {
            "raw": {
                "validation": raw_val,
                "validation_msgs": raw_msgs,
                "profile": raw_profile_hints,
                "profile_warnings": raw_profile_warnings,
                "primary_output": raw.get("primary_output_file"),
                "publication": raw.get("publication"),
                "attempt": raw.get("attempt"),
                "artifact": raw.get("artifact"),
            },
            "clean": {
                "validation": clean_val,
                "validation_msgs": clean_msgs,
                "output": clean.get("output"),
                "publication": clean.get("publication"),
                "attempt": clean.get("attempt"),
                "artifact": clean.get("artifact"),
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
                "attempt": mart.get("attempt"),
                "artifact": mart.get("artifact"),
            },
        },
    }
