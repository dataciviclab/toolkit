"""Clean layer validation — validate_clean, validate_promotion, run_clean_validation."""

from __future__ import annotations

import re as _re
from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect
from toolkit.core.io import read_json_or_none
from toolkit.core.sql_utils import sql_path
from toolkit.core.csv_read import ALLOWED_READ_CSV_KEYS

from toolkit.core.column_rules import (
    check_column_types,
    check_max_null_pct,
    check_not_null,
    check_primary_key,
    check_ranges,
)
from toolkit.clean._helpers import _input_files_from_clean_metadata, _profile_raw_input
from toolkit.core.config import CleanValidationSpec, RangeRuleConfig, TransitionConfig
from toolkit.core.layer_profile import compare_layer_profiles
from toolkit.core.paths import (
    METADATA,
    RAW_PROFILE,
    layer_year_dir,
    to_root_relative,
)
from toolkit.core.duckdb_config import duckdb_config_for_limit, memory_limit_for
from toolkit.core.publication import verify_publication
from toolkit.core.validation import (
    ValidationResult,
    build_validation_summary,
    check_transitions,
    required_columns_check,
)


def _clean_sql_text(cfg: Any) -> str:
    """Testo del clean.sql, o stringa vuota se non leggibile."""
    sql = getattr(getattr(cfg, "clean", None), "sql", None)
    if not sql:
        return ""
    try:
        return cfg.resolve(sql).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        return ""


def _sql_uses_dynamic_columns(cfg: Any) -> bool:
    """True se il clean usa ``UNPIVOT ... COLUMNS(...)`` (colonne per pattern).

    In quel caso il confronto raw→clean per nome colonna non è applicabile:
    le colonne mensili/di dimensione sono consumate dinamicamente.
    """
    upper = _clean_sql_text(cfg).upper()
    return "UNPIVOT" in upper and "COLUMNS(" in upper


def _read_cfg_from_clean_metadata(clean_metadata: dict[str, Any]) -> dict[str, Any]:
    """Opzioni di lettura registrate dal clean, filtrate alle sole chiavi ammesse.

    ``read_params_used`` contiene anche metadati di audit (es. ``inject_column``,
    usato per iniettare una colonna costante per sorgente): non sono opzioni del
    reader CSV e farebbero fallire ``normalize_read_cfg`` quando la validazione
    ri-profila il raw. Vanno quindi esclusi.
    """
    return {
        key: value
        for key, value in (clean_metadata.get("read_params_used") or {}).items()
        if key in ALLOWED_READ_CSV_KEYS
    }


def _clean_validation_spec(
    *,
    required: list[str] | None = None,
    primary_key: list[str] | None = None,
    not_null: list[str] | None = None,
    ranges: dict[str, RangeRuleConfig | dict[str, float]] | None = None,
    max_null_pct: dict[str, float] | None = None,
    min_rows: int | None = None,
) -> CleanValidationSpec:
    spec = CleanValidationSpec.from_dict(
        {
            "required_columns": required or [],
            "primary_key": primary_key or [],
            "not_null": not_null or [],
            "ranges": dict(ranges) if ranges else {},
            "max_null_pct": max_null_pct or {},
            "min_rows": min_rows,
        }
    )
    assert spec is not None
    return spec


def validate_clean(
    parquet_path: str | Path,
    required: list[str] | None = None,
    *,
    root: str | Path | None = None,
    primary_key: list[str] | None = None,
    not_null: list[str] | None = None,
    ranges: dict[str, RangeRuleConfig | dict[str, float]] | None = None,
    max_null_pct: dict[str, float] | None = None,
    min_rows: int | None = None,
    display_path: str | Path | None = None,
    memory_limit: str | None = None,
) -> ValidationResult:
    """
    Validate CLEAN parquet output with optional rule-based checks.

    Backward compatible:
    - If you only pass `required`, it behaves like the previous validator
      (exists + required columns + row_count > 0).

    Rule options:
    - primary_key: list of columns that must be unique as a group
    - not_null: list of columns that must have 0 NULLs
    - ranges: {"col": {"min": 0, "max": 100}} (min/max are optional)
    - max_null_pct: {"col": 0.05} (5% max NULLs)
    - min_rows: minimum row count allowed
    """
    spec = _clean_validation_spec(
        required=required,
        primary_key=primary_key,
        not_null=not_null,
        ranges=ranges,
        max_null_pct=max_null_pct,
        min_rows=min_rows,
    )
    required = spec.required_columns
    primary_key = spec.primary_key
    not_null = spec.not_null
    ranges = spec.ranges
    max_null_pct = spec.max_null_pct
    min_rows = spec.min_rows

    errors: list[str] = []
    warnings: list[str] = []

    p = Path(parquet_path)
    reported_p = Path(display_path) if display_path is not None else p
    path_value = to_root_relative(reported_p, Path(root)) if root is not None else str(reported_p)
    if not p.exists():
        return ValidationResult(
            ok=False,
            errors=[f"Missing CLEAN parquet: {p}"],
            warnings=[],
            summary={"path": path_value},
        )

    with safe_connect(config=duckdb_config_for_limit(memory_limit)) as con:
        con.execute(f"CREATE VIEW t AS SELECT * FROM read_parquet('{sql_path(p)}')")

        cols_raw = con.execute("DESCRIBE t").fetchall()
        cols = [str(r[0]) for r in cols_raw]
        cols_with_types = [(str(r[0]), str(r[1])) for r in cols_raw]

        required_result = required_columns_check(cols, required)
        errors.extend(required_result.errors)

        row_count = int(con.execute("SELECT COUNT(*) FROM t").fetchone()[0])
        if row_count == 0:
            errors.append("CLEAN parquet has 0 rows")
        if min_rows is not None and row_count < min_rows:
            errors.append(f"CLEAN row_count too small: {row_count} < {min_rows}")

        err_warn = check_not_null(con, "t", not_null, cols)
        errors.extend(err_warn[0])
        warnings.extend(err_warn[1])

        if row_count > 0:
            err_warn = check_max_null_pct(con, "t", max_null_pct, cols, row_count)
            errors.extend(err_warn[0])
            warnings.extend(err_warn[1])

        err_warn = check_primary_key(con, "t", primary_key, cols)
        errors.extend(err_warn[0])
        warnings.extend(err_warn[1])

        err_warn = check_ranges(con, "t", ranges, cols)
        errors.extend(err_warn[0])
        warnings.extend(err_warn[1])

    return ValidationResult(
        ok=len(errors) == 0,
        errors=errors,
        warnings=warnings,
        summary={
            "path": path_value,
            "row_count": row_count,
            "columns": cols,
            "columns_with_types": cols_with_types,
            "required": required,
            "primary_key": primary_key,
            "not_null": not_null,
            "ranges": {
                column: {"min": rule.min, "max": rule.max} for column, rule in ranges.items()
            },
            "max_null_pct": max_null_pct,
            "min_rows": min_rows,
        },
    )


def validate_promotion(
    raw_dir: str | Path,
    clean_dir: str | Path,
    *,
    root: str | Path | None = None,
    transition: TransitionConfig | None = None,
    logger=None,
    logical_clean_dir: str | Path | None = None,
    memory_limit: str | None = None,
    require_raw: bool = True,
) -> ValidationResult:
    raw_path = Path(raw_dir)
    clean_path = Path(clean_dir)
    reported_clean_path = Path(logical_clean_dir) if logical_clean_dir is not None else clean_path
    raw_value = to_root_relative(raw_path, Path(root)) if root is not None else str(raw_path)
    clean_value = (
        to_root_relative(reported_clean_path, Path(root))
        if root is not None
        else str(reported_clean_path)
    )

    errors: list[str] = []
    warnings: list[str] = []

    clean_metadata_path = clean_path / METADATA
    raw_missing = not raw_path.exists()
    if raw_missing:
        if require_raw:
            errors.append(f"Missing RAW dir: {raw_path}")
        else:
            warnings.append(f"Missing RAW dir: {raw_path} — controllo promozione RAW→CLEAN saltato")
    if not clean_metadata_path.exists():
        errors.append(f"Missing CLEAN metadata: {clean_metadata_path}")
    if errors:
        return ValidationResult(
            ok=False,
            errors=errors,
            warnings=warnings,
            summary={"raw_dir": raw_value, "clean_dir": clean_value},
        )

    clean_metadata = read_json_or_none(clean_metadata_path) or {}
    clean_profile = clean_metadata.get("output_profile")
    if not isinstance(clean_profile, dict):
        errors.append("CLEAN metadata missing output_profile")

    input_files = (
        _input_files_from_clean_metadata(raw_path, clean_metadata) if not raw_missing else []
    )
    missing_inputs = [path for path in input_files if not path.exists()]
    if missing_inputs:
        if require_raw:
            errors.append(
                f"Missing RAW input files used by CLEAN: {[p.name for p in missing_inputs]}"
            )
        else:
            warnings.append(
                "Missing RAW input files used by CLEAN: "
                f"{[p.name for p in missing_inputs]} — controllo promozione RAW→CLEAN saltato"
            )

    if errors:
        return ValidationResult(
            ok=False,
            errors=errors,
            warnings=warnings,
            summary={"raw_dir": raw_value, "clean_dir": clean_value},
        )

    if not require_raw and (raw_missing or missing_inputs):
        skipped_reason = "raw_missing" if raw_missing else "raw_inputs_missing"
        return ValidationResult(
            ok=True,
            errors=[],
            warnings=warnings,
            summary={
                "raw_dir": raw_value,
                "clean_dir": clean_value,
                "clean_row_count": clean_profile.get("row_count"),
                "skipped": skipped_reason,
            },
            sections={"transition": {"skipped": skipped_reason}},
        )

    read_cfg = _read_cfg_from_clean_metadata(clean_metadata)
    read_mode = str(clean_metadata.get("read_source_used") or "fallback")

    # B4: righe scartate dalla lettura (ignore_errors), persistite nei metadata clean.
    read_params_used = clean_metadata.get("read_params_used") or {}
    rejected_rows = read_params_used.get("rejected_rows")
    if isinstance(rejected_rows, int) and rejected_rows > 0:
        reasons = read_params_used.get("reject_reasons") or {}
        message = (
            f"CLEAN read ha scartato {rejected_rows} righe malformate (ignore_errors) — {reasons}"
        )
        if read_params_used.get("allow_rejected_rows"):
            warnings.append(message)
        else:
            errors.append(
                message + " — dichiara clean.read.allow_rejected_rows: true per accettarle"
            )
    if read_params_used.get("ignore_errors_strict_readable") is False:
        warnings.append(
            "CLEAN read: il RAW NON e' leggibile senza ignore_errors "
            "(errori mascherati: encoding/struttura) — dati potenzialmente alterati"
        )

    profile_dir = raw_path / "_profile"
    saved_profile_path = profile_dir / RAW_PROFILE

    saved = read_json_or_none(saved_profile_path) if saved_profile_path.exists() else None
    if saved is not None and saved.get("row_count") is not None:
        raw_profile = {
            "row_count": saved.get("row_count"),
            "columns": [{"name": c, "type": "VARCHAR"} for c in (saved.get("columns_raw") or [])],
        }
    else:
        if logger is None:
            import logging as _logging

            logger = _logging.getLogger(__name__)
        raw_profile = _profile_raw_input(
            input_files, read_cfg, read_mode, logger, memory_limit=memory_limit
        )
    transition_profile = compare_layer_profiles(
        raw_profile,
        clean_profile,
        source_layer="raw",
        target_layer="clean",
        target_name="clean",
    )
    transition_report = check_transitions(
        [transition_profile] if transition_profile is not None else [],
        transition or TransitionConfig(),
    )
    warnings.extend(transition_report["warning_messages"])
    errors.extend(transition_report["error_messages"])

    return ValidationResult(
        ok=len(errors) == 0,
        errors=errors,
        warnings=warnings,
        summary={
            "raw_dir": raw_value,
            "clean_dir": clean_value,
            "input_files": [path.name for path in input_files],
            "raw_row_count": raw_profile.get("row_count"),
            "clean_row_count": clean_profile.get("row_count"),
            "raw_col_count": len(raw_profile.get("columns") or []),
        },
        sections={"transition": transition_report},
    )


def run_clean_validation(
    cfg,
    year: int,
    logger,
    *,
    sample_mode: bool = False,
    layer_dir: Path | None = None,
    logical_dir: Path | None = None,
    require_raw: bool = True,
) -> dict[str, Any]:
    final_dir = layer_year_dir(cfg.root, "clean", cfg.dataset, year)
    out_dir = Path(layer_dir) if layer_dir is not None else final_dir
    reported_dir = Path(logical_dir) if logical_dir is not None else final_dir
    parquet = out_dir / f"{cfg.dataset}_{year}_clean.parquet"
    display_parquet = reported_dir / f"{cfg.dataset}_{year}_clean.parquet"
    memory_limit = memory_limit_for(cfg)

    validate_rules = cfg.clean.validate.to_dict() if cfg.clean.validate else {}
    spec = CleanValidationSpec.from_dict(
        {
            "required_columns": cfg.clean.required_columns,
            **validate_rules,
        }
    )

    # ── Sensible defaults (prima di validate_clean) ────────────────────────
    # min_rows: default 1 se non configurato (parquet vuoto = errore)
    if sample_mode:
        spec.min_rows = None
    elif spec.min_rows is None:
        spec.min_rows = 1

    # NOT NULL inference: opt-in esplicito (`clean.validate.infer_not_null: true`).
    # La completezza del RAW non garantisce la nullability del CLEAN: la SQL
    # può azzerare sentinelle, applicare TRY_CAST/safe_date/CASE o filtrare.
    # Default false = comportamento storico (nessuna inferenza implicita).
    raw_dir = layer_year_dir(cfg.root, "raw", cfg.dataset, year)
    _profile_path = raw_dir / "_profile" / RAW_PROFILE
    if spec.infer_not_null and _profile_path.exists():
        try:
            with safe_connect(config=duckdb_config_for_limit(memory_limit)) as _pre_con:
                if parquet.exists():
                    _pre_cols_raw = _pre_con.execute(
                        f"DESCRIBE SELECT * FROM read_parquet('{sql_path(parquet)}')"
                    ).fetchall()
                    _pre_clean_cols_list = [str(r[0]) for r in _pre_cols_raw]
                else:
                    _pre_clean_cols_list = []

            _raw_profile_data = read_json_or_none(_profile_path)
            if _raw_profile_data and _pre_clean_cols_list and _raw_profile_data.get("null_counts"):
                _trusted_raw = _raw_profile_data.get("columns_raw") or []
                # null_counts e' una mappa completa (fino a 200 colonne):
                #   {col_name_raw: missing_pct} per tutte le colonne profilate.
                # Inferiamo NOT NULL SOLO per colonne esplicitamente presenti
                # nella mappa con missing_pct == 0.0.
                # Colonne non nella mappa (es. oltre la 200ª) o profili senza
                # null_counts (legacy) non attivano l'inferenza.
                _raw_null_counts = _raw_profile_data["null_counts"]
                _clean_set = set(_pre_clean_cols_list)
                _excluded = set(spec.infer_not_null_exclude)
                _inferred: list[str] = []
                for _rc in _trusted_raw:
                    if _rc not in _raw_null_counts:
                        continue  # colonna non profilata — non inferire
                    if _raw_null_counts[_rc] > 0:
                        continue  # colonna con null noti — non inferire
                    _norm = _re.sub(r"([a-z])([A-Z])", r"\1_\2", _rc.strip())
                    _norm = _re.sub(r"[^a-zA-Z0-9]+", "_", _norm)
                    _norm = _re.sub(r"_+", "_", _norm).lower().strip("_") or "col"
                    if _norm in _clean_set and _norm not in _excluded and _rc not in _excluded:
                        _inferred.append(_norm)
                if _inferred:
                    _explicit = set(spec.not_null)
                    _new_inferred = [c for c in _inferred if c not in _explicit]
                    if _new_inferred:
                        spec.not_null = list(_explicit) + _new_inferred
                        _safe_debug = getattr(logger, "debug", lambda *a, **kw: None)
                        _safe_debug(
                            "[sensible] NOT NULL inferito per %d colonne "
                            "che erano complete nel raw: %s",
                            len(_new_inferred),
                            _new_inferred,
                        )
        except Exception:
            # NOT NULL inference non bloccante — se fallisce (parquet non ancora
            # esistente, raw profile mancante, errore DuckDB) si procede comunque.
            pass

    result = validate_clean(
        parquet,
        required=spec.required_columns,
        root=cfg.root,
        primary_key=spec.primary_key,
        not_null=spec.not_null,
        ranges=spec.ranges,
        max_null_pct=spec.max_null_pct,
        min_rows=spec.min_rows,
        display_path=display_parquet,
        memory_limit=memory_limit,
    )

    # column type sanity check (non bloccante, solo warning)
    cols_with_types = result.summary.get("columns_with_types") or []
    if cols_with_types:
        type_warnings = check_column_types(cols_with_types)
        result = ValidationResult(
            ok=result.ok,
            errors=result.errors,
            warnings=result.warnings + type_warnings[1],
            summary=result.summary,
            sections=result.sections,
        )

    # cross-layer raw→clean check (row retention, column coverage)
    # In sample mode la transizione non e' rappresentativa:
    # il sample raw e' troncato a N byte, il clean a sample_rows righe.
    # Disabilitiamo il row drop check, lasciamo warn_removed_columns attivo.
    transition = spec.promotion or TransitionConfig()
    if sample_mode:
        transition = TransitionConfig(
            max_row_drop_pct=None,
            warn_removed_columns=transition.warn_removed_columns,
            fail_on_row_drop_exceeded=False,
        )
    raw_dir = layer_year_dir(cfg.root, "raw", cfg.dataset, year)
    if cfg.raw_disabled:
        # Compose senza RAW: non esiste la transizione raw→clean. Restano
        # schema, regole, min_rows e il controllo dei tipi.
        promotion_result = ValidationResult(
            ok=True,
            errors=[],
            warnings=[],
            summary={
                "raw_dir": None,
                "clean_dir": str(reported_dir),
                "clean_row_count": result.summary.get("row_count"),
                "skipped": "raw_disabled",
            },
        )
    else:
        promotion_result = validate_promotion(
            raw_dir,
            out_dir,
            root=cfg.root,
            transition=transition,
            logger=logger,
            logical_clean_dir=reported_dir,
            memory_limit=memory_limit,
            require_raw=require_raw,
        )
    publication = verify_publication(out_dir)
    merged_errors = result.errors + promotion_result.errors + list(publication.errors)
    merged_warnings = result.warnings + promotion_result.warnings

    clean_cols = result.summary.get("columns") or []
    raw_row_count = promotion_result.summary.get("raw_row_count")
    clean_row_count = promotion_result.summary.get("clean_row_count") or result.summary.get(
        "row_count"
    )
    raw_col_count = promotion_result.summary.get("raw_col_count")

    # scaffold check: legge raw_profile.json come source of truth per raw_col_count,
    # bypassando _profile_raw_input che potrebbe rileggere il CSV con parametri header errati
    _profile_dir = raw_dir / "_profile"
    profile_path = _profile_dir / RAW_PROFILE
    profile_parse_error: bool = False
    trusted_raw_cols: list[str] = []
    if profile_path.exists():
        raw_profile = read_json_or_none(profile_path)
        if raw_profile is not None:

            def _to_snake(n: str) -> str:
                s = _re.sub(r"([a-z])([A-Z])", r"\1_\2", n.strip())
                s = _re.sub(r"[^a-zA-Z0-9]+", "_", s)
                return _re.sub(r"_+", "_", s).lower().strip("_") or "col"

            trusted_raw_cols = raw_profile.get("columns_raw") or []
            raw_by_norm = {_to_snake(c): c for c in trusted_raw_cols}
            clean_cols_set = set(clean_cols)
            unmapped_norm = sorted(set(raw_by_norm) - clean_cols_set)
            if unmapped_norm:
                if _sql_uses_dynamic_columns(cfg):
                    # UNPIVOT/COLUMNS(...) consuma le colonne per pattern: il
                    # confronto per nome è cieco e produrrebbe un falso positivo.
                    logger.info(
                        "[scaffold] %d colonne raw gestite da UNPIVOT dinamico "
                        "(copertura per nome non applicabile)",
                        len(unmapped_norm),
                    )
                else:
                    # Una colonna rinominata dall'alias (es. "Imprese Attive" →
                    # imprese) è mappata: se il nome raw compare nella SQL, non
                    # è "persa".
                    sql_upper = _clean_sql_text(cfg).upper()
                    unmapped = [
                        raw_by_norm[n]
                        for n in unmapped_norm
                        if raw_by_norm[n].upper() not in sql_upper
                    ]
                    if unmapped:
                        logger.info(
                            "[scaffold] %d colonne raw non mappate nel clean: %s",
                            len(unmapped),
                            unmapped,
                        )
        else:
            profile_parse_error = True

    actual_raw_col_count: int | None = len(trusted_raw_cols) if trusted_raw_cols else None
    raw_missing_columns: list[str] = []
    raw_probe_source: str | None = None
    raw_probe_reason: str | None = None

    if trusted_raw_cols:
        raw_probe_source = "raw_profile"
    elif profile_parse_error:
        raw_probe_reason = "profile_parse_failed"
    elif not profile_path.exists():
        raw_probe_reason = "no_profile_found"
    else:
        # profile exists and parsed OK but columns_raw is missing/empty
        raw_probe_reason = "profile_missing_columns_raw"

    if not trusted_raw_cols:
        # Find raw file(s) to probe actual column count — parquet preferred, CSV fallback
        _raw_file: Path | None = None
        for _pattern in ("*.parquet", "*.csv"):
            _candidates = list(raw_dir.glob(_pattern))
            if _candidates:
                _raw_file = _candidates[0]
                break
        if _raw_file is not None:
            try:
                with safe_connect(config=duckdb_config_for_limit(memory_limit)) as _con:
                    if _raw_file.suffix == ".parquet":
                        _query = f"DESCRIBE SELECT * FROM read_parquet('{sql_path(_raw_file)}')"
                    else:
                        _query = f"DESCRIBE SELECT * FROM read_csv('{sql_path(_raw_file)}', auto_detect=true)"
                        raw_probe_source = "legacy_autodetect"
                        if raw_probe_reason:
                            logger.info(
                                "[scaffold] falling back to read_csv(auto_detect=true) — %s",
                                raw_probe_reason,
                            )
                    _col_rows = _con.execute(_query).fetchall()
                    _actual_raw_col_names = [str(r[0]) for r in _col_rows]
                    actual_raw_col_count = len(_actual_raw_col_names)
                    raw_probe_source = raw_probe_source or "runtime_profile"

                    # Infer expected columns from config
                    _read = cfg.clean.read
                    _expected_cols: list[str] = []
                    if _read and _read.normalize_rows_to_columns:
                        _cols = _read.columns or {}
                        if isinstance(_cols, dict) and not _cols:
                            _expected_cols = clean_cols
                        elif isinstance(_cols, dict):
                            _expected_cols = list(_cols.keys())
                        elif isinstance(_cols, list):
                            _expected_cols = _cols
                    if _expected_cols:
                        _actual_set = set(_actual_raw_col_names)
                        raw_missing_columns = sorted(
                            c for c in _expected_cols if c not in _actual_set
                        )
            except Exception:
                pass

    if actual_raw_col_count is None:
        raw_probe_source = "unavailable"
        logger.info(
            "[scaffold] Profilo raw non disponibile — impossibile verificare coverage colonne raw."
        )

    row_drop_pct = (
        round((raw_row_count - clean_row_count) / raw_row_count * 100, 2)
        if raw_row_count and clean_row_count is not None and raw_row_count > 0
        else None
    )
    # Una trasformazione può anche moltiplicare le righe (UNPIVOT, melt):
    # `row_drop_pct` resta il delta con segno per backward compat, ma il
    # significato leggibile è la crescita (rapporto + percentuale).
    row_growth_pct = (
        round((clean_row_count - raw_row_count) / raw_row_count * 100, 2)
        if raw_row_count
        and clean_row_count is not None
        and raw_row_count > 0
        and clean_row_count > raw_row_count
        else None
    )
    row_ratio = (
        round(clean_row_count / raw_row_count, 2)
        if raw_row_count and clean_row_count is not None and raw_row_count > 0
        else None
    )
    col_drop_count = (raw_col_count - len(clean_cols)) if raw_col_count is not None else None
    col_growth_count = (
        len(clean_cols) - raw_col_count
        if raw_col_count is not None and len(clean_cols) > raw_col_count
        else None
    )

    rules = {
        k: v
        for k, v in {
            "required": spec.required_columns or [],
            "primary_key": spec.primary_key or [],
            "not_null": spec.not_null or [],
            "ranges": {c: {"min": r.min, "max": r.max} for c, r in (spec.ranges or {}).items()},
            "max_null_pct": spec.max_null_pct or {},
            "min_rows": spec.min_rows,
        }.items()
        if v not in ([], {}, None)
    }

    merged_summary = {
        "dataset": cfg.dataset,
        "year": year,
        "stats": {
            "raw_rows": raw_row_count,
            "clean_rows": clean_row_count,
            "row_drop_pct": row_drop_pct,
            **({"row_growth_pct": row_growth_pct} if row_growth_pct is not None else {}),
            **({"row_ratio": row_ratio} if row_ratio is not None else {}),
            "raw_cols": raw_col_count,
            "clean_cols": len(clean_cols),
            "col_drop_count": col_drop_count,
            **({"col_growth_count": col_growth_count} if col_growth_count is not None else {}),
            **(
                {"actual_raw_cols": actual_raw_col_count}
                if actual_raw_col_count is not None
                else {}
            ),
            **({"raw_missing_columns": raw_missing_columns} if raw_missing_columns else {}),
            **({"raw_probe_source": raw_probe_source} if raw_probe_source else {}),
        },
        "columns": clean_cols,
        "publication": publication.to_dict(),
        **({"rules": rules} if rules else {}),
    }
    merged_sections = {**(result.sections or {}), **(promotion_result.sections or {})}
    result = ValidationResult(
        ok=len(merged_errors) == 0,
        errors=merged_errors,
        warnings=merged_warnings,
        summary=merged_summary,
        sections=merged_sections,
    )

    parts = [f"ok={result.ok}"]
    if clean_row_count is not None:
        parts.append(f"{clean_row_count} rows")
    if clean_cols:
        parts.append(f"{len(clean_cols)} cols")
    if row_growth_pct is not None and row_ratio is not None:
        parts.append(f"raw->clean: x{row_ratio} righe (+{row_growth_pct}%)")
    elif row_drop_pct is not None:
        parts.append(f"drop={row_drop_pct}%")
    if merged_errors:
        parts.append(f"{len(merged_errors)} err")
    if merged_warnings:
        parts.append(f"{len(merged_warnings)} warn")
    logger.info("VALIDATE CLEAN -> %s", " ".join(parts))
    return build_validation_summary(result)
