from __future__ import annotations

from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect

from toolkit.core.column_rules import (
    check_max_null_pct,
    check_not_null,
    check_primary_key,
    check_ranges,
)
from toolkit.core.io import read_json_or_none
from toolkit.core.config import MartTableRuleConfig, MartValidationSpec
from toolkit.core.paths import METADATA, layer_dataset_dir, layer_year_dir, to_root_relative
from toolkit.core.publication import verify_publication
from toolkit.core.sql_utils import sql_path
from toolkit.core.validation import (
    ValidationResult,
    build_validation_summary,
    check_transitions,
    required_columns_check,
)


def validate_mart(
    mart_dir: str | Path,
    required_tables: list[str] | None = None,
    *,
    root: str | Path | None = None,
    table_rules: dict[str, MartTableRuleConfig | dict[str, Any]] | None = None,
    declared_tables: list[str] | None = None,
    reported_dir: str | Path | None = None,
) -> ValidationResult:
    """
    Validate MART folder with optional per-table rules.

    Backward compatible:
    - If you only pass required_tables, it checks presence + counts rows best-effort.

    Rules structure:
    table_rules:
      mart_table_name:
        required_columns: [..]
        not_null: [..]
        primary_key: [..]
        ranges:
          col: {min: 0, max: 100}
    """
    spec = (
        MartValidationSpec.from_dict(
            {
                "required_tables": required_tables,
                "table_rules": table_rules or {},
            }
        )
        or MartValidationSpec()
    )
    required_tables = spec.required_tables
    table_rules = spec.table_rules

    errors: list[str] = []
    warnings: list[str] = []

    d = Path(mart_dir)
    displayed_dir = Path(reported_dir) if reported_dir is not None else d
    dir_value = (
        to_root_relative(displayed_dir, Path(root)) if root is not None else str(displayed_dir)
    )
    if not d.exists():
        return ValidationResult(
            ok=False, errors=[f"Missing MART dir: {d}"], warnings=[], summary={"dir": dir_value}
        )

    existing_files = sorted(d.glob("*.parquet"))
    existing_tables = sorted([p.stem for p in existing_files])
    declared_tables = sorted(set(declared_tables or []))
    orphan_rules: list[str] = []

    # Required tables presence
    missing = [t for t in required_tables if t not in existing_tables]
    if missing:
        errors.append(f"Missing required MART tables: {missing}")

    if declared_tables:
        orphan_rules = sorted(table for table in table_rules.keys() if table not in declared_tables)
        if orphan_rules:
            warnings.append(
                f"MART table_rules reference tables not declared in mart.tables: {orphan_rules}"
            )

    with safe_connect() as con:
        row_counts: dict[str, int] = {}
        per_table: dict[str, Any] = {}

        for p in existing_files:
            name = p.stem

            try:
                rc = int(
                    con.execute(f"SELECT COUNT(*) FROM read_parquet('{sql_path(p)}')").fetchone()[0]
                )
                row_counts[name] = rc
            except Exception as e:
                warnings.append(f"Could not count rows for {p.name}: {e}")
                continue

            rules = table_rules.get(name)
            if not rules:
                continue

            min_rows = rules.min_rows
            if min_rows is not None and rc < min_rows:
                errors.append(f"[{name}] row_count too small: {rc} < {min_rows}")

            con.execute(f"CREATE OR REPLACE VIEW t AS SELECT * FROM read_parquet('{sql_path(p)}')")
            cols = [r[0] for r in con.execute("DESCRIBE t").fetchall()]

            # required columns
            req_cols = rules.required_columns
            required_result = required_columns_check(cols, req_cols)
            errors.extend([f"[{name}] {error}" for error in required_result.errors])

            # not null — centralizzato in core.column_rules
            prefix = f"[{name}] "
            err_warn = check_not_null(con, "t", rules.not_null, cols, prefix=prefix)
            errors.extend(err_warn[0])
            warnings.extend(err_warn[1])

            # primary key duplicates — centralizzato in core.column_rules
            err_warn = check_primary_key(con, "t", rules.primary_key, cols, prefix=prefix)
            errors.extend(err_warn[0])
            warnings.extend(err_warn[1])

            # ranges — centralizzato in core.column_rules
            err_warn = check_ranges(con, "t", rules.ranges, cols, prefix=prefix)
            errors.extend(err_warn[0])
            warnings.extend(err_warn[1])

            # max_null_pct — centralizzato in core.column_rules
            if rules.max_null_pct:
                err_warn = check_max_null_pct(con, "t", rules.max_null_pct, cols, rc, prefix=prefix)
                errors.extend(err_warn[0])
                warnings.extend(err_warn[1])

            per_table[name] = {
                "columns": cols,
                "rules": {
                    "required_columns": rules.required_columns,
                    "not_null": rules.not_null,
                    "primary_key": rules.primary_key,
                    "ranges": {
                        column: {"min": range_rule.min, "max": range_rule.max}
                        for column, range_rule in rules.ranges.items()
                    },
                    "max_null_pct": rules.max_null_pct,
                    "min_rows": rules.min_rows,
                },
            }

    return ValidationResult(
        ok=len(errors) == 0,
        errors=errors,
        warnings=warnings,
        summary={
            "dir": dir_value,
            "tables": existing_tables,
            "required_tables": required_tables,
            "declared_tables": declared_tables,
            "row_counts": row_counts,
            "orphan_table_rules": orphan_rules,
            "table_rules": {
                table: {
                    "required_columns": rule.required_columns,
                    "not_null": rule.not_null,
                    "primary_key": rule.primary_key,
                    "ranges": {
                        column: {"min": range_rule.min, "max": range_rule.max}
                        for column, range_rule in rule.ranges.items()
                    },
                    "max_null_pct": rule.max_null_pct,
                    "min_rows": rule.min_rows,
                }
                for table, rule in table_rules.items()
            },
            "per_table": per_table,
        },
    )


def _merge_mart_summaries(per_year: dict[str, Any], flat: dict[str, Any] | None) -> dict[str, Any]:
    """Unisce i summary per-anno e flat (tabelle multi-year) in uno solo."""
    if flat is None:
        return per_year

    def _union(first: list[Any], second: list[Any]) -> list[Any]:
        return list(dict.fromkeys([*first, *second]))

    merged = dict(per_year)
    merged["tables"] = sorted(_union(per_year.get("tables") or [], flat.get("tables") or []))
    merged["required_tables"] = _union(
        per_year.get("required_tables") or [], flat.get("required_tables") or []
    )
    merged["declared_tables"] = sorted(
        _union(per_year.get("declared_tables") or [], flat.get("declared_tables") or [])
    )
    merged["row_counts"] = {
        **(per_year.get("row_counts") or {}),
        **(flat.get("row_counts") or {}),
    }
    merged["orphan_table_rules"] = sorted(
        _union(
            per_year.get("orphan_table_rules") or [],
            flat.get("orphan_table_rules") or [],
        )
    )
    merged["table_rules"] = {
        **(per_year.get("table_rules") or {}),
        **(flat.get("table_rules") or {}),
    }
    merged["per_table"] = {
        **(per_year.get("per_table") or {}),
        **(flat.get("per_table") or {}),
    }
    return merged


def _merge_publication_checks(checks: list[dict[str, Any]]) -> dict[str, Any]:
    """Esito pubblicazione combinato per anno + flat (status più severo)."""
    if not checks:
        return {
            "status": "not_applicable",
            "errors": [],
            "warnings": [],
            "checked": 0,
            "outputs": [],
        }
    errors: list[str] = []
    warnings: list[str] = []
    checked = 0
    statuses: list[str] = []
    for check in checks:
        statuses.append(str(check.get("status") or ""))
        errors.extend(str(item) for item in check.get("errors") or [])
        warnings.extend(str(item) for item in check.get("warnings") or [])
        checked += int(check.get("checked") or 0)
    if "incoherent" in statuses:
        status = "incoherent"
    elif "missing_metadata" in statuses:
        status = "missing_metadata"
    elif "legacy_unverified" in statuses:
        status = "legacy_unverified"
    elif "valid" in statuses:
        status = "valid"
    else:
        status = "not_applicable"
    return {
        "status": status,
        "errors": errors,
        "warnings": warnings,
        "checked": checked,
        "outputs": [],
    }


def run_mart_validation(
    cfg,
    year: int,
    logger,
    *,
    sample_mode: bool = False,
    validate_flat_multi_year: bool = False,
    layer_dir: Path | None = None,
    logical_dir: Path | None = None,
) -> dict[str, Any]:
    final_mart_dir = layer_year_dir(cfg.root, "mart", cfg.dataset, year)
    mart_dir = Path(layer_dir) if layer_dir is not None else final_mart_dir
    reported_mart_dir = Path(logical_dir) if logical_dir is not None else final_mart_dir

    validate_rules = cfg.mart.validate.to_dict() if cfg.mart.validate else {}
    # Le tabelle multi-year (mart.tables[].years) vengono eseguite da
    # run_mart_multi_year() e scritte a livello dataset, NON nel dir
    # per-anno. Qui vanno validate nel dir flat, non in quello per-anno
    # (altrimenti risultano sempre "non prodotte", issue #445).
    multi_year_names = {t.name for t in cfg.mart.tables if t.years and t.name}
    per_year_declared = [
        t.name for t in cfg.mart.tables if t.name and t.name not in multi_year_names
    ]
    multi_year_declared = [t.name for t in cfg.mart.tables if t.name and t.name in multi_year_names]
    per_year_required = [t for t in (cfg.mart.required_tables or []) if t not in multi_year_names]
    multi_year_required = [t for t in (cfg.mart.required_tables or []) if t in multi_year_names]

    spec = (
        MartValidationSpec.from_dict(
            {
                "required_tables": per_year_required,
                **validate_rules,
            }
        )
        or MartValidationSpec()
    )

    # In sample mode, min_rows non e' applicabile (campione non rappresentativo).
    if sample_mode:
        for rule in spec.table_rules.values():
            rule.min_rows = None

    per_year_rules = {
        name: rule for name, rule in spec.table_rules.items() if name not in multi_year_names
    }
    multi_year_rules = {
        name: rule for name, rule in spec.table_rules.items() if name in multi_year_names
    }
    publication_checks: list[dict[str, Any]] = []
    per_year_expected = bool(per_year_declared or per_year_required or per_year_rules)
    if per_year_expected:
        result = validate_mart(
            mart_dir,
            required_tables=per_year_required,
            root=cfg.root,
            table_rules=per_year_rules,
            declared_tables=per_year_declared,
            reported_dir=reported_mart_dir,
        )
        per_year_publication = verify_publication(mart_dir)
        publication_checks.append(per_year_publication.to_dict())
        if per_year_publication.errors:
            result = ValidationResult(
                ok=False,
                errors=[*result.errors, *per_year_publication.errors],
                warnings=list(result.warnings),
                summary=result.summary,
                sections=result.sections,
            )
    else:
        # Config con sole tabelle multi-year (o nessuna tabella annuale):
        # il dir per-anno non è un output atteso e non va validato come mancante.
        result = ValidationResult(
            ok=True,
            errors=[],
            warnings=[],
            summary={
                "dir": (
                    to_root_relative(reported_mart_dir, Path(cfg.root))
                    if cfg.root is not None
                    else str(reported_mart_dir)
                ),
                "tables": [],
                "required_tables": [],
                "declared_tables": [],
                "row_counts": {},
                "orphan_table_rules": [],
                "table_rules": {},
                "per_table": {},
            },
        )

    flat_mart_dir: Path | None = None
    if multi_year_names and validate_flat_multi_year:
        flat_mart_dir = layer_dataset_dir(cfg.root, "mart", cfg.dataset)
        flat_result = validate_mart(
            flat_mart_dir,
            required_tables=multi_year_required,
            root=cfg.root,
            table_rules=multi_year_rules,
            declared_tables=multi_year_declared,
        )
        flat_publication = verify_publication(flat_mart_dir)
        publication_checks.append(flat_publication.to_dict())
        merged_errors = result.errors + flat_result.errors + list(flat_publication.errors)
        merged_warnings = result.warnings + flat_result.warnings
        result = ValidationResult(
            ok=not merged_errors,
            errors=merged_errors,
            warnings=merged_warnings,
            summary=_merge_mart_summaries(result.summary, flat_result.summary),
            sections=result.sections,
        )

    if not publication_checks:
        publication_checks.append(verify_publication(mart_dir).to_dict())
    pub_summary = dict(result.summary or {})
    pub_summary["publication"] = _merge_publication_checks(publication_checks)
    result = ValidationResult(
        ok=result.ok,
        errors=list(result.errors),
        warnings=list(result.warnings),
        summary=pub_summary,
        sections=result.sections,
    )

    metadata_path = mart_dir / METADATA
    metadata = read_json_or_none(metadata_path) or {}
    if not metadata and flat_mart_dir is not None:
        metadata = read_json_or_none(flat_mart_dir / METADATA) or {}
    transition_report = check_transitions(
        metadata.get("transition_profiles") or [],
        spec.transition,
    )
    has_warnings = bool(transition_report["warning_messages"])
    has_errors = bool(transition_report["error_messages"])
    merged_errors = result.errors + transition_report["error_messages"]
    merged_warnings = result.warnings + transition_report["warning_messages"]
    if has_warnings or has_errors:
        result = ValidationResult(
            ok=result.ok and not has_errors,
            errors=merged_errors,
            warnings=merged_warnings,
            summary=result.summary,
            sections={"transition": transition_report},
        )
    else:
        result = ValidationResult(
            ok=result.ok,
            errors=result.errors,
            warnings=result.warnings,
            summary=result.summary,
            sections={"transition": transition_report},
        )

    parts = [f"ok={result.ok}"]
    rc = result.summary.get("row_counts") or {}
    tables = result.summary.get("tables") or []
    if tables:
        parts.append(f"{len(tables)} tables")
    if rc:
        total = sum(rc.values())
        parts.append(f"{total} rows")
    if merged_errors:
        parts.append(f"{len(merged_errors)} err")
    if merged_warnings:
        parts.append(f"{len(merged_warnings)} warn")
    logger.info("VALIDATE MART -> %s", " ".join(parts))
    return build_validation_summary(result)


def skip_mart_validation(cfg, year: int, context, validations: dict) -> None:
    """Registra una validazione mart 'skippata' quando tutte le tabelle sono multi-year."""
    skipped_summary: dict[str, Any] = {
        "passed": True,
        "errors_count": 0,
        "warnings_count": 0,
        "quality_score": None,
        "quality_verdict": "skipped",
        "errors": [],
        "warnings": [],
        "checks": [],
        "summary": {
            "dir": str(layer_year_dir(cfg.root, "mart", cfg.dataset, year)),
            "skipped": True,
            "reason": "all mart tables are multi-year (mart.tables[].years) — "
            "validated at dataset level by run_mart_multi_year",
        },
    }
    validations["mart"] = skipped_summary
    context.set_validation("mart", skipped_summary)
