from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from lab_connectors.duckdb import safe_connect

from toolkit.core.clean_signing import render_sql_pair
from toolkit.core.constants import CLEAN_INPUT_VIEW
from toolkit.core.config import ensure_dict
from toolkit.core.layer_profile import (
    compare_layer_profiles,
    profile_relation,
    profile_parquet_files,
)
from toolkit.core.metadata import (
    config_hash_for_year,
    file_record,
    write_metadata,
)
from toolkit.core.multi_year_source import bind_multi_year_view, collect_multi_year_files
from toolkit.core.paths import (
    layer_dataset_dir,
    layer_year_dir,
    resolve_root,
    resolve_sql_path,
    serialize_metadata_path,
)
from toolkit.core.redaction import redact_exception
from toolkit.core.logging import short_path
from toolkit.core.publication import (
    PUBLICATION_SCHEMA_VERSION,
    StagedLayer,
    discard_staging,
    prepare_staging,
    publish_staged,
    staged_from_dir,
)
from toolkit.core.sql_utils import sql_path as _sql_path_quote
from toolkit.core.support import (
    flatten_support_template_ctx,
    resolve_support_payloads,
    support_inputs_from_payloads,
)
from toolkit.core.template import build_runtime_template_ctx, public_template_ctx


_CLEAN_INPUT_TOKEN_RE = re.compile(rf"\b{CLEAN_INPUT_VIEW}\b", re.IGNORECASE)


def parquet_copy_options(table_cfg: Any) -> str:
    """Opzioni `COPY … (…)` per il parquet di una tabella mart.

    Sempre Parquet + ZSTD; `row_group_size` solo se dichiarato in
    `mart.tables[].row_group_size`. Il row group è l'unità minima che un
    lettore scarica da un file remoto: con il default (122.880 righe) una
    tabella più piccola finisce in un blocco solo, e ogni lookup per chiave
    legge tutto il file.
    """
    opts = "FORMAT PARQUET, COMPRESSION ZSTD"
    cfg = table_cfg if isinstance(table_cfg, dict) else {}
    row_group_size = cfg.get("row_group_size")
    if row_group_size:
        opts += f", ROW_GROUP_SIZE {int(row_group_size)}"
    return opts


def _cleanup_stale_mart_outputs(mart_dir: Path, declared: set[str], logger) -> list[Path]:
    """Rimuove i parquet mart non piu' dichiarati in dataset.yml (issue #426).

    Le tabelle rinominate lasciavano il vecchio parquet su disco: il layer
    tool poteva leggere quello sbagliato (ordine alfabetico). La pulizia gira
    dopo la scrittura dei nuovi output, cosi' un run fallito non cancella
    nulla.

    La dir e' considerata output-only: ogni ``*.parquet`` non dichiarato viene
    rimosso, compresi eventuali file manuali (il warning li nomina). Nel
    percorso multi-year gira prima di ``_validate_multi_year_tables``: se la
    validazione fallisce, i file rimossi sono comunque non dichiarati.
    """
    removed: list[Path] = []
    if not declared or not mart_dir.is_dir():
        return removed
    for path in sorted(mart_dir.glob("*.parquet")):
        if path.stem in declared:
            continue
        path.unlink()
        removed.append(path)
        logger.warning("MART: rimosso output non dichiarato %s", short_path(path))
    return removed


def _validate_multi_year_tables(
    mart_dir: Path,
    mart_cfg: dict[str, Any],
    *,
    root: str | Path | None,
    multi_year_tables: list[dict[str, Any]],
    reported_dir: Path | None = None,
) -> dict[str, Any]:
    """Valida le tabelle multi-year prodotte a livello dataset (issue #445).

    Applica le table_rules e required_tables relative alle tabelle con
    ``years``. Prima del fix queste regole non venivano mai applicate:
    la validazione per-anno le escludeva (tabelle non nel dir per-anno) e
    il passaggio multi-year non validava nulla.
    """
    multi_year_names: set[str] = {str(t.get("name")) for t in multi_year_tables if t.get("name")}
    validate_rules = (mart_cfg.get("validate") or {}).get("table_rules") or {}
    required_tables = (mart_cfg.get("required_tables") or []) or []

    multi_year_rules = {
        name: rule for name, rule in validate_rules.items() if name in multi_year_names
    }
    multi_year_required = [t for t in required_tables if t in multi_year_names]

    # Import locale: evita di caricare validate_mart al module-import di run.py
    # (il dry-run importa run.py e non deve tirare su l'intero stack di
    # validazione mart).
    from toolkit.mart.validate import validate_mart

    result = validate_mart(
        mart_dir,
        required_tables=multi_year_required or None,
        root=root,
        table_rules=multi_year_rules,
        declared_tables=list(multi_year_names),
        reported_dir=reported_dir,
    )

    return {
        "passed": result.ok,
        "errors_count": len(result.errors),
        "warnings_count": len(result.warnings),
        "errors": result.errors,
        "warnings": result.warnings,
        "summary": result.summary,
    }


# ---------------------------------------------------------------------------
# Multi-year mart tables (assorbe ex-cross_year)
# ---------------------------------------------------------------------------


def _run_mart_multi_year_impl(
    dataset: str,
    dataset_years: list[int],
    root: str | None,
    mart_cfg: dict[str, Any],
    logger,
    *,
    base_dir: Path | None = None,
    output_cfg: dict[str, Any] | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    source_id: str | None = None,
    smoke: bool = False,
    work_dir: Path | None = None,
    logical_dir: Path | None = None,
    pipeline_run_id: str | None = None,
) -> dict[str, Any]:
    """Run multi-year MART tables (tables with explicit ``years`` in config).

    Nota provenienza: il mart multi-anno è un'operazione a livello dataset,
    fuori da un ``RunContext`` per anno — non ha un run record proprio, quindi
    il suo ``metadata.json`` non porta ``run_id``.

    Assorbe la funzionalita' dell'ex layer cross_year: ogni tabella
    con ``years`` viene eseguita una volta aggregando i parquet di
    tutti gli anni specificati.

    Output: ``data/mart/{dataset}/{name}.parquet`` (dataset-level, no year subdir).
    """
    mart_cfg = ensure_dict(mart_cfg)
    output_cfg = ensure_dict(output_cfg)
    support_cfg = ensure_dict(support_cfg)
    root_dir = resolve_root(root)
    final_dir = logical_dir or layer_dataset_dir(root, "mart", dataset)
    multi_year_dir = work_dir or final_dir
    multi_year_dir.mkdir(parents=True, exist_ok=True)

    tables = mart_cfg.get("tables") or []
    multi_year_tables = [t for t in tables if isinstance(t, dict) and t.get("years")]
    if not multi_year_tables:
        return {"output_rows": 0, "output_bytes": 0, "tables_count": 0, "col_count": None}

    support_payloads = resolve_support_payloads(
        support_cfg, require_exists=True, smoke=smoke, root=Path(root_dir)
    )
    base_ctx = build_runtime_template_ctx(
        dataset=dataset,
        year=dataset_years[0] if dataset_years else 0,
        root=root_dir,
        base_dir=base_dir,
        support=flatten_support_template_ctx(support_payloads),
    )
    years_csv = ",".join(str(y) for y in dataset_years)
    base_ctx["years"] = years_csv
    base_ctx["years_csv"] = years_csv

    run_dir = multi_year_dir / "_run"
    run_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    executed: list[dict[str, Any]] = []
    total_rows = 0
    input_files: set[Path] = set()

    with safe_connect() as con:
        for i, table in enumerate(multi_year_tables, start=1):
            name = table.get("name")
            sql_rel = table.get("sql")
            if not name or not sql_rel:
                raise ValueError("Each mart multi-year table entry must include: name, sql")

            files = collect_multi_year_files(
                root,
                dataset,
                years=table.get("years", []),
                source_layer=table.get("source_layer", "clean"),
                source_table=table.get("source_table"),
            )
            input_files.update(files)
            bind_multi_year_view(con, files, source_layer=table.get("source_layer", "clean"))

            sql_path = resolve_sql_path(sql_rel, base_dir=base_dir)
            if not sql_path.exists():
                raise FileNotFoundError(f"MART multi-year SQL file not found: {sql_path}")

            sql, execution_sql = render_sql_pair(sql_path.read_text(encoding="utf-8"), base_ctx)

            rendered_sql_path: Path | None = None
            if run_dir is not None:
                rendered_sql_path = run_dir / f"{i:02d}_{name}_rendered.sql"
                rendered_sql_path.write_text(sql, encoding="utf-8")

            try:
                con.execute(f"CREATE OR REPLACE TABLE {name} AS {execution_sql}")
            except Exception as exc:
                raise redact_exception(exc) from None
            output_profile = profile_relation(con, name)
            row_count = int(output_profile.get("row_count") or 0)
            total_rows += row_count

            out = multi_year_dir / f"{name}.parquet"
            con.execute(f"COPY {name} TO '{out}' ({parquet_copy_options(table)});")

            written.append(out)
            executed.append(
                {
                    "name": name,
                    "sql": serialize_metadata_path(sql_path, base_dir),
                    "sql_rendered": serialize_metadata_path(
                        final_dir / "_run" / f"{i:02d}_{name}_rendered.sql", root_dir
                    ),
                    "output": serialize_metadata_path(final_dir / f"{name}.parquet", root_dir),
                    "years": table.get("years", []),
                    "source_layer": table.get("source_layer", "clean"),
                    "source_table": table.get("source_table"),
                    "source_inputs": [serialize_metadata_path(p, root_dir) for p in files],
                }
            )

    # Validazione delle tabelle multi-year a livello dataset (issue #445):
    # le table_rules/required_tables delle tabelle con years vengono
    # applicate qui, dopo la produzione. Prima questa validazione non
    # esisteva: le regole multi-year non venivano mai applicate.
    validation_result = _validate_multi_year_tables(
        multi_year_dir,
        mart_cfg,
        root=root_dir,
        multi_year_tables=multi_year_tables,
        reported_dir=final_dir,
    )
    if not validation_result["passed"]:
        # La validazione delle tabelle multi-year è fallita: non pubblicare.
        logger.error("MART multi-year validation failed: %s", validation_result["errors"])
        return {
            "output_rows": total_rows,
            "output_bytes": 0,
            "tables_count": len(written),
            "col_count": None,
            "validation_passed": False,
            "validation_errors": validation_result["errors"],
        }

    outputs = [file_record(p) for p in written]
    metadata_payload: dict[str, Any] = {
        "layer": "mart_multi_year",
        "dataset": dataset,
        "years": dataset_years,
        "publication_schema_version": PUBLICATION_SCHEMA_VERSION,
        "config_hash": config_hash_for_year(base_dir, dataset_years[0]) if dataset_years else None,
        "outputs": outputs,
        # Gli input del mart multi-anno: ogni tabella legge N parquet clean
        # (uno per anno). Senza questo elenco il sidecar a livello dataset non
        # dice da dove viene, e la provenienza non può risalire al clean.
        "inputs": [file_record(p) for p in sorted(input_files)],
        "output_paths": [serialize_metadata_path(final_dir / p.name, root_dir) for p in written],
        "tables": executed,
        "validation": validation_result,
    }
    if source_id:
        metadata_payload["source_id"] = source_id
    if pipeline_run_id:
        metadata_payload["pipeline_run_id"] = pipeline_run_id
    write_metadata(multi_year_dir, metadata_payload)
    total_bytes = sum(p.stat().st_size for p in written if p.exists())
    col_count = (
        sum(
            len(t.get("output_profile", {}).get("columns", []))
            for t in executed
            if "output_profile" in t
        )
        or None
    )
    logger.info("MART multi-year -> %s (%d tables)", final_dir, len(written))
    return {
        "output_rows": total_rows,
        "output_bytes": total_bytes,
        "tables_count": len(written),
        "col_count": col_count,
        "validation_passed": True,
        "validation_errors": [],
    }


def run_mart_multi_year(
    dataset: str,
    dataset_years: list[int],
    root: str | None,
    mart_cfg: dict[str, Any],
    logger,
    *,
    base_dir: Path | None = None,
    output_cfg: dict[str, Any] | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    source_id: str | None = None,
    smoke: bool = False,
    stage_dir: Path | None = None,
    publish: bool = True,
    pipeline_run_id: str | None = None,
) -> dict[str, Any]:
    if stage_dir is None:
        staged: StagedLayer = prepare_staging(root, "mart", dataset, None)
    else:
        staged = staged_from_dir(root, "mart", dataset, None, Path(stage_dir))
    own_staging = stage_dir is None
    try:
        result = _run_mart_multi_year_impl(
            dataset,
            dataset_years,
            root,
            mart_cfg,
            logger,
            base_dir=base_dir,
            output_cfg=output_cfg,
            support_cfg=support_cfg,
            source_id=source_id,
            smoke=smoke,
            work_dir=staged.stage_dir,
            logical_dir=staged.final_dir,
            pipeline_run_id=pipeline_run_id,
        )
        if not result.get("validation_passed", True):
            if own_staging:
                discard_staging(staged)
            return result
        if own_staging:
            if publish:
                publish_staged(staged, cleanup_stale_parquet=True, logger=logger)
            else:
                discard_staging(staged)
        return result
    except BaseException:
        if own_staging:
            discard_staging(staged)
        raise


# ---------------------------------------------------------------------------
# Hierarchy levels: generatore runtime di tabelle aggregate
# ---------------------------------------------------------------------------

_NUMERIC_TYPES = {
    "INTEGER",
    "BIGINT",
    "HUGEINT",
    "SMALLINT",
    "TINYINT",
    "DOUBLE",
    "FLOAT",
    "DECIMAL",
    "REAL",
}


def _run_hierarchy_levels(
    con,
    mart_cfg: dict[str, Any],
    dataset: str,
    year: int,
    mart_dir: Path,
    *,
    logger,
) -> tuple[list[Path], list[dict[str, Any]], int]:
    """Genera ed esegue tabelle mart per ogni livello gerarchico.

    Ogni livello produce una tabella aggregata: SELECT grain, SUM(metrics)
    FROM source GROUP BY grain. Le colonne metriche sono scoperte per
    introspection dalla tabella sorgente (tutte le colonne numeriche).

    Returns (written_paths, executed_records, total_rows).
    """
    hierarchy = mart_cfg.get("hierarchy")
    if not hierarchy:
        return [], [], 0

    levels = hierarchy.get("levels", [])
    if not levels:
        return [], [], 0

    written: list[Path] = []
    executed: list[dict[str, Any]] = []
    total_rows = 0

    for level_cfg in levels:
        level_name = level_cfg.get("level", "unknown")
        table_name = level_cfg.get("table", f"h_{level_name}")
        grain = level_cfg.get("grain", [])
        source_table = level_cfg.get("source_table") or CLEAN_INPUT_VIEW

        if not grain:
            logger.warning("hierarchy level '%s' has no grain columns — skipping", level_name)
            continue

        # Verify source table exists before profiling
        try:
            con.execute(f"SELECT COUNT(*) FROM {source_table}").fetchone()
        except Exception:
            raise ValueError(
                f"hierarchy level '{level_name}' source table '{source_table}' not found. "
                "Hierarchy levels need clean parquet files (run 'toolkit run clean' first) "
                "or a source_table that references an existing mart table."
            )

        # Discover metric columns (all numeric types not used as grain)
        # DuckDB types may include precision like DECIMAL(3,1), BIGINT etc.
        # Use startswith to catch parameterized types
        source_profile = profile_relation(con, source_table)
        grain_lower = [g.lower() for g in grain]
        metric_cols = [
            c["name"]
            for c in source_profile.get("columns", [])
            if any(c["type"].upper().startswith(num_t) for num_t in _NUMERIC_TYPES)
            and c["name"].lower() not in grain_lower
        ]

        # Remove excluded columns from metrics (e.g. year, codes — numeric
        # columns that are dimensions rather than additive metrics)
        exclude_metrics = level_cfg.get("exclude_metrics") or []
        if exclude_metrics:
            excluded_lower = [e.lower() for e in exclude_metrics]
            metric_cols = [c for c in metric_cols if c.lower() not in excluded_lower]

        # Build grain expression (safe quoting via double-quote)
        grain_expr = ", ".join(f'"{g}"' for g in grain)

        if metric_cols:
            # Cap metrics at 30 to avoid absurdly wide tables
            sum_metrics = metric_cols[:30]
            sum_expr = ",\n  ".join(f'SUM("{m}") AS "{m}"' for m in sum_metrics)
            sql = (
                f"-- {level_name}: aggregazione gerarchica\n"
                f"SELECT\n"
                f"  {grain_expr},\n"
                f"  {sum_expr}\n"
                f"FROM {source_table}\n"
                f"GROUP BY {grain_expr}"
            )
        else:
            # No metric columns → count records per grain
            sql = (
                f"-- {level_name}: conteggio record\n"
                f"SELECT\n"
                f"  {grain_expr},\n"
                f"  COUNT(*) AS record_count\n"
                f"FROM {source_table}\n"
                f"GROUP BY {grain_expr}"
            )

        # Execute hierarchy level as a mart table
        con.execute(f'CREATE OR REPLACE TABLE "{table_name}" AS {sql}')
        output_profile = profile_relation(con, table_name)
        row_count = int(output_profile.get("row_count") or 0)
        total_rows += row_count

        out = mart_dir / f"{table_name}.parquet"
        # Scrittura atomica: niente parquet troncati se il run viene interrotto.
        tmp_out = out.with_name(f".{out.name}.tmp")
        con.execute(f"COPY \"{table_name}\" TO '{tmp_out}' (FORMAT PARQUET, COMPRESSION ZSTD);")
        tmp_out.replace(out)
        written.append(out)

        executed.append(
            {
                "name": table_name,
                "level": level_name,
                "grain": grain,
                "source": source_table,
                "metric_columns": metric_cols[:30],
                "row_count": row_count,
            }
        )

        logger.info("  hierarchy level '%s' -> %s (%d rows)", level_name, out, row_count)

    return written, executed, total_rows


# ---------------------------------------------------------------------------
# Single-year mart tables
# ---------------------------------------------------------------------------


def _run_mart_impl(
    dataset: str,
    year: int,
    root: str | None,
    mart_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    clean_cfg: dict[str, Any] | None = None,
    output_cfg: dict[str, Any] | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    source_id: str | None = None,
    smoke: bool = False,
    run_id: str | None = None,
    work_dir: Path | None = None,
    logical_dir: Path | None = None,
):
    mart_cfg = ensure_dict(mart_cfg)
    clean_cfg = ensure_dict(clean_cfg)
    output_cfg = ensure_dict(output_cfg)
    support_cfg = ensure_dict(support_cfg)
    root_dir = resolve_root(root)
    clean_dir = layer_year_dir(root, "clean", dataset, year)
    logical_mart_dir = logical_dir or layer_year_dir(root, "mart", dataset, year)
    mart_dir = work_dir or logical_mart_dir
    mart_dir.mkdir(parents=True, exist_ok=True)

    clean_sql_configured = bool((clean_cfg or {}).get("sql"))
    clean_files: list[Path] = []
    if clean_sql_configured:
        if not clean_dir.exists():
            raise FileNotFoundError(
                f"CLEAN dir not found: {clean_dir}. Run: toolkit run clean -c dataset.yml"
            )
        clean_files = list(clean_dir.glob("*.parquet"))
        if not clean_files:
            raise FileNotFoundError(f"No CLEAN parquet found in {clean_dir}")
    clean_input_profile = profile_parquet_files(clean_files) if clean_files else None
    support_inputs: list[dict[str, Any]] = []

    with safe_connect() as con:
        if clean_files:
            # clean_input view
            if len(clean_files) == 1:
                con.execute(
                    f"CREATE VIEW {CLEAN_INPUT_VIEW} AS SELECT * FROM read_parquet('{_sql_path_quote(clean_files[0])}')"
                )
            else:
                paths = ",".join([f"'{_sql_path_quote(p)}'" for p in clean_files])
                con.execute(
                    f"CREATE VIEW {CLEAN_INPUT_VIEW} AS SELECT * FROM read_parquet([{paths}])"
                )

        tables = mart_cfg.get("tables") or []
        has_hierarchy = bool(mart_cfg.get("hierarchy"))
        if not isinstance(tables, list) or (not tables and not has_hierarchy):
            raise ValueError(
                "mart.tables missing or empty in dataset.yml "
                "(add explicit tables or a hierarchy section)"
            )

        support_payloads = resolve_support_payloads(
            support_cfg, require_exists=True, smoke=smoke, root=Path(root_dir)
        )
        if not clean_sql_configured and support_cfg:
            support_inputs = support_inputs_from_payloads(support_payloads)
        template_ctx = build_runtime_template_ctx(
            dataset=dataset,
            year=year,
            root=root_dir,
            base_dir=base_dir,
            support=flatten_support_template_ctx(support_payloads, year=year),
        )

        run_dir = mart_dir / "_run"
        run_dir.mkdir(parents=True, exist_ok=True)

        written: list[Path] = []
        executed: list[dict[str, Any]] = []
        table_profiles: dict[str, Any] = {}
        transition_profiles: list[dict[str, Any]] = []
        total_rows = 0

        # Filtra tabelle multi-year: vengono eseguite da run_mart_multi_year()
        single_year_tables = [t for t in tables if isinstance(t, dict) and not t.get("years")]

        for i, table in enumerate(single_year_tables, start=1):
            if not isinstance(table, dict):
                raise ValueError("Each entry in mart.tables must be a mapping (dict).")

            name = table.get("name")
            sql_rel = table.get("sql")
            if not name or not sql_rel:
                raise ValueError("Each mart.tables entry must include: name, sql")

            sql_path = resolve_sql_path(sql_rel, base_dir=base_dir)
            if not sql_path.exists():
                raise FileNotFoundError(f"MART SQL file not found: {sql_path}")

            sql, execution_sql = render_sql_pair(sql_path.read_text(encoding="utf-8"), template_ctx)

            if not clean_sql_configured and _CLEAN_INPUT_TOKEN_RE.search(sql):
                raise ValueError(
                    f"MART SQL references {CLEAN_INPUT_VIEW} but clean.sql is not configured in dataset.yml"
                )

            # Save rendered SQL for audit/debug
            rendered_sql_path: Path | None = None
            if run_dir is not None:
                rendered_sql_path = run_dir / f"{i:02d}_{name}_rendered.sql"
                rendered_sql_path.write_text(sql, encoding="utf-8")

            # Create table and export
            try:
                con.execute(f"CREATE OR REPLACE TABLE {name} AS {execution_sql}")
            except Exception as exc:
                raise redact_exception(exc) from None
            output_profile = profile_relation(con, name)
            row_count = int(output_profile.get("row_count") or 0)
            total_rows += row_count

            out = mart_dir / f"{name}.parquet"
            con.execute(f"COPY {name} TO '{out}' ({parquet_copy_options(table)});")

            written.append(out)
            table_profiles[name] = output_profile
            transition_profile = compare_layer_profiles(
                clean_input_profile,
                output_profile,
                source_layer="clean",
                target_layer="mart",
                target_name=name,
            )
            if transition_profile is not None:
                transition_profiles.append(transition_profile)
            executed.append(
                {
                    "name": name,
                    "sql": serialize_metadata_path(sql_path, base_dir),
                    "sql_rendered": serialize_metadata_path(
                        logical_mart_dir / "_run" / rendered_sql_path.name
                        if rendered_sql_path is not None
                        else None,
                        root_dir,
                    ),
                    "output": serialize_metadata_path(
                        logical_mart_dir / f"{name}.parquet", root_dir
                    ),
                }
            )

        # Hierarchy levels: generates aggregation tables from clean data
        if has_hierarchy:
            hierarchy_written, hierarchy_executed, hierarchy_rows = _run_hierarchy_levels(
                con,
                mart_cfg,
                dataset,
                year,
                mart_dir,
                logger=logger,
            )
            written.extend(hierarchy_written)
            executed.extend(hierarchy_executed)
            total_rows += hierarchy_rows

    declared_names = {str(t.get("name")) for t in single_year_tables if t.get("name")}
    declared_names.update(str(e["name"]) for e in executed if e.get("name"))

    outputs = [file_record(p) for p in written]
    metadata_payload: dict[str, Any] = {
        "layer": "mart",
        "dataset": dataset,
        "year": year,
        "publication_schema_version": PUBLICATION_SCHEMA_VERSION,
        "config_hash": config_hash_for_year(base_dir, year),
        "inputs": [file_record(p) for p in clean_files] + support_inputs,
        "outputs": outputs,
        "output_paths": [
            serialize_metadata_path(logical_mart_dir / p.name, root_dir) for p in written
        ],
        "template_ctx": public_template_ctx(template_ctx),
        "tables": executed,
        "hierarchy_enabled": bool(mart_cfg.get("hierarchy")),
        "clean_input_profile": clean_input_profile,
        "table_profiles": table_profiles,
        "transition_profiles": transition_profiles,
    }
    if source_id:
        metadata_payload["source_id"] = source_id
    if run_id:
        metadata_payload["run_id"] = run_id
    write_metadata(mart_dir, metadata_payload)
    total_bytes = sum(p.stat().st_size for p in written if p.exists())
    col_count = (
        sum(len(tp.get("columns", [])) for tp in table_profiles.values())
        if table_profiles
        else None
    )
    logger.info(
        "MART -> %s (%d tables, %d rows)",
        short_path(logical_mart_dir, root),
        len(written),
        total_rows,
    )
    return {
        "output_rows": total_rows,
        "output_bytes": total_bytes,
        "tables_count": len(written),
        "col_count": col_count,
    }


def run_mart(
    dataset: str,
    year: int,
    root: str | None,
    mart_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    clean_cfg: dict[str, Any] | None = None,
    output_cfg: dict[str, Any] | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    source_id: str | None = None,
    smoke: bool = False,
    run_id: str | None = None,
    stage_dir: Path | None = None,
    publish: bool = True,
):
    if stage_dir is None:
        staged: StagedLayer = prepare_staging(root, "mart", dataset, year, stage_id=run_id)
    else:
        staged = staged_from_dir(root, "mart", dataset, year, Path(stage_dir))
    own_staging = stage_dir is None
    try:
        result = _run_mart_impl(
            dataset,
            year,
            root,
            mart_cfg,
            logger,
            base_dir=base_dir,
            clean_cfg=clean_cfg,
            output_cfg=output_cfg,
            support_cfg=support_cfg,
            source_id=source_id,
            smoke=smoke,
            run_id=run_id,
            work_dir=staged.stage_dir,
            logical_dir=staged.final_dir,
        )
    except Exception as exc:
        if own_staging:
            discard_staging(staged)
        safe_exc = redact_exception(exc)
        if safe_exc is not exc:
            raise safe_exc from None
        raise
    except BaseException:
        if own_staging:
            discard_staging(staged)
        raise
    if own_staging:
        if publish:
            publish_staged(staged, cleanup_stale_parquet=True, logger=logger)
        else:
            discard_staging(staged)
    return result
