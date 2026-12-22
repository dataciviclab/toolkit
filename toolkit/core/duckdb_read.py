from __future__ import annotations

import json
import os
import shutil
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
from toolkit.core.constants import RAW_INPUT_VIEW, RAW_INPUT_SOURCE_VIEW
from toolkit.core.input_file import RawInputFile
from toolkit.core.read_csv_normalized import _execute_normalized_csv_read
from toolkit.core.read_excel import _execute_excel_read
from toolkit.core.sql_utils import csv_trim_projection, parse_column_value
from toolkit.core.sql_utils import q_ident, quote_list, sql_path
from toolkit.core.csv_read import (
    csv_read_option_strings,
    normalize_read_cfg,
    robust_preset,
)

SUPPORTED_INPUT_EXTS = {
    ".csv",
    ".tsv",
    ".txt",
    ".parquet",
    ".csv.gz",
    ".tsv.gz",
    ".txt.gz",
    ".xlsx",
    ".xls",
    ".ods",
    ".nt.gz",
}


@dataclass(frozen=True)
class ReadInfo:
    source: str
    params_used: dict[str, Any]


def _csv_read_options(
    read_cfg: dict[str, Any],
    *,
    input_files: list[RawInputFile] | None = None,
) -> tuple[list[str], dict[str, Any], dict[str, str] | None]:
    """Build DuckDB read_csv options, track params, extract source columns.

    Delegates the option-string building to the shared
    ``csv_read_option_strings`` in ``core/csv_read.py``.
    The header/skip override logic (triggered when explicit columns are
    provided) stays here because it is a runtime concern specific to the
    clean layer.
    """
    header = read_cfg.get("header", True)
    skip = read_cfg.get("skip")
    columns = read_cfg.get("columns")

    # Parse compact column values ("clean_name:DUCKDB_TYPE") and separate
    # raw names from types.  DuckDB's columns={} option needs raw names + types;
    # the projection (csv_trim_projection) handles the rename using the original
    # columns values which may contain "clean_name:DUCKDB_TYPE".
    source_columns: dict[str, str] | None = None
    if columns:
        columns_csv: dict[str, str] = {}  # raw_name -> dtype for DuckDB columns={}
        for raw_name, value in columns.items():
            _, dtype = parse_column_value(raw_name, value)
            columns_csv[raw_name] = dtype
        source_columns = columns_csv
        # Mutate read_cfg["columns"] so csv_read_option_strings sees clean types
        read_cfg["columns"] = columns_csv

    # Runtime override: when explicit columns are set, force header=false
    # and bump skip by 1 so the header row is consumed as data.
    parser_header = bool(header)
    parser_skip = int(skip) if skip is not None else None
    if source_columns and parser_header:
        parser_header = False
        parser_skip = (parser_skip or 0) + 1

    # Build the shared option strings, then prepend union_by_name and
    # append header/skip (which are layer-specific).
    # Skip union_by_name when explicit columns are provided (they define the
    # schema, so sniffing is unnecessary and can conflict) or when
    # auto_detect=false with multiple files (different column counts).
    auto_detect = read_cfg.get("auto_detect")
    multi_file = len(input_files) > 1 if input_files else False
    use_union = not source_columns and not (auto_detect is False and multi_file)
    opts = (["union_by_name=true"] if use_union else []) + csv_read_option_strings(read_cfg)
    opts.append(f"header={'true' if parser_header else 'false'}")
    if parser_skip is not None:
        opts.append(f"skip={parser_skip}")

    # Build params_used for logging/metadata
    params_used: dict[str, Any] = {}
    for key in (
        "delim",
        "sep",
        "encoding",
        "decimal",
        "thousands",
        "dateformat",
        "timestampformat",
        "nullstr",
        "auto_detect",
        "all_varchar",
        "strict_mode",
        "ignore_errors",
        "null_padding",
        "parallel",
        "quote",
        "escape",
        "comment",
        "max_line_size",
        "columns",
    ):
        val = read_cfg.get(key)
        if val is not None:
            if key == "columns" and isinstance(val, dict):
                params_used[key] = dict(val)
            else:
                params_used[key] = val
    params_used["header"] = parser_header
    if parser_skip is not None:
        params_used["skip"] = parser_skip

    return opts, params_used, source_columns


def _sql_escape(val: str) -> str:
    """Escape a string literal for safe embedding in SQL."""
    return val.replace("'", "''")


def _build_inject_expressions(
    input_files: list[RawInputFile],
    all_inject_cols: dict[str, dict[str, str]] | None = None,
) -> tuple[list[str], set[str]]:
    """Build CASE expressions for inject_column and return (expressions, column_names)."""
    if all_inject_cols is None:
        all_inject_cols = _collect_inject_columns(input_files)
    if not all_inject_cols:
        return [], set()

    inject_exprs: list[str] = []
    for col_name, file_values in all_inject_cols.items():
        whens = " ".join(
            f"WHEN filename LIKE '%{fname}' THEN '{_sql_escape(val)}'"
            for fname, val in file_values.items()
        )
        inject_exprs.append(f"CASE {whens} END AS {q_ident(col_name)}")
    return inject_exprs, set(all_inject_cols.keys())


def _collect_inject_columns(input_files: list[RawInputFile]) -> dict[str, dict[str, str]]:
    """Collect all inject_column configs: {col_name: {filename: value}}."""
    all_inject_cols: dict[str, dict[str, str]] = {}
    for f in input_files:
        if f.inject_column:
            for col_name, col_value in f.inject_column.items():
                all_inject_cols.setdefault(col_name, {})[f.path.name] = col_value
    return all_inject_cols


def _probe_read_health(
    con: duckdb.DuckDBPyConnection,
    raw_paths: list[Path],
    base_opts: list[str],
) -> dict[str, Any]:
    """Diagnostica la lettura quando ``ignore_errors`` e' attivo (B4).

    - ``strict_readable``: il RAW e' leggibile anche SENZA ignore_errors? Se no,
      ignore_errors sta mascherando errori (encoding/struttura).
    - ``rejected_rows``/``reject_reasons``: righe scartate in silenzio
      (``store_rejects`` → ``reject_errors``).

    DuckDB non supporta ``store_rejects`` con ``union_by_name`` → i probe
    rileggono i file senza ``union_by_name`` (approssimazione per schema
    multi-file). Costo: una rilettura per probe, solo con ``ignore_errors``.
    """
    strict_opts = [
        ("ignore_errors=false" if opt.startswith("ignore_errors") else opt)
        for opt in base_opts
        if not opt.startswith("union_by_name")
    ]
    strict_sql = ", ".join(strict_opts)

    # Prima i reject: il probe strict fallisce di proposito e lascia la
    # connessione DuckDB in stato aborted. Se partisse prima, il probe
    # successivo non vedrebbe reject_errors e riporterebbe 0 righe scartate.
    reject_opts = [opt for opt in base_opts if not opt.startswith("union_by_name")]
    reject_opts.append("store_rejects=true")
    reject_sql = ", ".join(reject_opts)
    total = 0
    reasons: dict[str, int] = {}
    for path in raw_paths:
        try:
            # Deve leggere TUTTE le colonne: un `SELECT count(*)` non popola
            # reject_errors. COPY verso devnull evita di materializzare il file.
            con.execute(
                "COPY (SELECT * FROM "
                f"read_csv('{sql_path(path)}', {reject_sql})) "
                f"TO '{os.devnull}' (FORMAT CSV, HEADER false);"
            )
        except duckdb.Error:
            try:
                con.rollback()
            except duckdb.Error:
                pass
            continue
        try:
            rows = con.execute(
                "SELECT error_type, count(*) FROM reject_errors GROUP BY 1"
            ).fetchall()
        except duckdb.Error:
            rows = []
        for error_type, count in rows:
            reasons[str(error_type)] = reasons.get(str(error_type), 0) + int(count)
            total += int(count)
        for table in ("reject_errors", "reject_scans"):
            try:
                con.execute(f"DROP TABLE IF EXISTS {table}")
            except duckdb.Error:
                pass

    strict_readable = True
    for path in raw_paths:
        try:
            con.execute(
                "CREATE OR REPLACE TEMP TABLE _tk_strict_probe AS "
                f"SELECT count(*) FROM read_csv('{sql_path(path)}', {strict_sql});"
            )
        except duckdb.Error:
            strict_readable = False
            try:
                con.rollback()
            except duckdb.Error:
                pass
            break

    return {
        "strict_readable": strict_readable,
        "rejected_rows": total,
        "reject_reasons": reasons,
    }


def _execute_csv_read(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
) -> dict[str, Any]:
    if read_cfg.get("normalize_rows_to_columns"):
        return _execute_normalized_csv_read(con, input_files, read_cfg)

    if read_cfg.get("align_by_header"):
        raise ValueError("align_by_header=true requires normalize_rows_to_columns=true")

    has_inject = any(f.inject_column for f in input_files)
    all_inject_cols = _collect_inject_columns(input_files) if has_inject else {}
    raw_paths = [f.path for f in input_files]
    paths = quote_list(raw_paths)
    trim_whitespace = read_cfg.get("trim_whitespace", True)
    sample_size = read_cfg.get("sample_size")

    # Capture original columns (may contain "clean_name:DUCKDB_TYPE") before
    # _csv_read_options mutates read_cfg["columns"] to have only types.
    # This is needed for csv_trim_projection to perform the rename.
    original_columns = read_cfg.get("columns")

    opts, params_used, source_columns = _csv_read_options(read_cfg, input_files=input_files)
    # Provenienza per riga: il nome del file raw da cui arriva la riga.
    # Serve ai dataset con risorse full + delta, dove la sostituzione va fatta
    # per chiave applicativa (es. CIG) e non per riga.
    source_file = bool(read_cfg.get("source_file", False))
    if source_file and "filename=true" not in opts:
        opts.append("filename=true")
    if sample_size is not None:
        opts.append(f"sample_size={int(sample_size)}")
        params_used["sample_size"] = int(sample_size)

    # B4: se ignore_errors e' attivo, DuckDB puo' scartare righe in silenzio o
    # mascherare errori (encoding/struttura). Diagnostica la lettura e riportala.
    if read_cfg.get("ignore_errors"):
        health = _probe_read_health(con, raw_paths, opts)
        params_used["ignore_errors_strict_readable"] = health["strict_readable"]
        if health["rejected_rows"] > 0:
            params_used["rejected_rows"] = health["rejected_rows"]
            params_used["reject_reasons"] = health["reject_reasons"]
        if read_cfg.get("allow_rejected_rows"):
            params_used["allow_rejected_rows"] = True

    # Build inject CASE expressions if needed
    inject_exprs, inject_names = _build_inject_expressions(input_files, all_inject_cols)
    if inject_exprs:
        opts.append("filename=true")

    opt_sql = ", ".join(opts)
    inject_sql = ", " + ", ".join(inject_exprs) if inject_exprs else ""

    if source_columns:
        con.execute(
            f"CREATE OR REPLACE VIEW {RAW_INPUT_SOURCE_VIEW} AS "
            f"SELECT *{inject_sql} FROM read_csv([{paths}], {opt_sql});"
        )
        if trim_whitespace:
            projection = csv_trim_projection(original_columns or source_columns)
        else:
            parts = []
            for raw_name in source_columns:
                value = original_columns.get(raw_name) if original_columns else None
                if value is not None:
                    clean_name, _ = parse_column_value(raw_name, value)
                else:
                    clean_name = raw_name
                if clean_name != raw_name:
                    parts.append(f"{q_ident(raw_name)} AS {q_ident(clean_name)}")
                else:
                    parts.append(q_ident(raw_name))
            projection = ", ".join(parts)
        # Add inject column names to the projection
        inject_projection = ", ".join(q_ident(name) for name in inject_names)
        full_projection = projection
        if inject_projection:
            full_projection = f"{projection}, {inject_projection}"
        if source_file:
            full_projection = f"{full_projection}, filename AS __source_file"
        con.execute(
            f"CREATE OR REPLACE VIEW {RAW_INPUT_VIEW} AS SELECT {full_projection} FROM {RAW_INPUT_SOURCE_VIEW};"
        )
    else:
        extra = ", filename AS __source_file" if source_file else ""
        con.execute(
            f"CREATE OR REPLACE VIEW {RAW_INPUT_VIEW} AS SELECT *{inject_sql}{extra} FROM read_csv([{paths}], {opt_sql});"
        )
    params_used["trim_whitespace"] = bool(trim_whitespace)
    if source_file:
        params_used["source_file"] = True
    if inject_exprs:
        params_used["inject_column"] = {name: dict(vals) for name, vals in all_inject_cols.items()}
    return params_used


def _execute_parquet_read(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
) -> ReadInfo:
    has_inject = any(f.inject_column for f in input_files)
    raw_paths = [f.path for f in input_files]

    if not has_inject:
        if len(raw_paths) == 1:
            con.execute(
                f"CREATE VIEW {RAW_INPUT_VIEW} AS SELECT * FROM read_parquet('{sql_path(raw_paths[0])}');"
            )
        else:
            paths_sql = quote_list(raw_paths)
            con.execute(
                f"CREATE VIEW {RAW_INPUT_VIEW} AS SELECT * FROM read_parquet([{paths_sql}], union_by_name=true);"
            )
        return ReadInfo(source="parquet", params_used={})

    # Build UNION ALL subqueries with inject_column
    all_inject_names: set[str] = set()
    for f in input_files:
        if f.inject_column:
            all_inject_names.update(f.inject_column.keys())

    parts: list[str] = []
    for f in input_files:
        path_sql = sql_path(f.path)
        # Columns injected by this specific source
        local_inject = ", ".join(
            f"'{_sql_escape(v)}' AS {q_ident(k)}" for k, v in (f.inject_column or {}).items()
        )
        # NULL columns for inject columns this source doesn't have
        null_inject = ", ".join(
            f"NULL::VARCHAR AS {q_ident(name)}"
            for name in sorted(all_inject_names)
            if not f.inject_column or name not in f.inject_column
        )
        extra = ", ".join(filter(None, [local_inject, null_inject]))
        if extra:
            parts.append(f"SELECT *, {extra} FROM read_parquet('{path_sql}')")
        else:
            parts.append(f"SELECT * FROM read_parquet('{path_sql}')")

    union_sql = " UNION ALL ".join(parts)
    con.execute(f"CREATE VIEW {RAW_INPUT_VIEW} AS {union_sql};")

    params: dict[str, Any] = {
        "inject_column": {
            name: {
                f.path.name: f.inject_column[name]
                for f in input_files
                if f.inject_column and name in f.inject_column
            }
            for name in sorted(all_inject_names)
        }
    }
    return ReadInfo(source="parquet", params_used=params)


def _validate_read_mode(mode: str) -> str:
    normalized_mode = str(mode or "fallback")
    if normalized_mode not in {"strict", "fallback", "robust"}:
        raise ValueError("clean.read_mode must be one of: strict, fallback, robust")
    return normalized_mode


def _read_failure_message(
    *,
    input_file: Path,
    read_cfg: dict[str, Any],
) -> str:
    return (
        "Failed to read CLEAN CSV input. "
        f"selected_input={input_file} "
        f"read_cfg={json.dumps(read_cfg, ensure_ascii=False, sort_keys=True)}. "
        "Try setting clean.read.columns or clean.read.source, "
        "or adjusting quote/escape/comment/ignore_errors"
    )


def _execute_csv_mode(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
    *,
    source: str,
    logger,
) -> ReadInfo:
    params_used = _execute_csv_read(con, input_files, read_cfg)
    rejected = params_used.get("rejected_rows")
    if isinstance(rejected, int) and rejected > 0:
        logger.warning(
            "CLEAN read [%s]: %d righe scartate da ignore_errors — %s. "
            "Dati potenzialmente incompleti: verifica encoding/struttura del RAW.",
            source,
            rejected,
            params_used.get("reject_reasons"),
        )
    if params_used.get("ignore_errors_strict_readable") is False:
        logger.warning(
            "CLEAN read [%s]: il RAW NON e' leggibile senza ignore_errors — "
            "ignore_errors sta mascherando errori (encoding/struttura). "
            "Dati potenzialmente alterati: correggi la fonte o i parametri di lettura.",
            source,
        )
    logger.debug(
        "read_csv params used: source=%s params=%s",
        source,
        json.dumps(params_used, ensure_ascii=False, sort_keys=True),
    )
    return ReadInfo(source=source, params_used=params_used)


def _force_eager(con: duckdb.DuckDBPyConnection) -> None:
    """Esegue una query sulla view per far scattare gli errori di parsing.

    DuckDB crea la view in modo lazy: un CSV malformato non fallisce al
    ``CREATE VIEW`` ma al primo SELECT. Il profilo deve forzare quel SELECT
    *dentro* il try del fallback strict→robust, altrimenti il retry non parte.
    """
    con.execute(f"SELECT COUNT(*) FROM {RAW_INPUT_VIEW}").fetchone()


_UTF8_BOM = b"\xef\xbb\xbf"


def _is_utf8_encoding(enc: Any) -> bool:
    value = str(enc or "utf-8").strip().lower().replace("_", "-")
    return value in {"utf-8", "utf8"}


def _file_starts_with_utf8_bom(path: Path) -> bool:
    try:
        with path.open("rb") as f:
            return f.read(3) == _UTF8_BOM
    except OSError:
        return False


def _snapshot_raw_views(con: duckdb.DuckDBPyConnection) -> None:
    """Materializza raw_input (e raw_input_source) su temp table, poi view su tabella."""
    con.execute(f"CREATE OR REPLACE TEMP TABLE _tk_raw_snapshot AS SELECT * FROM {RAW_INPUT_VIEW}")
    con.execute(f"CREATE OR REPLACE VIEW {RAW_INPUT_VIEW} AS SELECT * FROM _tk_raw_snapshot")
    try:
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE _tk_raw_source_snapshot AS "
            f"SELECT * FROM {RAW_INPUT_SOURCE_VIEW}"
        )
        con.execute(
            f"CREATE OR REPLACE VIEW {RAW_INPUT_SOURCE_VIEW} AS "
            f"SELECT * FROM _tk_raw_source_snapshot"
        )
    except duckdb.Error:
        pass


def _read_csv_bom_stripped(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
    *,
    mode: str,
    logger,
) -> ReadInfo:
    """Legge CSV UTF-8 con BOM rimuovendolo prima del parser DuckDB.

    DuckDB non riconosce come quote l'apice dopo un BOM (`\\ufeff"nome"`), e non
    supporta `utf-8-sig`: si normalizza in un temp file (stesso nome) e si
    materializza la view prima di cancellarlo.
    """
    with tempfile.TemporaryDirectory(prefix="dcl-csv-bom-") as tmp:
        normalized: list[RawInputFile] = []
        for index, source in enumerate(input_files):
            target_dir = Path(tmp) / str(index)
            target_dir.mkdir()
            target = target_dir / source.path.name
            with source.path.open("rb") as src, target.open("wb") as dst:
                first = src.read(3)
                if first != _UTF8_BOM:
                    dst.write(first)
                shutil.copyfileobj(src, dst)
            normalized.append(RawInputFile(path=target, inject_column=source.inject_column))

        info = _read_csv_relation(
            con,
            normalized,
            read_cfg,
            mode=mode,
            logger=logger,
            eager=True,
        )
        _snapshot_raw_views(con)
        return info


def _read_csv_mixed_encoding(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
    *,
    mode: str,
    logger,
    eager: bool,
) -> ReadInfo:
    """Legge CSV con encoding misto normalizzandoli a UTF-8 in un temp file.

    Il raw originale non viene toccato. La view finale legge una temp table:
    così i file normalizzati possono essere cancellati subito dopo la
    materializzazione, senza dipendere dal ciclo di vita della connessione.
    """
    from toolkit.core.normalize import decode_csv_mixed

    with tempfile.TemporaryDirectory(prefix="dcl-csv-auto-") as tmp:
        normalized: list[RawInputFile] = []
        for index, source in enumerate(input_files):
            text = decode_csv_mixed(source.path.read_bytes())
            # Mantiene il nome originale: il filename= di DuckDB e i warning
            # continuano a puntare al file della fonte.
            target_dir = Path(tmp) / str(index)
            target_dir.mkdir()
            target = target_dir / source.path.name
            target.write_text(text, encoding="utf-8", newline="")
            normalized.append(RawInputFile(path=target, inject_column=source.inject_column))

        normalized_cfg = dict(read_cfg)
        normalized_cfg["encoding"] = "utf-8"
        normalized_cfg.pop("allow_rejected_rows", None)
        info = _read_csv_relation(
            con,
            normalized,
            normalized_cfg,
            mode=mode,
            logger=logger,
            eager=False,
        )

        # Materializza raw_input e l'eventuale raw_input_source su temp table,
        # poi sostituisce le view: i file normalizzati possono sparire.
        _snapshot_raw_views(con)

        if eager:
            _force_eager(con)
        info.params_used["encoding"] = "auto"
        info.params_used["encoding_normalized"] = "utf-8"
        return info


def _read_csv_relation(
    con: duckdb.DuckDBPyConnection,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
    *,
    mode: str,
    logger,
    eager: bool = False,
) -> ReadInfo:
    if mode == "robust":
        info = _execute_csv_mode(
            con,
            input_files,
            robust_preset(read_cfg),
            source="robust",
            logger=logger,
        )
        if eager:
            _force_eager(con)
        return info

    try:
        info = _execute_csv_mode(
            con,
            input_files,
            read_cfg,
            source="strict",
            logger=logger,
        )
        if eager:
            _force_eager(con)
        return info
    except Exception as exc:
        if mode == "strict":
            raise ValueError(
                _read_failure_message(input_file=input_files[0].path, read_cfg=read_cfg)
            ) from exc

        short_msg = f"{type(exc).__name__}: {exc}"
        # Un read fallito lascia la transazione DuckDB in stato aborted: il
        # retry robusto sullo stesso connection fallirebbe con un errore
        # diverso (o con lo stesso). Riporta la connessione a uno stato pulito.
        try:
            con.rollback()
        except Exception:
            pass
        # Capture what the strict config had before robust preset is applied.
        # This determines whether robust had to use workarounds that strict didn't.
        strict_null_padding = read_cfg.get("null_padding", False)
        strict_ignore_errors = read_cfg.get("ignore_errors", False)

        robust_cfg = robust_preset(read_cfg)

        # Check if robust had to enable workarounds that strict didn't need.
        # These flags mask real config problems (e.g. column count mismatch).
        robust_null_padding = robust_cfg.get("null_padding", False)
        robust_ignore_errors = robust_cfg.get("ignore_errors", False)
        workaround_was_needed = (robust_null_padding and not strict_null_padding) or (
            robust_ignore_errors and not strict_ignore_errors
        )

        try:
            result = _execute_csv_mode(
                con,
                input_files,
                robust_cfg,
                source="robust",
                logger=logger,
            )
            if eager:
                _force_eager(con)
            # Log AFTER successful robust execution — never before.
            if workaround_was_needed:
                logger.warning(
                    "strict read failed, robust succeeded but activated "
                    "null_padding=%s/ignore_errors=%s (strict had %s/%s). "
                    "Your clean.read.columns may not match the CSV structure. | input=%s exc=%s",
                    robust_null_padding,
                    robust_ignore_errors,
                    strict_null_padding,
                    strict_ignore_errors,
                    input_files[0].path,
                    short_msg,
                )
            else:
                logger.info(
                    "strict read failed, robust succeeded | input=%s exc=%s",
                    input_files[0].path,
                    short_msg,
                )
            return result
        except Exception as robust_exc:
            raise ValueError(
                _read_failure_message(input_file=input_files[0].path, read_cfg=robust_cfg)
            ) from robust_exc


def read_raw_to_relation(
    con: duckdb.DuckDBPyConnection,
    input_files: Sequence[Path | RawInputFile],
    params: dict[str, Any] | None,
    mode: str,
    logger,
    *,
    bind_raw_input: bool = True,
    eager: bool = False,
) -> ReadInfo:
    if not bind_raw_input:
        # Compose senza RAW (raw.enabled=false): il CLEAN legge i support
        # pubblicati, non c'è `raw_input` da creare.
        return ReadInfo(source="none", params_used={})
    read_cfg = normalize_read_cfg(params)
    if not input_files:
        raise FileNotFoundError(
            "No supported input files found for CLEAN "
            f"(expected one of: {sorted(SUPPORTED_INPUT_EXTS)})."
        )

    # Normalize: convert plain Path to RawInputFile for backward compat
    normalized: list[RawInputFile] = []
    for f in input_files:
        if isinstance(f, RawInputFile):
            normalized.append(f)
        elif isinstance(f, Path):
            normalized.append(RawInputFile(path=f))
        else:
            raise TypeError(f"Expected Path or RawInputFile, got {type(f)}")

    exts = {f.path.suffix.lower() for f in normalized}
    if read_cfg.get("encoding") == "auto" and not exts <= {".csv", ".tsv", ".txt"}:
        raise ValueError(
            f"clean.read.encoding: auto supporta solo file .csv/.tsv/.txt; ricevuti: {sorted(exts)}"
        )

    if exts <= {".parquet"}:
        info = _execute_parquet_read(con, normalized)
        logger.info("read_csv params used: source=parquet params={}")
        return info
    if exts <= {".xlsx", ".xls", ".ods"}:
        result = _execute_excel_read(con, normalized, read_cfg, logger=logger)
        return ReadInfo(source=result["source"], params_used=result["params_used"])

    if read_cfg.get("encoding") == "auto" and exts <= {".csv", ".tsv", ".txt"}:
        return _read_csv_mixed_encoding(
            con,
            normalized,
            read_cfg,
            mode=_validate_read_mode(mode),
            logger=logger,
            eager=eager,
        )

    if (
        exts <= {".csv", ".tsv", ".txt"}
        and _is_utf8_encoding(read_cfg.get("encoding"))
        and any(_file_starts_with_utf8_bom(f.path) for f in normalized)
    ):
        return _read_csv_bom_stripped(
            con,
            normalized,
            read_cfg,
            mode=_validate_read_mode(mode),
            logger=logger,
        )

    normalized_mode = _validate_read_mode(mode)
    if read_cfg.get("all_varchar") is not None and read_cfg.get("columns"):
        logger.warning(
            "clean.read: 'all_varchar' e' impostato insieme a 'columns'. DuckDB usa solo "
            "'columns' (i tipi dichiarati) e ignora 'all_varchar': rimuovi uno dei due."
        )
    return _read_csv_relation(
        con,
        normalized,
        read_cfg,
        mode=normalized_mode,
        logger=logger,
        eager=eager,
    )
