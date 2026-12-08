from __future__ import annotations

import fnmatch
import json
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    import pandas as pd


from toolkit.core.constants import RAW_INPUT_VIEW, RAW_INPUT_DF_VIEW
from toolkit.core.input_file import RawInputFile


SHEET_NAME_COLUMN = "__sheet_name"

SheetSelector = str | int | list[str | int]


def _normalize_excel_sheet_name(value: Any) -> SheetSelector:
    """Normalize ``sheet_name`` config to int, string, or list of them.

    - ``None`` / stringa vuota → primo foglio (0)
    - ``int`` → indice
    - ``str`` → nome esatto, oppure glob case-insensitive (``*``, ``?``, ``[...]``)
    - ``list`` → più fogli da concatenare (ogni voce può essere un glob)
    """
    if value is None:
        return 0
    if isinstance(value, bool):
        raise ValueError("clean.read.sheet_name must be a string, integer, list, or null")
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return 0
        return text
    if isinstance(value, list):
        if not value:
            raise ValueError("clean.read.sheet_name: la lista di fogli è vuota")
        items: list[str | int] = []
        for item in value:
            if isinstance(item, bool) or not isinstance(item, (str, int)):
                raise ValueError("clean.read.sheet_name: la lista deve contenere stringhe o interi")
            if isinstance(item, str):
                text = item.strip()
                if not text:
                    raise ValueError("clean.read.sheet_name: foglio vuoto nella lista")
                items.append(text)
            else:
                items.append(item)
        return items
    raise ValueError("clean.read.sheet_name must be a string, integer, list, or null")


def _match_sheet_names(pattern: str, sheet_names: list[str]) -> list[str]:
    """Fogli che corrispondono a *pattern* (esatto, poi case-insensitive/glob)."""
    if pattern in sheet_names:
        return [pattern]
    low = pattern.lower()
    if any(ch in low for ch in "*?["):
        return [name for name in sheet_names if fnmatch.fnmatchcase(name.lower(), low)]
    return [name for name in sheet_names if name.lower() == low]


def _resolve_sheet_selector(
    selector: SheetSelector,
    sheet_names: list[str],
) -> tuple[list[str], bool]:
    """Risolve il selettore nei nomi reali dei fogli.

    Returns:
        ``(sheets, is_list)``: nomi dei fogli da leggere, e se vanno concatenati
        aggiungendo ``__sheet_name``.
    """
    available = ", ".join(sheet_names) or "(nessun foglio)"

    def one(item: str | int) -> list[str]:
        if isinstance(item, int):
            if item < 0 or item >= len(sheet_names):
                raise ValueError(
                    f"clean.read.sheet_name: indice {item} fuori range (fogli: {len(sheet_names)})"
                )
            return [sheet_names[item]]
        matches = _match_sheet_names(item, sheet_names)
        if not matches:
            raise ValueError(
                f"clean.read.sheet_name={item!r}: nessun foglio corrisponde. "
                f"Disponibili: {available}"
            )
        return matches

    if isinstance(selector, list):
        out: list[str] = []
        for item in selector:
            matches = one(item)
            is_glob = isinstance(item, str) and any(ch in item for ch in "*?[")
            if len(matches) > 1 and not is_glob:
                raise ValueError(
                    f"clean.read.sheet_name={item!r}: match ambiguo {matches}. "
                    f"Usa un glob o il nome esatto."
                )
            out.extend(matches)
        unique: list[str] = []
        for name in out:
            if name not in unique:
                unique.append(name)
        return unique, True

    matches = one(selector)
    if len(matches) != 1:
        raise ValueError(
            f"clean.read.sheet_name={selector!r} matcha {len(matches)} fogli "
            f"{matches}: serve un match unico. Disponibili: {available}"
        )
    return matches, False


def _trim_excel_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Strip whitespace from all string values in a DataFrame."""
    return df.apply(
        lambda column: column.map(lambda value: value.strip() if isinstance(value, str) else value)
    )


def _normalize_mixed_excel_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of ``df`` with mixed number+string object columns stringified.

    DuckDB's pandas converter infers a numeric type from the dominant values
    of an object column and hard-fails on stray strings (e.g. the
    "Applied filters" footer row emitted by the Terna Download Center xlsx
    export). Stringifying mixed columns keeps registration total; SQL
    consumers cast with the toolkit macros (cast_int/cast_double).
    Pure: the input frame is never mutated (copy-on-write).
    """
    import numbers

    import pandas as pd

    result: pd.DataFrame | None = None
    for col in df.columns:
        series = df[col]
        if series.dtype != object:
            continue
        has_str = False
        has_num = False
        for value in series:
            if value is None or (isinstance(value, float) and pd.isna(value)):
                continue
            if isinstance(value, str):
                has_str = True
            elif isinstance(value, numbers.Number):
                has_num = True
        if has_str and has_num:
            if result is None:
                result = df.copy()
            result[col] = series.map(
                lambda value: (
                    None
                    if value is None or (isinstance(value, float) and pd.isna(value))
                    else (value if isinstance(value, str) else str(value))
                )
            )
    return df if result is None else result


def _postprocess_excel_frame(
    df: pd.DataFrame,
    read_cfg: dict[str, Any],
    input_file: Path,
    sheet: str,
) -> pd.DataFrame:
    """Applica ``columns`` / ``header`` / ``trim_whitespace`` a un foglio già letto."""
    header = bool(read_cfg.get("header", True))
    columns = read_cfg.get("columns")

    if columns:
        from toolkit.core.sql_utils import parse_column_value

        # Supporta formato compatto "clean_name:DUCKDB_TYPE" come nel path CSV
        resolved_names: list[str] = []
        for raw_name, value in columns.items():
            clean_name, _ = parse_column_value(raw_name, value)
            resolved_names.append(clean_name)
        if len(resolved_names) != len(df.columns):
            raise ValueError(
                "Excel input columns mismatch. "
                f"Configured={len(resolved_names)} detected={len(df.columns)} "
                f"file={input_file} sheet={sheet!r}"
            )
        df.columns = resolved_names
    elif not header:
        df.columns = [f"col{i}" for i in range(len(df.columns))]

    if read_cfg.get("trim_whitespace", True):
        df = _trim_excel_dataframe(df)
    return df


def _load_excel_frame(
    input_file: Path,
    read_cfg: dict[str, Any],
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Load one Excel file into a DataFrame, con selezione singola o multipla dei fogli.

    ``sheet_name`` può essere un indice, un nome esatto, un glob
    case-insensitive (match unico) o una lista: con la lista i fogli vengono
    concatenati e la view espone ``__sheet_name``.
    """
    import pandas as pd

    header = bool(read_cfg.get("header", True))
    skip = int(read_cfg["skip"]) if read_cfg.get("skip") is not None else 0
    keep_default_na = bool(read_cfg.get("keep_default_na", True))
    selector = _normalize_excel_sheet_name(read_cfg.get("sheet_name"))

    ext = input_file.suffix.lower()
    # Literal richiesto dagli overload pandas (engine non è str generico)
    if ext == ".xls":
        engine: Literal["xlrd", "openpyxl", "odf"] = "xlrd"
    elif ext == ".ods":
        engine = "odf"
    else:
        engine = "openpyxl"
    try:
        workbook = pd.ExcelFile(input_file, engine=engine)
    except ImportError as e:
        if engine == "odf":
            raise ImportError(
                "Lettura .ods richiede odfpy. Installa le dipendenze pandas: "
                "pip install 'dataciviclab-toolkit[pandas]' "
                "(include odfpy>=1.4)."
            ) from e
        raise

    try:
        sheet_names = [str(name) for name in workbook.sheet_names]
        sheets, is_list = _resolve_sheet_selector(selector, sheet_names)
        frames: list[pd.DataFrame] = []
        for sheet in sheets:
            df = pd.read_excel(
                workbook,
                sheet_name=sheet,
                header=0 if header else None,
                skiprows=skip,
                dtype=object,
                keep_default_na=keep_default_na,
            )
            df = _postprocess_excel_frame(df, read_cfg, input_file, sheet)
            if is_list:
                df[SHEET_NAME_COLUMN] = sheet
            frames.append(df)
    finally:
        workbook.close()

    combined = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
    return combined, {
        "sheet_name": selector,
        "sheets": sheets,
        "concat_sheets": is_list,
        "keep_default_na": keep_default_na,
        "header": header,
        "skip": skip,
        "trim_whitespace": bool(read_cfg.get("trim_whitespace", True)),
        "columns": dict(read_cfg["columns"]) if read_cfg.get("columns") else None,
    }


def _execute_excel_read(
    con,
    input_files: list[RawInputFile],
    read_cfg: dict[str, Any],
    *,
    logger,
) -> dict[str, Any]:
    """Execute Excel read: load each file, concatenate, register as DuckDB view ``raw_input``."""
    import pandas as pd

    frames: list[pd.DataFrame] = []
    params_used: dict[str, Any] | None = None
    source_file = bool(read_cfg.get("source_file", False))
    inject_used: dict[str, dict[str, str]] = {}

    for input_file in input_files:
        frame, frame_params = _load_excel_frame(input_file.path, read_cfg)
        if source_file:
            frame["__source_file"] = input_file.path.name
        if input_file.inject_column:
            for col_name, col_value in input_file.inject_column.items():
                frame[col_name] = col_value
                inject_used.setdefault(col_name, {})[input_file.path.name] = col_value
        frames.append(frame)
        if params_used is None:
            params_used = frame_params

    combined = pd.concat(frames, ignore_index=True) if len(frames) > 1 else frames[0]
    combined = _normalize_mixed_excel_columns(combined)
    con.register(RAW_INPUT_DF_VIEW, combined)
    con.execute(f"CREATE OR REPLACE VIEW {RAW_INPUT_VIEW} AS SELECT * FROM {RAW_INPUT_DF_VIEW};")

    used = dict(params_used or {})
    if used.get("columns") is None:
        used.pop("columns", None)
    if source_file:
        used["source_file"] = True
    if inject_used:
        used["inject_column"] = inject_used
    suffixes = {f.path.suffix.lower() for f in input_files if f.path.suffix}
    if suffixes <= {".ods"}:
        source_label = "ods"
    elif suffixes & {".xlsx", ".xls"} and suffixes & {".ods"}:
        source_label = "excel+ods"
    else:
        source_label = "excel"
    logger.info(
        "read_excel params used: source=%s params=%s",
        source_label,
        json.dumps(used, ensure_ascii=False, sort_keys=True),
    )
    return {"source": source_label, "params_used": used}
