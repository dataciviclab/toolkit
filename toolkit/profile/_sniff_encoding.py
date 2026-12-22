"""Encoding sniffing utilities for CSV profiling."""

from __future__ import annotations

from pathlib import Path

COMMON_ENCODINGS = ["utf-8", "cp1252", "latin-1"]

# Magic bytes for binary file formats supported by the toolkit.
# XLS (OLE2/BIFF): D0 CF (0xD0 0xCF) at byte 0 — unambiguous
# XLSX (ZIP-based): PK (0x50 0x43) at byte 0 — also matches generic ZIP
# XLSM is also ZIP-based with macro flag, treated same as XLSX.
_XLS_MAGIC = b"\xd0\xcf\x11\xe0"
_XLSX_ZIP_MAGIC = b"PK\x03\x04"


def is_binary_file(filepath: Path) -> str | None:
    """Detect binary file format from magic bytes.

    Returns 'xls', 'xlsx', 'ods', 'zip', or None.
    - 'xls': OLE2/BIFF magic — unambiguous legacy Excel format
    - 'xlsx': ZIP magic + .xlsx/.xlsm suffix — ZIP-based Excel format
    - 'ods': ZIP magic + .ods suffix — OpenDocument spreadsheet (letto da clean)
    - 'zip': ZIP magic with other suffix — generic ZIP, not profiled as Excel
    - None: not a binary format we handle specially
    """
    ext = filepath.suffix.lower()
    with filepath.open("rb") as fh:
        header = fh.read(8)
    if header.startswith(_XLS_MAGIC):
        return "xls"
    if header.startswith(_XLSX_ZIP_MAGIC):
        if ext in (".xlsx", ".xlsm"):
            return "xlsx"
        if ext == ".ods":
            return "ods"
        return "zip"
    return None


def _strip_bom(text: str) -> str:
    return text.removeprefix("\ufeff")


def _try_decode(filepath: Path, enc: str) -> str | None:
    try:
        with filepath.open("r", encoding=enc, errors="strict") as f:
            return _strip_bom(f.read(200_000))
    except Exception:
        return None


def sniff_encoding(filepath: Path) -> tuple[str, str]:
    for enc in COMMON_ENCODINGS:
        txt = _try_decode(filepath, enc)
        if txt is not None:
            return enc, txt
    with filepath.open("r", encoding="utf-8", errors="replace") as f:
        return "utf-8", _strip_bom(f.read(200_000))
