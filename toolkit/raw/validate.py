from __future__ import annotations

from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none
from toolkit.core.metadata import sha256_bytes
from toolkit.core.paths import METADATA, layer_year_dir
from toolkit.core.publication import verify_publication
from toolkit.core.validation import (
    ValidationResult,
    build_validation_summary,
)
from toolkit.profile.raw import load_raw_profile_status, profile_warning_messages

TEXT_EXT = {".csv", ".txt", ".tsv", ".json", ".xml", ".html"}
CSV_EXT = {".csv", ".tsv"}


def _looks_like_text(b: bytes) -> bool:
    # Heuristic: bytes mostly printable or whitespace
    # If there are many null bytes, it's likely binary
    if not b:
        return True
    sample = b[:4096]
    if sample.count(b"\x00") > 0:
        return False
    # count non-printable
    non_printable = 0
    for ch in sample:
        if ch in (9, 10, 13):  # tab, lf, cr
            continue
        if 32 <= ch <= 126:  # basic ASCII printable
            continue
        non_printable += 1
    return (non_printable / max(1, len(sample))) < 0.10


def _starts_with_html(b: bytes) -> bool:
    head = b[:1024].lstrip().lower()
    return head.startswith(b"<!doctype html") or head.startswith(b"<html")


def validate_raw_output(
    out_dir: Path,
    files_written: list[dict],
    *,
    file_digests: dict[str, tuple[str, int]] | None = None,
) -> ValidationResult:
    errors: list[str] = []
    warnings: list[str] = []

    if not files_written:
        errors.append("No files were written in RAW output.")
        return ValidationResult(
            ok=False,
            errors=errors,
            warnings=warnings,
            summary={"files": 0},
        )

    # per-file checks
    for f in files_written:
        fname = f.get("file")
        size = f.get("bytes")
        sha = f.get("sha256")

        if not fname:
            errors.append("A written file entry is missing 'file' name.")
            continue

        fpath = out_dir / fname
        if not fpath.exists():
            errors.append(f"File missing on disk: {fname}")
            continue

        if size is None or size <= 0:
            errors.append(f"Zero/invalid bytes for file: {fname} (bytes={size})")

        if not sha:
            errors.append(f"Missing sha256 for file: {fname}")

        ext = fpath.suffix.lower()

        # read a small sample for content checks
        try:
            content = fpath.read_bytes()
        except Exception as e:
            errors.append(f"Cannot read file {fname}: {e}")
            continue

        actual_sha = sha256_bytes(content)
        if file_digests is not None:
            file_digests[fname] = (actual_sha, len(content))
        if isinstance(size, int) and size > 0 and len(content) != size:
            errors.append(
                f"Bytes mismatch for file: {fname} (declared={size}, actual={len(content)})"
            )
        if sha and actual_sha != sha:
            errors.append(f"sha256 mismatch for file: {fname}")

        if ext in TEXT_EXT:
            if not _looks_like_text(content):
                errors.append(f"Expected text-like file but looks binary: {fname}")

        if ext in CSV_EXT:
            if _starts_with_html(content):
                errors.append(f"CSV file appears to contain HTML (likely error page): {fname}")
            # warnings for tiny / single-line
            if len(content) < 200:
                warnings.append(f"Very small CSV/TSV file (<200B): {fname}")
            if b"\n" not in content:
                warnings.append(f"CSV/TSV file has no newline (single line): {fname}")

    ok = len(errors) == 0
    summary = {
        "files": len(files_written),
        "total_bytes": sum(int(f.get("bytes") or 0) for f in files_written),
    }
    return ValidationResult(ok=ok, errors=errors, warnings=warnings, summary=summary)


def run_raw_validation(
    root: str | None,
    dataset: str,
    year: int,
    logger,
    *,
    layer_dir: Path | None = None,
) -> dict[str, Any]:
    out_dir = (
        Path(layer_dir) if layer_dir is not None else layer_year_dir(root, "raw", dataset, year)
    )
    metadata = read_json_or_none(out_dir / METADATA) or {}
    files = metadata.get("files") or metadata.get("outputs") or []

    file_digests: dict[str, tuple[str, int]] = {}
    result = validate_raw_output(out_dir, files, file_digests=file_digests)
    publication = verify_publication(out_dir, file_digests=file_digests)
    if publication.status == "incoherent":
        result = ValidationResult(
            ok=False,
            errors=[*result.errors, *publication.errors],
            warnings=list(result.warnings),
            summary=result.summary,
            sections=result.sections,
        )

    # Profilo RAW deludente ma run verde: il clean legge con hint ridotti e i
    # controlli a valle (scaffold, NOT NULL inferito, dateformat) si spengono.
    # Il warning lo rende visibile nel gate, non solo dentro l'artefatto.
    profile_state = load_raw_profile_status(out_dir)
    warnings = list(result.warnings)
    for warning in profile_warning_messages(profile_state.get("warnings")):
        if warning not in warnings:
            warnings.append(warning)
    if profile_state["status"] == "failed":
        warnings.append(
            "raw_profile_empty: il profilo RAW non ha prodotto colonne "
            f"({profile_state['file'] or 'file sconosciuto'}) — gli hint per il CLEAN "
            "vengono solo dallo sniff leggero; controlla raw_profile.json"
        )

    hints = metadata.get("profile_hints") or {}
    primary_file = hints.get("file_used") or (files[0].get("file") if files else None)
    enriched_summary = {
        "dataset": dataset,
        "year": year,
        "publication": publication.to_dict(),
        **({"file": primary_file} if primary_file else {}),
        **({"encoding": hints["encoding_suggested"]} if hints.get("encoding_suggested") else {}),
        **({"delim": hints["delim_suggested"]} if hints.get("delim_suggested") else {}),
        "profile_status": profile_state["status"],
        "profile_columns": profile_state["columns"],
        **result.summary,
    }
    result = ValidationResult(
        ok=result.ok,
        errors=result.errors,
        warnings=warnings,
        summary=enriched_summary,
        sections=result.sections,
    )
    parts = [f"ok={result.ok}"]
    if hints.get("encoding_suggested"):
        parts.append(f"enc={hints['encoding_suggested']}")
    if hints.get("delim_suggested"):
        parts.append(f"delim={hints['delim_suggested']}")
    if profile_state["status"] == "failed":
        parts.append("PROFILE EMPTY")
    if files:
        parts.append(f"{len(files)} files")
    if result.errors:
        parts.append(f"{len(result.errors)} err")
    if result.warnings:
        parts.append(f"{len(result.warnings)} warn")
    logger.info("VALIDATE RAW -> %s", " ".join(parts))
    return build_validation_summary(result)
