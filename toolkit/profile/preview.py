"""Preview remoto di URL CSV/TSV: HEAD → Range GET → sniff → DuckDB profile → infer.

Centralizza la logica che era divisa tra SO (``_fetch_data_preview``,
``_profile_downloaded_csv``) e toolkit (``sniff_source_file``,
``profile_with_read_cfg``).  Una chiamata restituisce tutto quello che serve
a SO per l'enrichment pre-intake.

Usage::

    from toolkit.profile.preview import preview_url

    result = preview_url("https://example.com/dati.csv")
    print(result.columns, result.granularity, result.year_min)
"""

from __future__ import annotations

import logging
import math
import re
import tempfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from lab_connectors.discovery.classify import resolve_preview_kind
from lab_connectors.discovery.infer import infer_granularity
from lab_connectors.http import HttpClient

from toolkit.core.csv_read import merge_read_cfg
from toolkit.profile.raw import profile_with_read_cfg, sniff_source_file
from toolkit.scout.http import fetch_content, probe_url_headers

logger = logging.getLogger("toolkit.profile.preview")

# ── Public result type ────────────────────────────────────────────────────────

PreviewStatus = Literal[
    "success",
    "probe_failed",
    "unsupported_format",
    "download_failed",
    "profile_failed",
]


@dataclass
class PreviewResult:
    """Risultato strutturato di ``preview_url``.

    Solo CSV/TSV per ora — JSON ed Excel hanno casi limite che richiedono
    orchestrazione diversa.
    """

    url: str
    status: PreviewStatus = "success"
    reachable: bool = False
    http_status: int | None = None
    file_size: int | None = None
    resource_format: str | None = None

    # Validatori HTTP della fonte (dalla probe)
    final_url: str | None = None
    etag: str | None = None
    last_modified: str | None = None

    # Sniff
    encoding_suggested: str | None = None
    delim_suggested: str | None = None
    decimal_suggested: str | None = None
    skip_suggested: int = 0

    # Profile
    columns: list[str] | None = None
    col_types: dict[str, str] | None = None
    read_cfg: dict[str, Any] = field(default_factory=dict)
    read_mode: str = "fallback"
    read_source: str = "auto"
    # ``preview_row_count`` è deprecato: è il numero di righe del sample
    # (max 50), non dell'intero chunk. Usa ``sample_rows_count`` o
    # ``rows_scanned``.
    preview_row_count: int | None = None
    sample_rows_count: int | None = None
    rows_scanned: int | None = None
    row_count_estimate: int | None = None
    sampled: bool = False
    missingness_top: list[dict[str, Any]] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    rejected_rows: int | None = None
    reject_reasons: dict[str, int] = field(default_factory=dict)
    strict_readable: bool | None = None
    robust_read_suggested: bool = False
    mapping_suggestions: dict[str, Any] = field(default_factory=dict)

    # Infer
    granularity: str = "non_determinato"
    year_min: int | None = None
    year_max: int | None = None


# ── Year extraction helpers ───────────────────────────────────────────────────

_YEAR_RE = re.compile(r"(?<!\d)(19\d{2}|20[012]\d)(?!\d)")
_YEAR_COLUMN_HINTS = frozenset(
    {"anno", "year", "data", "date", "periodo", "period", "mese", "month"}
)


def _extract_years_from_columns(columns: list[str]) -> tuple[int | None, int | None]:
    """Estrae anni da nomi colonna (es. ``Anno``, ``anno_riferimento``)."""
    vals: set[int] = set()
    for col in columns:
        m = _YEAR_RE.search(col)
        if m:
            vals.add(int(m.group(1)))
    return (min(vals), max(vals)) if vals else (None, None)


def extract_year_values_from_sample(sample: list[dict], columns: list[str]) -> list[int]:
    """Estrae anni da sample rows (valori 1900-2100 in colonne numeriche)."""
    if not sample:
        return []

    def _safe_ints(vals: list) -> list[int]:
        out: list[int] = []
        for v in vals:
            if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
                continue
            try:
                out.append(int(v))
            except (OverflowError, ValueError):
                continue
        return out

    # Strategy 1: colonne con 2+ valori nel range anni
    for col in columns:
        vals = [r.get(col) for r in sample if isinstance(r.get(col), (int, float))]
        if vals:
            y_vals = [v for v in _safe_ints(vals) if 1900 <= v <= 2100]
            if len(y_vals) >= 2:
                return y_vals

    # Strategy 2: colonne con nome hint
    for col in columns:
        if col.lower() in _YEAR_COLUMN_HINTS:
            vals = [r.get(col) for r in sample if isinstance(r.get(col), (int, float))]
            if vals:
                return _safe_ints(vals)

    return []


# ── Orchestrator ──────────────────────────────────────────────────────────────


def preview_url(
    url: str,
    client: HttpClient | None = None,
    *,
    headers: dict[str, str] | None = None,
    known_encoding: str | None = None,
    known_delim: str | None = None,
    known_decimal: str | None = None,
    known_skip: int | None = None,
    read_cfg: dict[str, Any] | None = None,
    read_source: str | None = None,
    read_mode: str | None = None,
) -> PreviewResult:
    """Preview remoto di un URL CSV/TSV.

    Passaggi:
    1. HEAD probe — reachability, content-type, content-length
    2. Risoluzione formato (solo CSV/TSV supportati)
    3. Range GET — download chunk (max 1MB)
    4. Sniff — encoding, delim, decimal, skip (saltabile con ``known_*``)
    5. DuckDB profile — colonne, tipi, mapping, sample rows, missingness, warning
    6. Infer — granularità, anno minimo/massimo

    Args:
        url: URL del file CSV/TSV remoto.
        client: HttpClient opzionale (con circuit breaker).
        headers: Header di config della fonte (``client.headers``), applicati
            sia alla HEAD probe sia al Range GET.
        known_encoding: Se già noto (da inventory), salta sniff encoding.
        known_delim: Se già noto, salta sniff delim.
        known_decimal: Se già noto, salta sniff decimal.
        known_skip: Se già noto, salta sniff skip.
        read_cfg: Override di lettura dal ``clean.read`` del dataset (quote,
            escape, columns, ...). Se assente, la preview usa solo lo sniff.
        read_source: ``auto`` o ``config_only`` come nel clean. Default auto.
        read_mode: ``strict``/``fallback``/``robust`` come nel clean.
            Default fallback.

    Returns:
        ``PreviewResult`` con tutti i campi compilati o stato di errore.
        ``read_cfg`` è la config effettivamente usata per il profilo;
        ``read_mode``/``read_source`` dicono da dove viene.
        ``rows_scanned`` sono le righe del chunk scaricato (max 1 MB),
        ``sample_rows_count`` quelle del sample da 50 righe e
        ``row_count_estimate`` la proiezione a file intero quando il chunk
        è troncato. ``sampled`` dice se il chunk è troncato.
    """
    # ── 1. HEAD probe ────────────────────────────────────────────────────────
    _owns_client = client is None
    client = client or HttpClient(timeout=(5, 10))
    try:
        try:
            probe = probe_url_headers(url, client=client, headers=headers)
        except (RuntimeError, Exception):
            return PreviewResult(url=url, status="probe_failed", reachable=False)

        reachable = probe.get("status_code", 0) < 400
        http_status = probe.get("status_code")
        file_size = _parse_content_length(probe)
        final_url = probe.get("final_url") or url
        etag = probe.get("etag")
        last_modified = probe.get("last_modified")

        # ── 2. Risoluzione formato ───────────────────────────────────────────
        fmt = resolve_preview_kind(
            url,
            content_type=probe.get("content_type"),
            content_disposition=probe.get("content_disposition"),
        )
        if fmt is None or fmt.lower() not in ("csv", "tsv"):
            return PreviewResult(
                url=url,
                status="unsupported_format",
                reachable=reachable,
                http_status=http_status,
                file_size=file_size,
                resource_format=fmt.upper() if fmt else None,
            )

        fmt_lower = fmt.lower()

        # ── 3. Range GET ─────────────────────────────────────────────────────
        try:
            fetched = fetch_content(url, client=client, max_bytes=1024 * 1024, headers=headers)
        except RuntimeError:
            return PreviewResult(
                url=url,
                status="download_failed",
                reachable=reachable,
                http_status=http_status,
                resource_format=fmt.upper(),
            )

        content: bytes = fetched["content"]
        chunk_bytes = len(content)
        # Il chunk può tagliare l'ultimo record a metà (Capita su Consip:
        # una quota apre prima del limite e chiude dopo). Profilare un record
        # troncato fa fallire il reader anche col preset robusto.
        content = _trim_csv_chunk(content)
        # HEAD può fallire (404/403) mentre il Range GET riesce: in quel caso
        # la fonte è raggiungibile e lo status effettivo è quello del GET.
        content_status = fetched.get("status_code")
        if content_status and content_status < 400:
            reachable = True
            http_status = content_status
        final_url = fetched.get("final_url") or final_url
        # Su 206 Content-Range è la dimensione reale del file e batte la HEAD
        # (alcuni server dichiarano Content-Length sbagliati). Su 200 "full"
        # il body è bounded: se la HEAD è più piccola del chunk è inaffidabile.
        range_size = fetched.get("content_length")
        full_download = fetched.get("method") == "full"
        if range_size:
            file_size = range_size
            file_size_was_known = True
        else:
            file_size_was_known = file_size is not None
            if full_download and (not file_size or file_size < len(content)):
                file_size = len(content)
                file_size_was_known = False
            elif not file_size:
                file_size = len(content)
                file_size_was_known = False

        # ── 4. Sniff ─────────────────────────────────────────────────────────
        with tempfile.NamedTemporaryFile(
            suffix=".csv" if fmt_lower == "tsv" else ".csv", delete=False
        ) as tmp:
            tmp.write(content)
            tmp_path = Path(tmp.name)

        try:
            if known_encoding and known_delim:
                # Usa parametri noti dall'inventory — salta sniff
                sniff: dict[str, Any] = {
                    "encoding_suggested": known_encoding,
                    "delim_suggested": known_delim,
                    "decimal_suggested": known_decimal,
                    "skip_suggested": known_skip or 0,
                    "header_line": None,
                    "true_header_line": None,
                    "warnings": [],
                    "is_binary_file": None,
                    "file_used": tmp_path.name,
                }
            else:
                sniff = sniff_source_file(tmp_path)

            enc = sniff.get("encoding_suggested")
            delim = sniff.get("delim_suggested")
            dec = sniff.get("decimal_suggested")
            skip = sniff.get("skip_suggested", 0)
            # known_skip sovrascrive sempre lo sniff, se fornito
            if known_skip is not None:
                skip = known_skip
                # true_header_line e header_line riferiti alla prima riga del
                # file sniffata, non all'header reale dopo lo skip — resettare
                # per evitare header_data_cols_mismatch falso positivo.
                sniff["true_header_line"] = None
                sniff["header_line"] = None

            # ── 5. DuckDB profile ───────────────────────────────────────────
            read_source_used = read_source or "auto"
            read_mode_used = read_mode or "fallback"
            suggested_read_cfg: dict[str, Any] = {}
            if delim:
                suggested_read_cfg["delim"] = delim
            if enc:
                suggested_read_cfg["encoding"] = enc
            if dec:
                suggested_read_cfg["decimal"] = dec
            if skip:
                suggested_read_cfg["skip"] = skip
            suggested_read_cfg.setdefault("header", True)

            if read_cfg is None:
                effective_read_cfg = suggested_read_cfg
            else:
                # Stessa merge del CLEAN: sniff come "suggested", clean.read
                # come override. `config_only` ignora lo sniff.
                effective_read_cfg, _ = merge_read_cfg(
                    source=read_source_used,
                    suggested=suggested_read_cfg,
                    overrides=read_cfg,
                )
            effective_read_cfg = {
                key: value for key, value in effective_read_cfg.items() if value is not None
            }
            read_cfg_used = effective_read_cfg

            try:
                profile = profile_with_read_cfg(
                    tmp_path, sniff, effective_read_cfg, read_mode=read_mode_used
                )
            except Exception as exc:
                logger.warning("DuckDB profile failed for %s: %s", url, exc)
                return PreviewResult(
                    url=url,
                    status="profile_failed",
                    reachable=reachable,
                    http_status=http_status,
                    file_size=file_size,
                    resource_format=fmt.upper(),
                    encoding_suggested=enc,
                    delim_suggested=delim,
                    decimal_suggested=dec,
                    skip_suggested=skip,
                    read_cfg=read_cfg_used,
                    read_mode=read_mode_used,
                    read_source=read_source_used,
                )

            # Alcuni CSV PA (es. consip/amministrazioni) hanno un header che
            # inizia con `#`: il reader di default fallisce, ma con quote/escape
            # espliciti legge. Ritenta solo per diagnosi, non cambia il runtime:
            # il warning dice cosa aggiungere a clean.read.
            profile_warnings = profile.get("warnings") or []
            if (
                read_cfg is None
                and not profile.get("columns_raw")
                and any(str(w).startswith("profile_failed:") for w in profile_warnings)
                and b'"' in content
                and not effective_read_cfg.get("quote")
            ):
                retry_cfg = {**effective_read_cfg, "quote": '"', "escape": '"'}
                retry = profile_with_read_cfg(tmp_path, sniff, retry_cfg, read_mode=read_mode_used)
                if retry.get("columns_raw"):
                    read_cfg_used = retry_cfg
                    retry["warnings"] = list(retry.get("warnings") or []) + [
                        "profile_retry_quote: profiled with quote='\"' escape='\"' "
                        "after the default read failed; add quote/escape to clean.read "
                        "to read the same file"
                    ]
                    profile = retry

            columns_raw = profile.get("columns_raw", [])
            duckdb_types = profile.get("duckdb_types", [])
            sample_rows = profile.get("sample_rows", [])

            col_types = dict(zip(columns_raw, duckdb_types)) if columns_raw else {}
            sample_rows_count = len(sample_rows) if sample_rows else None
            # Alias deprecato: storicamente era il conteggio del sample.
            preview_row_count = sample_rows_count
            rows_scanned = profile.get("row_count")
            missingness_top = profile.get("missingness_top") or []
            warnings = profile.get("warnings") or []
            rejected_rows = profile.get("rejected_rows")
            reject_reasons = profile.get("reject_reasons") or {}
            strict_readable = profile.get("ignore_errors_strict_readable")
            # `profile_with_read_cfg` non solleva: ritorna colonne vuote e un
            # warning `profile_failed`. Non spacciarlo per success.
            status: PreviewStatus = "success"
            if not columns_raw and any(str(w).startswith("profile_failed:") for w in warnings):
                status = "profile_failed"
            mapping_suggestions = profile.get("mapping_suggestions", {})
            robust_read_suggested = profile.get("robust_read_suggested", False)

            # Chunk troncato: Content-Length noto e maggiore del chunk, oppure
            # dimensione ignota e chunk pari alla soglia preview.
            truncated = (file_size is not None and file_size > chunk_bytes) or (
                not file_size_was_known and chunk_bytes >= 1024 * 1024
            )
            if rows_scanned is None:
                row_count_estimate = None
            elif truncated and file_size_was_known and file_size and chunk_bytes:
                row_count_estimate = round(rows_scanned * file_size / chunk_bytes)
            else:
                row_count_estimate = rows_scanned if not truncated else None

            # ── 6. Infer ─────────────────────────────────────────────────────
            combined = (
                " ".join(c.lower().replace("_", " ") for c in columns_raw) if columns_raw else ""
            )
            granularity = infer_granularity(combined)

            year_min = profile.get("year_min")
            year_max = profile.get("year_max")

            # Fallback: nomi colonna e sample rows (per CSV senza tipi DATE)
            if year_min is None and year_max is None:
                year_min, year_max = _extract_years_from_columns(columns_raw)

                if year_min is None and sample_rows:
                    year_vals = extract_year_values_from_sample(sample_rows, columns_raw)
                    if year_vals:
                        year_min = min(year_vals)
                        year_max = max(year_vals)

        finally:
            tmp_path.unlink(missing_ok=True)

        return PreviewResult(
            url=url,
            status=status,
            reachable=reachable,
            http_status=http_status,
            file_size=file_size,
            resource_format=fmt.upper(),
            final_url=final_url,
            etag=etag,
            last_modified=last_modified,
            encoding_suggested=enc,
            delim_suggested=delim,
            decimal_suggested=dec,
            skip_suggested=skip,
            columns=columns_raw,
            col_types=col_types,
            read_cfg=read_cfg_used,
            read_mode=read_mode_used,
            read_source=read_source_used,
            preview_row_count=preview_row_count,
            sample_rows_count=sample_rows_count,
            rows_scanned=rows_scanned,
            row_count_estimate=row_count_estimate,
            sampled=truncated,
            missingness_top=missingness_top,
            warnings=warnings,
            rejected_rows=rejected_rows,
            reject_reasons=reject_reasons,
            strict_readable=strict_readable,
            robust_read_suggested=robust_read_suggested,
            mapping_suggestions=mapping_suggestions,
            granularity=granularity,
            year_min=year_min,
            year_max=year_max,
        )

    finally:
        if _owns_client:
            client.close()


def _trim_csv_chunk(content: bytes) -> bytes:
    """Taglia il chunk all'ultimo newline fuori da un campo quotato.

    Il Range GET può fermarsi a metà record. DuckDB, anche con
    ``ignore_errors``, non sempre recupera un record con quote non chiusa
    (visto su Consip ``gareasp``): meglio profilare solo record completi.
    Se non ci sono newline, lascia il contenuto com'è.
    """
    if not content:
        return content
    in_quotes = False
    last_newline = -1
    i = 0
    while i < len(content):
        byte = content[i]
        if byte == 0x22:  # '"'
            if in_quotes and i + 1 < len(content) and content[i + 1] == 0x22:
                i += 2
                continue
            in_quotes = not in_quotes
        elif byte == 0x0A and not in_quotes:
            last_newline = i
        i += 1
    if last_newline < 0:
        return content
    return content[: last_newline + 1]


def _parse_content_length(probe: dict) -> int | None:
    """Estrai Content-Length dal probe result."""
    raw = probe.get("content_length")
    if raw:
        try:
            return int(raw)
        except (ValueError, TypeError):
            pass
    return None
