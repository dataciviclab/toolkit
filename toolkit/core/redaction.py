"""Utility condivise per non persistere o loggare URL firmati."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from lab_connectors.http import redact_exception as _redact_exception
from lab_connectors.http import redact_urls

# DuckDB tronca il SQL negli errori: ``...parquet?X-Goog...`` non ha più
# abbastanza query per ``redact_urls`` (parametro senza ``-Signature``).
_TRUNCATED_SIGNATURE_QUERY_RE = re.compile(
    r"\?(?=[^\s'\"<>)]*(?:x-goog|x-amz|x-ms|signature|googleaccessid))[^\s'\"<>)]*",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"https?://[^\s'\"<>]+|[A-Za-z0-9._~%/:-]+\?[^\s'\"<>]+")
_SIGNATURE_PREFIXES = ("x-goog-", "x-amz-", "x-ms-")
_SIGNATURE_KEYS = frozenset({"signature", "sig", "googleaccessid", "x-goog", "x-amz", "x-ms"})


def _redact_signature_url(url: str) -> str:
    """Rimuove solo i parametri di firma da un URL, lasciando gli altri."""
    try:
        parts = urlsplit(url)
    except ValueError:
        return url
    if not parts.query:
        return url
    pairs = parse_qsl(parts.query, keep_blank_values=True)
    if not pairs:
        low_query = parts.query.lower()
        if any(token in low_query for token in ("x-goog", "x-amz", "x-ms", "signature")):
            return urlunsplit((parts.scheme, parts.netloc, parts.path, "", parts.fragment))
        return url
    kept: list[tuple[str, str]] = []
    redacted = False
    for key, value in pairs:
        low = key.lower()
        if low.startswith(_SIGNATURE_PREFIXES) or low in _SIGNATURE_KEYS:
            redacted = True
            continue
        kept.append((key, value))
    if not redacted:
        return url
    query = urlencode(kept, doseq=True)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, query, parts.fragment))


def redact_signature_text(text: str) -> str:
    """Redige solo i parametri di firma negli URL dentro un testo.

    A differenza di ``redact_text`` non tocca ``key``/``token``/``auth``/
    ``expires`` generici: serve per i payload persistiti, dove a firma spenta
    il contenuto deve restare identico a prima.
    """
    return _URL_RE.sub(lambda match: _redact_signature_url(match.group(0)), text)


def redact_signature_payload(value: Any) -> Any:
    """Copia ricorsivamente un payload redigendo solo i parametri di firma."""
    if isinstance(value, str):
        return redact_signature_text(value)
    if isinstance(value, dict):
        return {
            redact_signature_payload(key): redact_signature_payload(item)
            for key, item in value.items()
        }
    if isinstance(value, tuple):
        return tuple(redact_signature_payload(item) for item in value)
    if isinstance(value, list):
        return [redact_signature_payload(item) for item in value]
    return value


def redact_text(text: str) -> str:
    """Redige URL firmati, inclusi i troncamenti degli errori DuckDB."""
    return _TRUNCATED_SIGNATURE_QUERY_RE.sub("", redact_urls(text))


def _scrub_exception(exc: BaseException) -> BaseException:
    raw = str(exc)
    safe = redact_text(raw)
    if safe != raw:
        try:
            exc.args = (safe,)
        except Exception:
            return RuntimeError(safe)
    for attr in ("__cause__", "__context__"):
        child = getattr(exc, attr, None)
        if isinstance(child, BaseException):
            _scrub_exception(child)
    return exc


def redact_exception[E: BaseException](exc: E) -> E:
    """Redige l'eccezione e ripulisce anche i troncamenti DuckDB."""
    safe = _redact_exception(exc)
    return _scrub_exception(safe)  # type: ignore[return-value]


def safe_error_text(exc: BaseException) -> str:
    """Messaggio d'errore senza parametri di firma/credenziali negli URL."""
    return redact_text(str(exc).strip() or type(exc).__name__)


__all__ = [
    "redact_exception",
    "redact_signature_payload",
    "redact_signature_text",
    "redact_text",
    "redact_urls",
    "safe_error_text",
]
