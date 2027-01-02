"""Utility condivise per non persistere o loggare URL firmati."""

from __future__ import annotations

import re

from lab_connectors.http import redact_exception as _redact_exception
from lab_connectors.http import redact_urls

# DuckDB tronca il SQL negli errori: ``...parquet?X-Goog...`` non ha più
# abbastanza query per ``redact_urls`` (parametro senza ``-Signature``).
_TRUNCATED_SIGNATURE_QUERY_RE = re.compile(
    r"\?(?=[^\s'\"<>)]*(?:x-goog|x-amz|signature|googleaccessid))[^\s'\"<>)]*",
    re.IGNORECASE,
)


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


__all__ = ["redact_exception", "redact_text", "redact_urls", "safe_error_text"]
