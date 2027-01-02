"""Utility condivise per non persistere o loggare URL firmati."""

from __future__ import annotations

import re
from typing import Any
from urllib.parse import quote, unquote

from lab_connectors.http import redact_exception as _redact_exception
from lab_connectors.http import redact_urls

# DuckDB tronca il SQL negli errori: ``...parquet?X-Goog...`` non ha più
# abbastanza query per ``redact_urls`` (parametro senza ``-Signature``).
_TRUNCATED_SIGNATURE_QUERY_RE = re.compile(
    r"\?(?=[^\s'\"<>)]*(?:x-goog|x-amz|x-ms|signature|googleaccessid))[^\s'\"<>)]*",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"https?://[^\s'\"<>]+|[A-Za-z0-9._~%/:-]+\?[^\s'\"<>]+")
_ENCODED_URL_RE = re.compile(r"(?i)https(?:%25)*%?3A[^\s'\"<>]+")
_HTML_ENTITY_SEP = r"(?:&amp;|&#0*38;|&#x0*26;)"
_QUERY_SPLIT_RE = re.compile(rf"({_HTML_ENTITY_SEP}|&)", re.IGNORECASE)
_PARAM_PAIR = r"[A-Za-z0-9_.\-]+=[^\s&'\"<>]*"
_PARAM_SEP = rf"(?:{_HTML_ENTITY_SEP}|&)"
_PARAM_SEQ_RE = re.compile(
    rf"(?<![A-Za-z0-9_.\-]){_PARAM_PAIR}(?:{_PARAM_SEP}{_PARAM_PAIR})*",
    re.IGNORECASE,
)
_FRAGMENT_RE = re.compile(r"#(?![0-9]+;|x[0-9a-f]+;)", re.IGNORECASE)
_SIGNATURE_PREFIXES = ("x-goog-", "x-amz-", "x-ms-")
_SIGNATURE_KEYS = frozenset({"signature", "sig", "googleaccessid", "x-goog", "x-amz", "x-ms"})


def _is_signature_param(raw_name: str) -> bool:
    name = unquote(raw_name).strip().lower()
    return name.startswith(_SIGNATURE_PREFIXES) or name in _SIGNATURE_KEYS


def _redact_encoded_url_span(span: str) -> str:
    """Redige un URL percent-encoded (anche annidato a più livelli)."""
    cur = span
    layers = 0
    while not re.match(r"(?i)^https?://", cur) and layers < 5:
        nxt = unquote(cur)
        if nxt == cur:
            break
        cur = nxt
        layers += 1
    if layers == 0:
        return span
    redacted = _redact_plain_url(cur)
    if redacted == cur:
        return span
    for _ in range(layers):
        redacted = quote(redacted, safe="")
    return redacted


def _redact_query(raw_query: str) -> str:
    pieces = _QUERY_SPLIT_RE.split(raw_query)
    segments = pieces[0::2]
    separators = pieces[1::2]
    kept: list[tuple[int, str]] = []
    for index, segment in enumerate(segments):
        raw_name, sep_eq, raw_value = segment.partition("=")
        if _is_signature_param(raw_name):
            continue
        if sep_eq:
            raw_value = _redact_encoded_url_spans(raw_value)
            segment = raw_name + sep_eq + raw_value
        kept.append((index, segment))
    if len(kept) == len(segments):
        return raw_query
    if not kept:
        return ""
    out = kept[0][1]
    for (_, _prev), (index, segment) in zip(kept, kept[1:], strict=False):
        out += separators[index - 1] + segment
    return out


def _redact_encoded_url_spans(text: str) -> str:
    return _ENCODED_URL_RE.sub(lambda match: _redact_encoded_url_span(match.group(0)), text)


def _redact_plain_url(url: str) -> str:
    fragment = ""
    frag_match = _FRAGMENT_RE.search(url)
    if frag_match:
        fragment = url[frag_match.start() :]
        url = url[: frag_match.start()]
    head, sep, query = url.partition("?")
    if not sep:
        return url + fragment
    redacted_query = _redact_query(query)
    if redacted_query == query:
        return url + fragment
    if redacted_query:
        return f"{head}?{redacted_query}{fragment}"
    return head + fragment


def _redact_isolated_params(text: str) -> str:
    return _PARAM_SEQ_RE.sub(lambda match: _redact_query(match.group(0)), text)


def redact_signature_text(text: str) -> str:
    """Redige solo i parametri di firma negli URL dentro un testo.

    A differenza di ``redact_text`` non tocca ``key``/``token``/``auth``/
    ``expires`` generici: serve per i payload persistiti, dove a firma spenta
    il contenuto deve restare identico a prima. Copre URL normali, entità
    ``&amp;``/``&#38;``, parametri isolati, URL percent-encoded e parametri
    annidati.
    """
    out = _URL_RE.sub(lambda match: _redact_plain_url(match.group(0)), text)
    out = _redact_encoded_url_spans(out)
    return _redact_isolated_params(out)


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
