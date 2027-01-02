"""Firma URL per supporti ``external`` CLEAN e rendering SQL sicuro.

La firma è opt-in esplicito con ``DCL_CLEAN_SIGNING=on`` (default ``off``) e
usa ``DCL_GCS_SIGNER`` tramite ``lab_connectors.gcs.clean_url``. Solo gli URL
del bucket CLEAN vengono firmati; MART, GitHub raw e altre fonti restano
invariati.

Il signing avviene solo al confine di esecuzione/richiesta: il SQL persistito,
i metadata e i run record ricevono sempre gli URL canonici/publici.
"""

from __future__ import annotations

import os
import re
from typing import Any

from lab_connectors.gcs import CLEAN_BUCKET, clean_url

from toolkit.core.support import canonical_external_uri, external_uri_generation
from toolkit.core.template import render_template

ENV_CLEAN_SIGNING = "DCL_CLEAN_SIGNING"
_CLEAN_URL_IN_SQL_RE = re.compile(r"(?:https?://|gs://)[^\s'\"<>)]+")
_SIGNATURE_QUERY_RE = re.compile(
    r"[?&](?:x-(?:goog|amz|ms)-[a-z0-9-]+|signature|sig|googleaccessid)=",
    re.IGNORECASE,
)

_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"", "0", "false", "no", "off"})


def signing_enabled() -> bool:
    """True solo se ``DCL_CLEAN_SIGNING`` è esplicitamente attivo.

    Default spento. Un valore non riconosciuto fallisce subito invece di
    spegnere la firma in silenzio.
    """
    raw = (os.environ.get(ENV_CLEAN_SIGNING) or "off").strip().lower()
    if raw in _FALSE_VALUES:
        return False
    if raw in _TRUE_VALUES:
        return True
    raise ValueError(
        f"{ENV_CLEAN_SIGNING} non valido: {raw!r} (valori ammessi: on/off, true/false, 1/0)"
    )


def sign_clean_url(url: str, *, method: str = "GET") -> str:
    """Firma un URL CLEAN se il signing è attivo; lascia invariato il resto.

    Accetta sia URL ``https://storage.googleapis.com/...`` sia ``gs://...``
    (anche già firmati): la firma parte sempre dall'URI canonico
    ``gs://bucket/key``. Se il signing è attivo ma il signer manca,
    ``clean_url`` solleva un errore esplicito invece di ripiegare sul pubblico.
    """
    if not signing_enabled():
        return url
    canonical = canonical_external_uri(url)
    if not canonical.startswith("gs://"):
        return url
    bucket, sep, _ = canonical[5:].partition("/")
    if not sep or bucket != CLEAN_BUCKET:
        return url
    if external_uri_generation(url) is not None:
        raise ValueError(
            "clean signing non supporta URL external CLEAN con generation esplicita: "
            "rimuovi generation dall'URL"
        )
    return clean_url(canonical, method=method)


def _sign_value(value: Any, memo: dict[str, str]) -> Any:
    if isinstance(value, str):
        if value not in memo:
            memo[value] = sign_clean_url(value)
        return memo[value]
    if isinstance(value, list):
        return [_sign_value(item, memo) for item in value]
    if isinstance(value, tuple):
        return tuple(_sign_value(item, memo) for item in value)
    if isinstance(value, dict):
        return {key: _sign_value(item, memo) for key, item in value.items()}
    return value


def signed_template_ctx(ctx: dict[str, Any], *, keys: set[str] | None = None) -> dict[str, Any]:
    """Copia il template context firmando solo gli URL CLEAN.

    Con ``keys`` limita la firma ai soli placeholder referenziati dal SQL:
    evita di generare URL firmati per valori che il template non usa.
    """
    if not signing_enabled():
        return ctx
    memo: dict[str, str] = {}
    if keys is None:
        return {key: _sign_value(value, memo) for key, value in ctx.items()}
    out = dict(ctx)
    for key in keys:
        if key in out:
            out[key] = _sign_value(ctx[key], memo)
    return out


def _resolve_year_placeholders(value: Any, year: str) -> Any:
    """Sostituisce ``{year}`` nei valori del contesto prima di firmare.

    Per un support external multi-anno ``{support.X.path}`` resta il template
    ``{year}`` (vedi config-schema): la firma va calcolata sull'URL dell'anno
    del run, non su ``%7Byear%7D``.
    """
    if isinstance(value, str):
        return value.replace("{year}", year) if "{year}" in value else value
    if isinstance(value, list):
        return [_resolve_year_placeholders(item, year) for item in value]
    if isinstance(value, tuple):
        return tuple(_resolve_year_placeholders(item, year) for item in value)
    if isinstance(value, dict):
        return {key: _resolve_year_placeholders(item, year) for key, item in value.items()}
    return value


def render_sql_pair(sql_template: str, template_ctx: dict[str, Any]) -> tuple[str, str]:
    """Ritorna ``(sql_persistito, sql_eseguito)``.

    Il primo contiene gli URL canonici (va in ``_run/*_rendered.sql`` e nei
    report); il secondo, solo se il signing è attivo e il contesto contiene
    almeno un URL CLEAN, contiene gli URL firmati e va passato a DuckDB.
    Quando il signing è spento i due SQL sono identici.
    """
    canonical_sql = render_template(sql_template, template_ctx)
    if not signing_enabled():
        return canonical_sql, canonical_sql
    used_keys = {key for key in template_ctx if "{" + key + "}" in sql_template}
    execution_sql = canonical_sql
    if used_keys:
        execution_ctx = template_ctx
        if "year" in template_ctx:
            year = str(template_ctx["year"])
            execution_ctx = {
                key: _resolve_year_placeholders(value, year) for key, value in template_ctx.items()
            }
        signed_ctx = signed_template_ctx(execution_ctx, keys=used_keys)
        if signed_ctx != execution_ctx:
            execution_sql = render_template(sql_template, signed_ctx)
    _reject_unsigned_clean_urls(execution_sql)
    return canonical_sql, execution_sql


def _reject_unsigned_clean_urls(sql: str) -> None:
    """A firma attiva nessun URL CLEAN non firmato deve essere eseguito."""
    for match in _CLEAN_URL_IN_SQL_RE.finditer(sql):
        url = match.group(0)
        canonical = canonical_external_uri(url)
        if not canonical.startswith(f"gs://{CLEAN_BUCKET}/"):
            continue
        if _SIGNATURE_QUERY_RE.search(url):
            continue
        raise ValueError(
            "URL CLEAN non firmato nell'SQL da eseguire: "
            f"{canonical}. Attiva il signing per i support external o usa MART."
        )
