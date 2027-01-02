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
from typing import Any

from lab_connectors.gcs import CLEAN_BUCKET, clean_url

from toolkit.core.support import canonical_external_uri, external_uri_generation
from toolkit.core.template import render_template

ENV_CLEAN_SIGNING = "DCL_CLEAN_SIGNING"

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
    if external_uri_generation(url) is not None:
        raise ValueError(
            "clean signing non supporta URL external con generation esplicita: "
            "rimuovi generation o materializza l'oggetto"
        )
    canonical = canonical_external_uri(url)
    if not canonical.startswith("gs://"):
        return url
    bucket, sep, _ = canonical[5:].partition("/")
    if not sep or bucket != CLEAN_BUCKET:
        return url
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


def signed_template_ctx(ctx: dict[str, Any]) -> dict[str, Any]:
    """Copia il template context firmando solo gli URL CLEAN."""
    if not signing_enabled():
        return ctx
    memo: dict[str, str] = {}
    return {key: _sign_value(value, memo) for key, value in ctx.items()}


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
    execution_ctx = signed_template_ctx(template_ctx)
    if execution_ctx == template_ctx:
        return canonical_sql, canonical_sql
    return canonical_sql, render_template(sql_template, execution_ctx)
