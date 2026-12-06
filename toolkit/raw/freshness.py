"""Fingerprint delle fonti RAW: non rifetchare ciò che non è cambiato.

Due decisioni distinte, entrambe registrate in ``metadata.json`` del layer raw
sotto ``fingerprints`` (una voce per nome source):

- **prima del fetch** (``raw.sources[].freshness: probe``, opt-in): chiede i
  validatori della fonte con una HEAD (``ETag`` / ``Last-Modified`` /
  ``Content-Length``) e salta il download se coincidono con quelli del run
  precedente. Solo per i tipi con una HEAD interrogabile (oggi ``http_file``):
  per gli altri il fingerprint resta assente e il run è full.
- **dopo il fetch** (sempre attivo): se i byte scaricati sono identici al run
  precedente il file non viene riscritto. Con ``output_policy: versioned``
  ogni run identico smetteva di produrre ``file_1.csv``, ``file_2.csv``, …

Il riuso richiede che i file del run precedente siano ancora su disco: su un
checkout fresco non c'è stato e il run scarica (corretto, solo più lento).
È la stessa proprietà della baseline di ``raw.sources[].incremental``: lo
stato vive nel data plane, non nel config.

Fuori scope: le fonti ``incremental`` (il loro payload è un delta, non lo
snapshot della fonte) e le run con ``sample_bytes`` (i byte sono un campione).
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from lab_connectors.http.probe import PROBE_TIMEOUT

from toolkit.core.source_types import supports_probe
from toolkit.scout.http import probe_url_headers

DEFAULT_USER_AGENT = "dataciviclab-toolkit/0.1"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def probe_fingerprint(
    stype: str,
    client: dict | None,
    formatted_args: dict,
    *,
    timeout: int = PROBE_TIMEOUT,
) -> dict[str, Any] | None:
    """Validatori HTTP della fonte, o ``None`` se non interrogabile.

    Best-effort: un errore di rete, un 403 o un tipo senza HEAD valgono
    "non lo so" e il run scarica. Non solleva: la probe non deve mai
    trasformare un run che funziona in un run fallito.
    """
    if not supports_probe(stype):
        return None
    url = formatted_args.get("url")
    if not url:
        return None

    client = client or {}
    try:
        info = probe_url_headers(
            str(url),
            timeout=int(client.get("timeout") or timeout),
            user_agent=str(client.get("user_agent") or DEFAULT_USER_AGENT),
            headers=client.get("headers"),
        )
    except Exception:  # noqa: BLE001 — probe best-effort, il fetch resta la verità
        return None

    if info.get("status_code") != 200:
        return None

    return {
        "url": str(url),
        "final_url": info.get("final_url"),
        "status_code": info.get("status_code"),
        "content_length": info.get("content_length"),
        "etag": info.get("etag"),
        "last_modified": info.get("last_modified"),
    }


def fingerprints_match(previous: dict | None, current: dict | None) -> bool:
    """True solo se i due fingerprint dicono con certezza "stesso contenuto".

    Regole, dalla più forte alla più debole:

    1. entrambi con ``ETag`` → confronto ETag (``W/`` incluso: è opaco);
    2. entrambi con ``Last-Modified`` → date uguali e, se presenti su
       entrambi, ``Content-Length`` uguali;
    3. altrimenti **False**: senza validatori non si indovina, si scarica.

    Limite noto: ``Last-Modified`` ha granularità di un secondo; una modifica
    dello stesso byte-size nello stesso secondo non è distinguibile. Per le
    fonti che lo espongono l'``ETag`` è la via forte.
    """
    if not previous or not current:
        return False

    prev_etag = previous.get("etag")
    curr_etag = current.get("etag")
    if prev_etag and curr_etag:
        return prev_etag == curr_etag

    prev_lm = previous.get("last_modified")
    curr_lm = current.get("last_modified")
    if not (prev_lm and curr_lm) or prev_lm != curr_lm:
        return False

    prev_len = previous.get("content_length")
    curr_len = current.get("content_length")
    if prev_len is not None and curr_len is not None:
        return prev_len == curr_len
    return True


def source_state(fingerprints: dict | None, name: str) -> dict[str, Any] | None:
    """Voce ``fingerprints.<name>`` (mappa già estratta dal metadata)."""
    if not isinstance(fingerprints, dict):
        return None
    entry = fingerprints.get(name)
    return entry if isinstance(entry, dict) else None


def source_hash(
    *,
    stype: str,
    args: dict[str, Any],
    extractor: dict | None,
    client: dict | None,
    output_policy: str,
) -> str:
    """Impronta della **config della fonte**, non del dataset.yml intero.

    Il riuso è valido solo se a produrre quel file sarebbe stata la stessa
    cosa: tipo, args (con ``{year}`` già risolto), extractor effettivo, client
    e politica di output. Un cambio di `clean.sql` o l'aggiunta di una tabella
    mart non c'entra nulla con il raw e non deve invalidare lo stato; al
    contrario abilitare ``freshness`` non cambia il file e non deve produrne
    una copia nuova.
    """
    canonical = json.dumps(
        {
            "type": stype,
            "args": args,
            "extractor": extractor,
            "client": client or {},
            "output_policy": output_policy,
        },
        sort_keys=True,
        ensure_ascii=False,
        default=str,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def reusable_files(state: dict[str, Any] | None, out_dir: Path) -> list[dict[str, Any]] | None:
    """File del run precedente riusabili, o ``None`` se manca anche uno solo.

    Un riuso parziale non esiste: il raw è un insieme coerente, se un file è
    stato cancellato si riscarica tutto.
    """
    files = (state or {}).get("files")
    if not isinstance(files, list) or not files:
        return None
    reusable: list[dict[str, Any]] = []
    for entry in files:
        if not isinstance(entry, dict):
            return None
        rel = entry.get("file")
        if not rel or not (out_dir / str(rel)).is_file():
            return None
        reusable.append(dict(entry))
    return reusable


def build_state(
    *,
    status: str,
    basis: str | None,
    origin: str | None,
    content_sha256: str | None,
    content_bytes: int | None,
    files: list[dict[str, Any]],
    probe: dict[str, Any] | None,
    source_hash: str,
) -> dict[str, Any]:
    """Voce ``fingerprints.<name>`` di questo run.

    ``status``: ``unchanged`` (file riusato dal run precedente) o ``fetched``.
    ``basis``: ``probe`` (skip prima del download), ``content`` (byte
    identici, scritta saltata) o ``None``.

    ``source_hash`` fa parte del fingerprint: un cambio degli args, del
    ``filename`` o dell'extractor invalida lo stato e forza il fetch,
    altrimenti il riuso userebbe file prodotti da una config diversa.
    """
    return {
        "status": status,
        "basis": basis,
        "origin": origin,
        "content_sha256": content_sha256,
        "content_bytes": content_bytes,
        "files": files,
        "probe": probe,
        "source_hash": source_hash,
        "checked_at": _now_iso(),
    }


__all__ = [
    "build_state",
    "fingerprints_match",
    "probe_fingerprint",
    "reusable_files",
    "source_hash",
    "source_state",
]
