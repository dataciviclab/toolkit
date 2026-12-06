"""Source resolution utilities.

Estratto da ``toolkit.cli.cmd_run`` per eliminare il ciclo di dipendenza
tra ``cmd_run`` e ``preflight_ops``.
"""

from __future__ import annotations

from typing import Any


def source_applies_to_year(src, year: int) -> bool:
    """``True`` se la fonte è attiva per l'anno richiesto.

    Stessa regola di ``raw/run.py``: una fonte con ``year`` esplicito vale solo
    per quell'anno; senza ``year`` vale per tutti. Serve a preflight e probe,
    che altrimenti sondano anche le fonti di altri anni.
    """
    raw_year = src.get("year") if isinstance(src, dict) else getattr(src, "year", None)
    if raw_year is None or raw_year == "":
        return True
    try:
        return int(raw_year) == year
    except (TypeError, ValueError):
        # Tipo invalido: lo segnala la validazione config, non nascondere la fonte.
        return True


def resolve_source(src, year: int) -> dict[str, Any]:
    """Normalizza una fonte raw.sources in dict con stype, name, args, url.

    Condiviso tra il probe (cmd_run) e preflight check per evitare duplicazione
    del parsing di source config (dict vs oggetto).
    """
    if isinstance(src, dict):
        stype = str(src.get("type", "http_file"))
        args: Any = src.get("args", {})
        name = str(src.get("name", stype))
    else:
        stype = str(getattr(src, "type", "http_file") or "http_file")
        args = getattr(src, "args", None) or {}
        name = str(getattr(src, "name", None) or stype)

    client = src.get("client") if isinstance(src, dict) else getattr(src, "client", None)
    if not client:
        client_keys = ("timeout", "retries", "max_retries", "user_agent", "headers")
        if isinstance(src, dict):
            client = {key: src.get(key) for key in client_keys if src.get(key) is not None}
        else:
            client = {
                key: getattr(src, key) for key in client_keys if getattr(src, key, None) is not None
            }

    raw_url = (args.get("url") if isinstance(args, dict) else getattr(args, "url", "")) or ""
    url = str(raw_url).replace("{year}", str(year))
    if isinstance(args, dict) and "url_suffix_by_year" in args:
        # Stessa risoluzione del run reale (#548): il suffisso per anno fa
        # parte dell'URL scaricato. Riusa _format_args per non duplicare la
        # regola tra preflight/probe e raw.
        from toolkit.raw._fetch_utils import _format_args

        url = str(_format_args(args, year).get("url") or url)
    return {
        "stype": stype,
        "args": args,
        "name": name,
        "client": client,
        "url": url,
    }
