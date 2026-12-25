"""Pre-flight check: validate config + probe reachability + preview CSV profile.

Implementazione per la CLI (``toolkit run preflight``).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from toolkit.core.config import ensure_dict, load_config_with_report
from toolkit.core.dataset_loader import validate_config
from toolkit.clean.read_config import resolve_read_overrides
from toolkit.domain.common import iter_selected_years
from toolkit.domain.sql_validation import (
    schema_from_preview,
    validate_sql_dry_run,
    validate_sql_syntax,
)


def _preview_client(client_cfg: Any):
    """Costruisce un HttpClient dal blocco ``client`` della fonte, se presente."""
    if not client_cfg:
        return None
    if not isinstance(client_cfg, dict):
        dump = getattr(client_cfg, "model_dump", None)
        client_cfg = dump() if callable(dump) else dict(client_cfg)

    from lab_connectors.http import HttpClient

    from toolkit.plugins._http_utils import ProxiedHttpClient, force_proxies

    retries = client_cfg.get("retries")
    if retries is None:
        retries = client_cfg.get("max_retries", 2)
    client = HttpClient(
        timeout=client_cfg.get("timeout") or 60,
        max_retries=retries,
        user_agent=client_cfg.get("user_agent"),
    )
    proxies = force_proxies(bool(client_cfg.get("force_proxy")))
    if proxies:
        return ProxiedHttpClient(client, proxies)
    return client


def run_config_check(cfg, config_path: str | Path | None) -> dict[str, Any]:
    """Config-only validation (zero network I/O).

    Delega al validatore canonico ``validate_config``. Anche in auto-detect
    (``config_path=None``) valida il config già caricato in ``cfg`` passando
    dal suo path su disco: stesso report del path esplicito (dataset.yml o
    dataset.yaml).
    """
    if config_path is not None:
        return validate_config(str(config_path))
    base_dir = getattr(cfg, "base_dir", None)
    if base_dir is not None:
        base = Path(base_dir)
        for filename in ("dataset.yml", "dataset.yaml"):
            candidate = base / filename
            if candidate.is_file():
                return validate_config(str(candidate))
        return validate_config(str(base))
    return validate_config(None)


def run_preflight_loaded(
    cfg: Any,
    config_report: dict[str, Any],
    *,
    config_label: str | None = None,
    dataset: str | None = None,
    years_arg: str | None = None,
    sql_check: bool = False,
    sql_only: bool = False,
) -> dict[str, Any]:
    """Esegue il preflight su cfg+ConfigReport già caricati dallo stesso parse."""
    if sql_only:
        sql_check = True

    results: dict[str, Any] = {
        "config": config_label,
        "dataset": cfg.dataset
        if cfg is not None
        else (dataset or config_report.get("slug") or "?"),
        "source_id": cfg.source_id if cfg is not None else None,
        "years": [],
        "config_check": config_report,
        "sources": [],
        "sql_syntax": {},
        "sql_validation": [],
        "status": "passed",
    }
    if cfg is None or not config_report.get("ok", False):
        results["status"] = "failed"
        return results

    clean_cfg = ensure_dict(getattr(cfg, "clean", None) or {})
    read_source, read_overrides = resolve_read_overrides(clean_cfg)
    read_mode = str(clean_cfg.get("read_mode", "fallback"))

    # ── 2. Anni ─────────────────────────────────────────────────────────
    selected_years = iter_selected_years(cfg, year_arg=None, years_arg=years_arg)
    results["years"] = list(selected_years)
    if sql_only:
        # Nessun probe/preview: il loop delle fonti non gira, `years` resta
        # nel report per l'eventuale binding e per i consumer CI.
        selected_years = []

    # ── 3. Per anno, per fonte ──────────────────────────────────────────
    # Riutilizza _resolve_source di cmd_run per normalizzare le fonti
    # (dict vs oggetto) — stesso parsing di _run_probe.
    from toolkit.domain.source_utils import (
        resolve_source as _norm,
        source_applies_to_year as _applies,
    )

    # Cache URL → risultato probe. Se stesso URL per anni diversi,
    # riusa il risultato invece di rifare la chiamata HTTP.
    _probe_cache: dict[str, dict[str, Any]] = {}

    for year in selected_years:
        for src in cfg.raw.sources or []:
            if not _applies(src, year):
                continue
            resolved = _norm(src, year)
            stype = resolved["stype"]
            args = resolved["args"]
            name = resolved["name"]

            entry: dict[str, Any] = {
                "name": name,
                "type": stype,
                "year": year,
                "url": None,
                "reachable": True,
                "status": "skipped",
                "resource_format": None,
                "encoding": None,
                "delim": None,
                "columns": None,
                "col_types": None,
                "read_cfg": {},
                "read_mode": read_mode,
                "read_source": read_source,
                "rows_scanned": None,
                "missingness_top": [],
                "warnings": [],
                "rejected_rows": None,
                "reject_reasons": {},
                "strict_readable": None,
            }

            if stype in ("http_file", "http_post_file"):
                url = resolved["url"]
                entry["url"] = url

                if not url:
                    entry["status"] = "no_url"
                    entry["reachable"] = False
                    results["status"] = "failed"
                    results["sources"].append(entry)
                    continue

                # Se stesso URL già processato per anno precedente, riusa
                if url in _probe_cache:
                    entry.update(_probe_cache[url])
                    entry["name"] = name
                    entry["type"] = stype
                    entry["year"] = year
                    entry["url"] = url
                    entry["status"] = "cached"
                    results["sources"].append(entry)
                    continue

                # preview_url fa probe + sniff + profile in un colpo solo
                from toolkit.profile.preview import preview_url

                source_client = resolved.get("client")
                preview_client = _preview_client(source_client)
                source_headers = (
                    source_client.get("headers") if isinstance(source_client, dict) else None
                )
                try:
                    preview = preview_url(
                        url,
                        client=preview_client,
                        headers=source_headers,
                        read_cfg=read_overrides,
                        read_source=read_source,
                        read_mode=read_mode,
                    )
                finally:
                    if preview_client is not None:
                        preview_client.close()
                entry["reachable"] = preview.reachable
                entry["http_status"] = preview.http_status
                entry["status"] = preview.status
                entry["resource_format"] = preview.resource_format
                entry["encoding"] = preview.encoding_suggested
                entry["delim"] = preview.delim_suggested
                entry["columns"] = preview.columns
                entry["col_types"] = getattr(preview, "col_types", None)
                entry["read_cfg"] = getattr(preview, "read_cfg", {}) or {}
                entry["read_mode"] = getattr(preview, "read_mode", read_mode)
                entry["read_source"] = getattr(preview, "read_source", read_source)
                entry["rows_scanned"] = getattr(preview, "rows_scanned", None)
                entry["missingness_top"] = getattr(preview, "missingness_top", []) or []
                entry["warnings"] = getattr(preview, "warnings", []) or []
                entry["rejected_rows"] = getattr(preview, "rejected_rows", None)
                entry["reject_reasons"] = getattr(preview, "reject_reasons", {}) or {}
                entry["strict_readable"] = getattr(preview, "strict_readable", None)

                # Cache per anni successivi (se URL non ha {year})
                _probe_cache[url] = {
                    k: entry[k]
                    for k in (
                        "reachable",
                        "http_status",
                        "status",
                        "resource_format",
                        "encoding",
                        "delim",
                        "columns",
                        "col_types",
                        "read_cfg",
                        "read_mode",
                        "read_source",
                        "rows_scanned",
                        "missingness_top",
                        "warnings",
                        "rejected_rows",
                        "reject_reasons",
                        "strict_readable",
                    )
                    if k in entry
                }

                if not preview.reachable:
                    results["status"] = "failed"
                elif preview.status == "profile_failed":
                    results["status"] = "failed"

            elif stype == "ckan":
                portal_url = args.get("portal_url", "")
                portal = portal_url.replace("{year}", str(year)) if portal_url else ""
                entry["url"] = portal

                if not portal:
                    entry["status"] = "no_url"
                    entry["reachable"] = False
                    results["status"] = "failed"
                    results["sources"].append(entry)
                    continue

                # Se stesso portal già processato per anno precedente, riusa
                if portal in _probe_cache:
                    entry.update(_probe_cache[portal])
                    entry["name"] = name
                    entry["type"] = stype
                    entry["year"] = year
                    entry["url"] = portal
                    entry["status"] = "cached"
                    results["sources"].append(entry)
                    continue

                from toolkit.scout.http import probe_url_headers

                source_client = resolved.get("client")
                probe_client = (
                    _preview_client(source_client)
                    if isinstance(source_client, dict) and source_client.get("force_proxy")
                    else None
                )
                try:
                    probe = (
                        probe_url_headers(portal, client=probe_client)
                        if probe_client is not None
                        else probe_url_headers(portal)
                    )
                    entry["http_status"] = probe["status_code"]
                    entry["reachable"] = probe["status_code"] < 400
                    entry["status"] = "reachable" if entry["reachable"] else "unreachable"

                    _probe_cache[portal] = {
                        k: entry[k]
                        for k in (
                            "reachable",
                            "http_status",
                            "status",
                        )
                        if k in entry
                    }
                except Exception as exc:
                    entry["reachable"] = False
                    entry["status"] = f"error: {exc}"
                    results["status"] = "failed"
                finally:
                    if probe_client is not None:
                        getattr(probe_client, "close", lambda: None)()

            # local_file, sdmx, sparql → skipped (entry defaults preserved)

            results["sources"].append(entry)

    # ── 4. SQL check (opt-in) ──────────────────────────────────────────
    if sql_check:
        layers = ["clean", "mart"] if cfg.clean.sql else ["mart"]
        results["sql_syntax"] = validate_sql_syntax(cfg, layers=layers)
        if not results["sql_syntax"]["ok"]:
            results["status"] = "failed"

        clean_cfg = ensure_dict(cfg.clean)
        for year in results["years"]:
            schema, schema_source = None, None
            for entry in results["sources"]:
                if entry["year"] != year or not entry.get("columns"):
                    continue
                schema = schema_from_preview(clean_cfg, entry["columns"], entry.get("col_types"))
                if schema:
                    schema_source = entry.get("url") or entry["name"]
                    break
            if not schema:
                continue
            try:
                validate_sql_dry_run(cfg, year=year, layers=layers, dry_run=True, raw_schema=schema)
                ok, error = True, None
            except Exception as exc:
                # Advisory: lo schema della fonte puo' essere parziale (preview
                # su un chunk) o non rappresentare il file completo.
                ok, error = False, str(exc)
            results["sql_validation"].append(
                {"year": year, "schema_source": schema_source, "ok": ok, "error": error}
            )

    return results


def run_preflight(
    config: str | Path | None = None,
    *,
    years_arg: str | None = None,
    sql_check: bool = False,
    sql_only: bool = False,
) -> dict[str, Any]:
    """Pre-flight check per un dataset config.

    1. **Config check**: valida dataset.yml con ``validate_config``.
    2. **Probe + preview**: per ogni anno e ogni fonte remota:
       - ``http_file`` / ``http_post_file`` (CSV) → ``preview_url``
         (reachability + encoding + schema + righe + warning)
       - ``ckan`` → ``probe_url_headers`` (reachability)
       - ``local_file``, ``sdmx``, ``sparql`` → skip (non timeoutano)

       Con ``sql_only=True`` questo passo è saltato del tutto (nessuna
       richiesta HTTP, ``sources`` vuoto) e ``sql_check`` viene implicato:
       un "sql-only" che non controlla il SQL sarebbe un passe-partout
       silenzioso.
    3. **SQL check** (solo con ``sql_check=True``):
       - ``sql_syntax``: parse-only di clean.sql/mart.sql, senza binding.
         E' deterministico anche senza RAW, quindi adatto alla CI/PR. Gli
         errori di sintassi rendono ``status = failed``.
       - ``sql_validation``: binding reale contro lo schema del preview,
         quando disponibile (es. CSV ``http_file``). E' **advisory**: non
         cambia ``status``, perche' lo schema della fonte puo' non essere
         noto in PR (sdmx, script, local_file).

    Returns:
        Report strutturato::

            {
                "config": str,
                "dataset": str,
                "source_id": str | None,
                "years": list[int],
                "config_check": {
                    "ok": bool,
                    "errors": [{"code": str, "message": str, "field": str | None}],
                    "warnings": [{"code": str, "message": str, "field": str | None}],
                    "slug": str,
                    "schema_version": int,
                    "config_path": str | None,
                },
                "sources": [
                    {
                        "name": str,
                        "type": str,
                        "year": int,
                        "url": str | None,
                        "reachable": bool,
                        "status": str,
                        "resource_format": str | None,
                        "encoding": str | None,
                        "delim": str | None,
                        "columns": list[str] | None,
                        "col_types": dict[str, str] | None,
                        "read_cfg": dict[str, Any],
                        "read_mode": str,
                        "read_source": str,
                        "rows_scanned": int | None,
                        "missingness_top": list[dict],
                        "warnings": list[str],
                        "rejected_rows": int | None,
                        "reject_reasons": dict[str, int],
                        "strict_readable": bool | None,
                    },
                    ...
                ],
                "sql_syntax": {"ok": bool, "checked": [...], "errors": [...]},
                "sql_validation": [
                    {"year": int, "schema_source": str, "ok": bool, "error": str | None},
                    ...
                ],
                "status": "passed" | "failed",
            }
    """
    loaded = load_config_with_report(config)
    if loaded.cfg is None and any(
        isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
        for issue in loaded.report.get("errors", [])
    ):
        message = next(
            (
                str(issue.get("message", issue))
                for issue in loaded.report.get("errors", [])
                if isinstance(issue, dict) and issue.get("code") == "parse.config_not_found"
            ),
            "dataset.yml non trovato",
        )
        raise FileNotFoundError(message)
    return run_preflight_loaded(
        loaded.cfg,
        loaded.report,
        config_label=str(config) if config is not None else None,
        dataset=loaded.dataset_name,
        years_arg=years_arg,
        sql_check=sql_check,
        sql_only=sql_only,
    )
