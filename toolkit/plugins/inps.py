"""Source ``inps``: API Osservatori Statistici INPS (POST JSON).

Il backend è SAS: le risposte sono JSON con struttura nested
``values[] → rows[]/columns[] → measures[]``. Il plugin:

- esegue una lista di query dichiarate in un file JSON (o inline);
- supporta più osservatori, filtri per anno e colonne costanti per query;
- appiattisce la risposta in righe tabellari;
- scrive un unico CSV con l'unione delle colonne.

La semantica di errore è esplicita: gli errori transitori (5xx, 429,
connessione, JSON troncato) vengono ritentati; ``on_error`` decide se un
fallimento definitivo interrompe il run (``fail``) o salta la query
(``skip``).
"""

from __future__ import annotations

import copy
import csv
import gzip
import io
import json
import logging
from pathlib import Path
from typing import Any

from lab_connectors.http import HttpClient

from toolkit.core.exceptions import DownloadError

logger = logging.getLogger(__name__)

API_BASE = "https://servizi2.inps.it/servizi/osservatoristatistici/api"
USER_AGENT = "Mozilla/5.0 (X11; Linux x86_64) DataCivicLab/1.0"
DEFAULT_RETRIES = 3
BACKOFF_SECONDS = 2.0
DEFAULT_TIMEOUT = 120


class InpsSource:
    """Client + orchestratore delle query INPS."""

    def __init__(
        self,
        timeout: int = DEFAULT_TIMEOUT,
        retries: int = DEFAULT_RETRIES,
        user_agent: str | None = None,
    ):
        self.timeout = timeout
        self.retries = max(1, int(retries))
        self.user_agent = user_agent or USER_AGENT

    # ------------------------------------------------------------------
    # HTTP
    # ------------------------------------------------------------------

    def _post_once(self, url: str, data: bytes, timeout: int) -> tuple[str, object]:
        """Una POST. Ritorna ("ok", dict) o ("transient"|"fatal", messaggio)."""
        client = HttpClient(timeout=timeout, max_retries=1, user_agent=self.user_agent)
        result = client.post(
            url,
            data=data,
            headers={"Content-Type": "application/json"},
        )
        response = result.response
        if response is None:
            return (
                "transient",
                f"Connessione interrotta ({type(result.err).__name__}): {result.err}",
            )

        status = response.status_code
        if status >= 400:
            # 429 è un 4xx ma transitorio: è il rate-limit del backend.
            esito = "transient" if status >= 500 or status == 429 else "fatal"
            return esito, f"HTTP {status}: {getattr(response, 'reason', '')}"

        raw = response.content
        try:
            raw = gzip.decompress(raw)
        except Exception:
            pass
        try:
            return "ok", json.loads(raw.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            return (
                "transient",
                f"JSON non valido ({len(raw)} bytes): {exc}. Probabile response troncata.",
            )

    def api_post(self, endpoint: str, payload: dict) -> dict:
        url = f"{API_BASE}/{endpoint}/"
        data = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        messaggio = ""
        for tentativo in range(1, self.retries + 1):
            esito, valore = self._post_once(url, data, self.timeout)
            if esito == "ok":
                assert isinstance(valore, dict)
                return valore
            messaggio = str(valore)
            if esito == "fatal":
                break
            if tentativo < self.retries:
                logger.warning(
                    "INPS: tentativo %s/%s fallito (%s), riprovo tra %ss",
                    tentativo,
                    self.retries,
                    messaggio,
                    BACKOFF_SECONDS * tentativo,
                )
                import time

                time.sleep(BACKOFF_SECONDS * tentativo)
        raise DownloadError(f"INPS {endpoint} fallita: {messaggio}")

    # ------------------------------------------------------------------
    # Flatten
    # ------------------------------------------------------------------

    @staticmethod
    def flatten_nested(data: dict) -> list[dict]:
        """Appiattisce ``values[] → rows/columns → measures`` in righe."""
        rows: list[dict] = []

        def walk_node(node: dict, prefix: dict) -> None:
            direct_measures = node.get("measures", [])
            if direct_measures and not node.get("columns"):
                leaf = dict(prefix)
                for measure in direct_measures:
                    leaf[measure["label"]] = measure.get("value", "")
                rows.append(leaf)
            for col_group in node.get("columns", []):
                col_dim = col_group.get("col_id", "")
                for col_item in col_group.get("values", []):
                    leaf = {**prefix, col_dim: col_item.get("value", "")}
                    for measure in col_item.get("measures", []):
                        leaf[measure["label"]] = measure.get("value", "")
                    if any(m.get("label") for m in col_item.get("measures", [])):
                        rows.append(leaf)
            for row_group in node.get("rows", []):
                row_dim = row_group.get("row_id", "")
                for row_item in row_group.get("values", []):
                    walk_node(row_item, {**prefix, row_dim: row_item.get("value", "")})

        for year_val in data.get("values", []):
            walk_node(year_val, {"anno": year_val.get("value", "")})
        return rows

    # ------------------------------------------------------------------
    # Fetch
    # ------------------------------------------------------------------

    @staticmethod
    def _substitute(value: Any, mapping: dict[str, str]) -> Any:
        if isinstance(value, str):
            for key, repl in mapping.items():
                value = value.replace(key, repl)
            return value
        if isinstance(value, list):
            return [InpsSource._substitute(item, mapping) for item in value]
        if isinstance(value, dict):
            return {k: InpsSource._substitute(v, mapping) for k, v in value.items()}
        return value

    def _resolve_queries(self, spec: dict) -> list[dict]:
        queries = spec.get("queries")
        if queries is None and spec.get("queries_file"):
            base_dir = Path(spec.get("_base_dir") or ".").resolve()
            path = (base_dir / str(spec["queries_file"])).resolve()
            try:
                queries = json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError as exc:
                raise DownloadError(f"INPS queries_file non trovato: {path}") from exc
            except json.JSONDecodeError as exc:
                raise DownloadError(f"INPS queries_file non valido ({path}): {exc}") from exc
        if not isinstance(queries, list) or not queries:
            raise DownloadError("INPS: serve una lista non vuota in 'queries' o 'queries_file'")
        return queries

    def _years_from_structure(self, observatory_id: str, field: str) -> list[str]:
        """Anni disponibili per un campo, da ``getStrutturaOsservatorio``.

        Serve ai dataset che filtrano per una dimensione temporale i cui valori
        cambiano nel tempo (es. ``annodec``): una lista statica invecchierebbe.
        """
        data = self.api_post(
            "getStrutturaOsservatorio",
            {"id_osservatorio": str(observatory_id), "language": ""},
        )
        for campo in (data.get("definition") or {}).get("fields") or []:
            if campo.get("id") == field:
                return [str(value) for value in campo.get("distinctValues") or []]
        raise DownloadError(
            f"INPS: campo {field!r} non trovato nella struttura dell'osservatorio {observatory_id}"
        )

    def fetch(self, spec: dict) -> tuple[bytes, str]:
        queries = self._resolve_queries(spec)
        on_error = str(spec.get("on_error") or "fail").lower()
        if on_error not in {"fail", "skip"}:
            raise ValueError("inps: on_error deve essere 'fail' o 'skip'")

        all_rows: list[dict] = []
        executed = 0
        for entry in queries:
            if not isinstance(entry, dict):
                raise DownloadError("INPS: ogni query deve essere un oggetto JSON")
            name = str(entry.get("name") or "").strip()
            payload = entry.get("payload")
            if not name or not isinstance(payload, dict):
                raise DownloadError("INPS: ogni query richiede 'name' e 'payload'")

            obs = str(entry.get("observatory_id") or "")
            years = entry.get("years")
            years_from = entry.get("years_from_structure")
            if years_from:
                years = self._years_from_structure(
                    str(years_from.get("observatory_id") or obs),
                    str(years_from.get("field")),
                )
            if years is None:
                years = [None]
            year_filter = entry.get("year_filter")
            extra = {"dimensione": name}
            extra.update(entry.get("extra") or {})

            for year in years:
                payload_year = copy.deepcopy(payload)
                mapping = {"{obs}": obs, "{anno}": str(year)}
                payload_year = self._substitute(payload_year, mapping)
                if obs and not payload_year.get("id_osservatorio"):
                    payload_year["id_osservatorio"] = obs
                if year is not None and year_filter:
                    selections = payload_year.setdefault("selections", {})
                    filters = [
                        f
                        for f in selections.get("filters", [])
                        if f.get("id") != year_filter.get("id")
                    ]
                    filters.append(
                        {
                            "id": year_filter.get("id"),
                            "label": year_filter.get("label") or year_filter.get("id"),
                            "values": [str(year)],
                        }
                    )
                    selections["filters"] = filters

                label = f"{name} {year}" if year is not None else name
                try:
                    data = self.api_post("getDatiOsservatorio", payload_year)
                except DownloadError as exc:
                    if on_error == "fail":
                        raise
                    logger.warning("INPS: salto %s: %s", label, exc)
                    continue
                if "error" in data or data.get("errorCode"):
                    message = data.get("error") or data.get("message") or "errore API"
                    if on_error == "fail":
                        raise DownloadError(f"INPS {label}: {message}")
                    logger.warning("INPS: salto %s: %s", label, message)
                    continue

                flat = self.flatten_nested(data)
                for row in flat:
                    row.update(extra)
                all_rows.extend(flat)
                executed += 1
                logger.info("INPS: %s -> %d righe", label, len(flat))

        if not all_rows:
            raise DownloadError("INPS: nessuna riga estratta")
        if executed == 0:
            raise DownloadError("INPS: nessuna query eseguita")

        fieldnames: list[str] = []
        seen: set[str] = set()
        for row in all_rows:
            for key in row:
                if key not in seen:
                    fieldnames.append(key)
                    seen.add(key)

        buffer = io.StringIO()
        writer = csv.DictWriter(buffer, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(all_rows)
        return buffer.getvalue().encode("utf-8"), f"{executed}_queries_inps.csv"
