from __future__ import annotations

import csv
import io
import logging
import re
import zipfile
from typing import Any
from urllib.parse import parse_qs, urlparse, urlunparse

from lab_connectors.http import HttpClient

from toolkit.core.exceptions import DownloadError
from toolkit.plugins._http_utils import force_proxies, merge_headers, truncate_at_line

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# CKAN detection constants + pure helpers (shared with toolkit.scout.http)
# ---------------------------------------------------------------------------

# HTML signatures for CKAN detection
CKAN_SIGNATURES = (
    b"data-view-embed",  # embedded data view
    b"/api/3/action",  # CKAN API reference
    b"ckan-",  # CSS class prefix
    b'"package_id"',  # JSON package reference
    b'generator" content="CKAN',  # HTML meta generator tag
    b"powered by CKAN",  # footer text
    b'data-module="dataset',  # CKAN dataset module
)


def detect_ckan_in_html(html_bytes: bytes) -> bool:
    """Rileva se HTML contiene firme CKAN."""
    return any(sig in html_bytes for sig in CKAN_SIGNATURES)


def extract_ckan_dataset_id(url: str, html_text: str = "") -> str | None:
    """Estrae dataset ID CKAN da URL o HTML.

    Ordine: UUID in query param → UUID/slug in path → API reference in HTML.
    """
    # UUID in query param ?id=...
    match = re.search(r"[?&]id=([a-f0-9-]{36,})", url, re.IGNORECASE)
    if match:
        return match.group(1)
    # UUID o slug in path /dataset/...
    match = re.search(r"/dataset/([^/?#]+)", url, re.IGNORECASE)
    if match:
        return match.group(1)
    # Da HTML: /api/3/action/package_show?id=...
    if html_text:
        api_match = re.search(r'["\']?(/api/3/action/package_show\?id=[^"\'<>\s]+)', html_text)
        if api_match:
            qs = api_match.group(1).split("?", 1)[-1]
            parsed = parse_qs(qs)
            if "id" in parsed:
                return parsed["id"][0]
    return None


def ckan_portal_base(url: str) -> str:
    """Estrae il base path del portale CKAN da un URL qualsiasi.

    Normalizza URL nella forma:
      - ``https://portale.it/opendata/dataset/slug`` → ``https://portale.it/opendata``
      - ``https://portale.it/opendata/api/3/action/package_show?id=...`` → ``https://portale.it/opendata``
      - ``https://portale.it/dataset/slug`` → ``https://portale.it``
      - ``https://dati.gov.it/opendata`` → ``https://dati.gov.it/opendata``

    Returns:
        URL base del portale (schema + netloc + path), senza trailing slash.
    """
    parsed = urlparse(url)
    root = f"{parsed.scheme}://{parsed.netloc}"
    path = parsed.path.rstrip("/")

    # Toglie /dataset/{slug} o /dataset/...  (es. /opendata/dataset/foo → /opendata)
    ds_match = re.search(r"^(.*?)/dataset/", path)
    if ds_match:
        path = ds_match.group(1).rstrip("/")
        return f"{root}{path}" if path else root

    # Toglie /api/3/action/package_show (es. /opendata/api/3/action/package_show → /opendata)
    api_match = re.search(r"^(.*?)/api/3/action/package_show/?$", path)
    if api_match:
        path = api_match.group(1).rstrip("/")
        return f"{root}{path}" if path else root

    # Toglie /api/3/action (es. /opendata/api/3/action → /opendata)
    api_match = re.search(r"^(.*?)/api/3/action/?$", path)
    if api_match:
        path = api_match.group(1).rstrip("/")
        return f"{root}{path}" if path else root

    # Toglie /api/3 o /api
    api_match = re.search(r"^(.*?)/api(/[123])?/?$", path)
    if api_match:
        path = api_match.group(1).rstrip("/")
        return f"{root}{path}" if path else root

    # Nessun pattern CKAN riconosciuto — usa il path così com'è
    return f"{root}{path}" if path else root


# Backward compat alias
_ckan_portal_base = ckan_portal_base


def _normalize_datastore_search_url(portal_url: str) -> str:
    base = portal_url.rstrip("/")
    if base.endswith("/api/3/action"):
        return f"{base}/datastore_search"
    if base.endswith("/api/3"):
        return f"{base}/action/datastore_search"
    return f"{base}/api/3/action/datastore_search"


def _normalize_resource_show_url(portal_url: str) -> str:
    base = portal_url.rstrip("/")
    if base.endswith("/api/3/action"):
        return f"{base}/resource_show"
    if base.endswith("/api/3"):
        return f"{base}/action/resource_show"
    return f"{base}/api/3/action/resource_show"


def _normalize_package_show_url(portal_url: str) -> str:
    base = portal_url.rstrip("/")
    if base.endswith("/api/3/action"):
        return f"{base}/package_show"
    if base.endswith("/api/3"):
        return f"{base}/action/package_show"
    return f"{base}/api/3/action/package_show"


def _force_https(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme == "http":
        return urlunparse(parsed._replace(scheme="https"))
    return url


class CkanSource:
    """Resolve a CKAN resource via resource_show, then download its current URL."""

    def __init__(
        self,
        timeout: int = 60,
        retries: int = 2,
        user_agent: str | None = None,
        headers: dict[str, str] | None = None,
        force_proxy: bool = False,
    ):
        self.timeout = timeout
        self.retries = retries
        self.user_agent = user_agent or "dataciviclab-toolkit/0.1"
        self.headers = dict(headers or {})
        self.force_proxy = bool(force_proxy)
        self._client = HttpClient(
            timeout=timeout,
            max_retries=retries,
            user_agent=self.user_agent,
        )

    def _get_json(self, url: str, params: dict[str, Any]) -> dict:
        kwargs: dict[str, Any] = {
            "params": params,
            "headers": merge_headers(self.headers),
        }
        proxies = force_proxies(self.force_proxy)
        if proxies:
            kwargs["proxies"] = proxies
        result = self._client.get(url, **kwargs)
        if result.is_ok and result.response is not None:
            response = result.response
            if response.status_code != 200:
                raise DownloadError(f"HTTP {response.status_code} for {response.url}")
            data = response.json()
            if not data.get("success"):
                raise DownloadError(f"CKAN API failed for {response.url}")
            return data
        err = result.err
        raise DownloadError(str(err) if err else f"Failed to fetch CKAN metadata from {url}")

    def _download_bytes(self, url: str, sample_bytes: int | None = None) -> bytes:
        range_headers = None
        if sample_bytes is not None:
            range_headers = {"Range": f"bytes=0-{sample_bytes - 1}"}
        kwargs: dict[str, Any] = {"headers": merge_headers(self.headers, range_headers)}
        proxies = force_proxies(self.force_proxy)
        if proxies:
            kwargs["proxies"] = proxies
        result = self._client.get(url, **kwargs)
        if result.is_ok and result.response is not None:
            response = result.response
            if response.status_code not in (200, 206):
                raise DownloadError(f"HTTP {response.status_code} for {url}")
            content = response.content
            if sample_bytes is not None:
                content = truncate_at_line(content, sample_bytes)
            return content
        err = result.err
        raise DownloadError(str(err) if err else f"Failed to fetch {url}")

    def _datastore_search(self, resource_id: str, api_base: str, page_size: int = 32000) -> bytes:
        """Fetch ALL rows from a CKAN DataStore resource, paginating if needed.

        CKAN DataStore default limit is 100 rows; API max is 32000.
        Questa funzione pagina automaticamente fino a esaurimento records.
        """
        url = _normalize_datastore_search_url(api_base)
        all_records: list[dict] = []
        fields: list[str] = []
        total: int | None = None
        offset = 0
        limit = min(page_size, 32000)

        while True:
            params: dict[str, str | int] = {
                "id": resource_id,
                "limit": limit,
                "offset": offset,
            }
            payload = self._get_json(url, params)
            result = payload.get("result", {})
            records = result.get("records") or []
            if not records and total is None:
                raise DownloadError(
                    f"CKAN datastore_search for resource {resource_id} returned no records"
                )

            # Capture field list from first response
            if not fields:
                fields = [f["id"] for f in result.get("fields") or []]
                if not fields and records:
                    fields = list(records[0].keys())

            all_records.extend(records)

            # Stop when we have all records
            if total is None:
                total = result.get("total") or len(records)
            if len(all_records) >= total:
                break

            # No-progress guard: server may cap at fewer records than limit
            if not records:
                break

            # Advance by actual records returned, not by requested limit
            # (alcuni portali CKAN ignorano limit=32000 e restituiscono
            #  il loro default, es. 100. Offset su limit salterebbe dati
            #  o causerebbe loop infinito.)
            offset += len(records)

        if not all_records:
            raise DownloadError(
                f"CKAN datastore_search for resource {resource_id} returned no records"
            )

        buffer = io.StringIO(newline="")
        writer = csv.DictWriter(buffer, fieldnames=fields)
        writer.writeheader()
        # NOTE: CSV format does not distinguish None from empty string.
        # row.get(k) returns None for missing keys; csv.DictWriter emits '' for None.
        # If semantic distinction matters, a different format (JSONL) is needed.
        for row in all_records:
            writer.writerow({k: row.get(k) for k in fields})
        return buffer.getvalue().encode("utf-8")

    def _select_resource_from_package(
        self,
        result: dict,
        resource_id: str | None,
        resource_name: str | None = None,
    ) -> list[dict]:
        resources = result.get("resources") or []
        if not resources:
            raise DownloadError("CKAN package_show returned no resources")

        with_url = [item for item in resources if item.get("url")]
        if not with_url:
            raise DownloadError("CKAN package_show returned resources without URL")

        if resource_id:
            for item in with_url:
                if str(item.get("id")) == str(resource_id):
                    return [item]
            raise DownloadError(
                f"CKAN package_show did not contain requested resource_id={resource_id}"
            )

        if resource_name:
            wanted = str(resource_name).strip().lower()
            for item in with_url:
                candidate = str(item.get("name") or "").strip().lower()
                if candidate == wanted:
                    return [item]
            for item in with_url:
                candidate = str(item.get("name") or "").strip().lower()
                if wanted in candidate:
                    return [item]
            raise DownloadError(
                f"CKAN package_show did not contain requested resource_name={resource_name}"
            )

        def _score(item: dict) -> tuple[int, str]:
            fmt = str(item.get("format") or "").lower()
            url = str(item.get("url") or "").lower()
            if "csv" in fmt or ".csv" in url:
                rank = 0
            elif "zip" in fmt or ".zip" in url:
                rank = 1
            elif "xlsx" in fmt or ".xlsx" in url or "xls" in fmt or ".xls" in url:
                rank = 2
            elif "json" in fmt or ".json" in url:
                rank = 3
            elif "xml" in fmt or ".xml" in url:
                rank = 4
            else:
                rank = 9
            return rank, str(item.get("name") or "")

        return sorted(with_url, key=_score)

    def _resource_is_datastore_active(self, resource: dict) -> bool:
        return str(resource.get("datastore_active") or "").lower() == "true"

    def _try_resource(
        self,
        resource: dict,
        prefer_datastore: bool,
        portal_url: str,
        api_base: str,
        sample_bytes: int | None = None,
    ) -> tuple[bytes, str] | None:
        """Try to fetch a single resource. Returns (bytes, url) or None if all attempts fail."""
        resource_id = str(resource.get("id") or "")
        if prefer_datastore and self._resource_is_datastore_active(resource):
            try:
                return self._datastore_search(resource_id, portal_url), api_base
            except DownloadError:
                pass
        resolved_url = _force_https(str(resource["url"]))
        try:
            return self._download_bytes(resolved_url, sample_bytes=sample_bytes), resolved_url
        except DownloadError:
            pass
        return None

    @staticmethod
    def _is_csv_resource(resource: dict) -> bool:
        """True if the resource is tabular CSV data (including CSV inside ZIP).

        Uses the CKAN ``format`` field rather than URL extension, because
        portals like ANAC tag JSON/TTL bundles as "JSON"/"TTL" even when
        the download URL ends with ``.zip``.

        Excludes metadata/log resources (e.g. ``*logCsv*`` on ANAC) that
        happen to have format=CSV but are not actual data tables.
        """
        fmt = str(resource.get("format") or "").lower()
        if fmt not in ("csv", "zip", "text/csv"):
            return False
        name_lower = str(resource.get("name") or "").lower()
        # Exclude manifest/log resources that happen to have format=CSV
        # but are not actual data tables. ANAC example: ``cig-2025_csv_logCsv``.
        if "logcsv" in name_lower:
            return False
        return True

    @staticmethod
    def _extract_csv_from_zip(data: bytes) -> bytes:
        """Extract first CSV from a ZIP archive. Returns the CSV content as bytes."""
        zf = zipfile.ZipFile(io.BytesIO(data))
        csv_members = [n for n in zf.namelist() if n.endswith(".csv")]
        if not csv_members:
            raise DownloadError("ZIP archive contains no CSV file")
        return zf.read(csv_members[0])

    def fetch_all(
        self,
        portal_url: str,
        dataset_id: str,
        *,
        prefer_datastore: bool = True,
        sample_bytes: int | None = None,
        split: bool = False,
    ) -> tuple[bytes, str]:
        """Fetch ALL CSV/ZIP resources from a CKAN dataset.

        Con ``split=True`` restituisce uno ZIP con un CSV per risorsa, ordinati
        per ``last_modified`` e prefissati da un contatore a tre cifre
        (``000-...csv``, ``001-...csv``): il nome file diventa così l'ordine
        cronologico della risorsa, utile per la sostituzione per chiave nei
        dataset che pubblicano un full + delta mensili. Tre cifre, non due:
        i delta mensili superano il centinaio di risorse e l'ordinamento
        lessicografico di ``100-`` finirebbe prima di ``11-``.

        Senza ``split`` mantiene il comportamento storico: un unico CSV
        concatenato.

        Returns (payload_bytes, url_sintetica).
        """
        api_url = _normalize_package_show_url(portal_url)
        metadata = self._get_json(api_url, {"id": dataset_id})
        result = metadata.get("result") or {}
        resources = result.get("resources") or []
        if not resources:
            raise DownloadError(f"CKAN package_show returned no resources for dataset {dataset_id}")

        csv_resources = [r for r in resources if self._is_csv_resource(r)]
        if not csv_resources:
            raise DownloadError(
                f"No CSV/ZIP resources found in dataset {dataset_id} "
                f"(available formats: {set(r.get('format', '?').upper() for r in resources)})"
            )

        if split:
            ordered = sorted(
                csv_resources,
                key=lambda r: (str(r.get("last_modified") or ""), str(r.get("name") or "")),
            )
            buffer = io.BytesIO()
            written = 0
            full_ok = False
            skipped: list[str] = []
            with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                for index, resource in enumerate(ordered):
                    label = str(resource.get("name") or resource.get("id") or f"resource_{index}")
                    outcome = self._try_resource(
                        resource, prefer_datastore, portal_url, api_url, sample_bytes=sample_bytes
                    )
                    if outcome is None:
                        skipped.append(f"{label} (download fallito)")
                        continue
                    raw, _url = outcome
                    if raw[:2] == b"PK":
                        try:
                            raw = self._extract_csv_from_zip(raw)
                        except DownloadError:
                            skipped.append(f"{label} (ZIP senza CSV)")
                            continue
                    member = str(resource.get("name") or f"resource_{written}").strip()
                    if not member.lower().endswith(".csv"):
                        member = f"{member}.csv"
                    zf.writestr(f"{written:03d}-{member}", raw)
                    written += 1
                    if index == 0:
                        full_ok = True
            if not written:
                raise DownloadError(f"Failed to download any resource from dataset {dataset_id}")
            # La prima risorsa in ordine cronologico e' il full, le altre sono
            # delta: senza il full il dataset si ridurrebbe ai soli delta, che
            # contengono solo novita'. Meglio fallire che pubblicare un parziale
            # silenzioso (lo ZIP non lo direbbe a nessuno).
            if not full_ok:
                raise DownloadError(
                    f"Risorsa piu' vecchia (il full) non scaricata per dataset {dataset_id}: "
                    f"lo ZIP conterrebbe solo i delta. Risorse saltate: {skipped}"
                )
            if skipped:
                logger.warning(
                    "split_resources: %d risorsa/e saltata/e per dataset %s (lo ZIP e' "
                    "incompleto, ma il full c'e'): %s",
                    len(skipped),
                    dataset_id,
                    "; ".join(skipped),
                )
            return buffer.getvalue(), f"{dataset_id}_split.zip"

        all_chunks = self._download_csv_resources(
            portal_url,
            dataset_id,
            api_url,
            csv_resources,
            prefer_datastore=prefer_datastore,
            sample_bytes=sample_bytes,
        )

        # Return a synthetic URL ending with .csv so the toolkit infers the
        # right extension.
        return self._concat_csv(all_chunks), f"{dataset_id}_all.csv"

    @staticmethod
    def _header_line(payload: bytes) -> bytes:
        """Prima riga (header) di un payload CSV."""
        first_nl = payload.find(b"\n")
        return payload if first_nl == -1 else payload[:first_nl]

    @classmethod
    def _strip_header(cls, payload: bytes) -> bytes:
        """Payload CSV senza la prima riga (header)."""
        first_nl = payload.find(b"\n")
        return payload if first_nl == -1 else payload[first_nl + 1 :]

    @classmethod
    def _concat_csv(cls, chunks: list[bytes]) -> bytes:
        """Concatena CSV omogenei tenendo l'header solo del primo.

        Ogni chunk finisce con il proprio newline (``\\n`` o ``\\r\\n``),
        quindi si usa ``b""`` join — non ``b"\\n"`` — per non raddoppiare
        i terminatori di riga.
        """
        if not chunks:
            raise DownloadError("No CSV chunks to concatenate")
        return chunks[0] + b"".join(cls._strip_header(chunk) for chunk in chunks[1:])

    def _download_all_csv_chunks(
        self,
        portal_url: str,
        dataset_id: str,
        *,
        prefer_datastore: bool = True,
        sample_bytes: int | None = None,
    ) -> list[bytes]:
        """Scarica tutte le risorse CSV/ZIP di un dataset e le restituisce grezze.

        Ogni elemento della lista è un CSV con il proprio header: la
        concatenazione (e la rimozione degli header duplicati) è responsabilità
        del chiamante, così ``fetch_all_datasets`` può validare che gli header
        siano omogenei prima di unire dataset diversi.
        """
        api_url = _normalize_package_show_url(portal_url)
        metadata = self._get_json(api_url, {"id": dataset_id})
        result = metadata.get("result") or {}
        resources = result.get("resources") or []
        if not resources:
            raise DownloadError(f"CKAN package_show returned no resources for dataset {dataset_id}")

        csv_resources = [r for r in resources if self._is_csv_resource(r)]
        if not csv_resources:
            raise DownloadError(
                f"No CSV/ZIP resources found in dataset {dataset_id} "
                f"(available formats: {set(r.get('format', '?').upper() for r in resources)})"
            )

        return self._download_csv_resources(
            portal_url,
            dataset_id,
            api_url,
            csv_resources,
            prefer_datastore=prefer_datastore,
            sample_bytes=sample_bytes,
        )

    def _download_csv_resources(
        self,
        portal_url: str,
        dataset_id: str,
        api_url: str,
        csv_resources: list[dict],
        *,
        prefer_datastore: bool = True,
        sample_bytes: int | None = None,
    ) -> list[bytes]:
        """Scarica le risorse CSV indicate, estraendo gli ZIP, e le restituisce grezze."""
        chunks: list[bytes] = []
        for resource in csv_resources:
            outcome = self._try_resource(
                resource, prefer_datastore, portal_url, api_url, sample_bytes=sample_bytes
            )
            if outcome is None:
                continue

            raw, _url = outcome

            # Extract CSV if the downloaded content is a ZIP archive
            # (many CKAN portals serve CSV files inside ZIP even when
            #  the format field says "CSV", e.g. ANAC).
            if raw[:2] == b"PK":
                try:
                    raw = self._extract_csv_from_zip(raw)
                except DownloadError:
                    # valid ZIP without CSV inside → skip this resource
                    continue

            chunks.append(raw)

        if not chunks:
            raise DownloadError(f"Failed to download any resource from dataset {dataset_id}")
        return chunks

    def fetch_all_datasets(
        self,
        portal_url: str,
        dataset_ids: list[str],
        *,
        prefer_datastore: bool = True,
        on_error: str = "fail",
    ) -> tuple[bytes, str]:
        """Concatena tutte le risorse CSV di più dataset CKAN omogenei.

        Serve ai portali che pubblicano lo stesso schema in N dataset separati
        (es. OpenGA: una dataset per sede). Il risultato è un unico CSV con
        l'header del primo dataset; gli header dei successivi vengono rimossi
        solo dopo aver verificato che siano **identici**, perché una colonna in
        più o in meno produrrebbe righe disallineate in silenzio.

        Args:
            portal_url: base del portale CKAN.
            dataset_ids: dataset da scaricare, nell'ordine in cui concatenare.
            prefer_datastore: usa il DataStore CKAN se attivo.
            on_error: ``"fail"`` (default) interrompe al primo dataset fallito;
                ``"skip"`` lo salta con un warning e prosegue.

        Returns:
            ``(payload, origin)`` con origin sintetica ``<n>_datasets.csv``.
        """
        if on_error not in {"fail", "skip"}:
            raise ValueError(f"on_error deve essere 'fail' o 'skip', non {on_error!r}")

        ids = [str(ds_id).strip() for ds_id in dataset_ids if str(ds_id).strip()]
        if not ids:
            raise DownloadError("dataset_ids è vuoto: serve almeno un dataset CKAN")

        header: bytes | None = None
        chunks: list[bytes] = []
        failed: list[str] = []
        for index, dataset_id in enumerate(ids, start=1):
            try:
                dataset_chunks = self._download_all_csv_chunks(
                    portal_url, dataset_id, prefer_datastore=prefer_datastore
                )
            except DownloadError as exc:
                if on_error == "fail":
                    raise DownloadError(
                        f"dataset CKAN {dataset_id} ({index}/{len(ids)}) fallito: {exc}"
                    ) from exc
                logger.warning(
                    "dataset_ids: salto %s (%d/%d): %s", dataset_id, index, len(ids), exc
                )
                failed.append(dataset_id)
                continue

            dataset_payload = self._concat_csv(dataset_chunks)
            dataset_header = self._header_line(dataset_payload)
            if header is None:
                header = dataset_header
                chunks.append(dataset_payload)
            elif dataset_header != header:
                raise DownloadError(
                    f"header CKAN diverso per dataset {dataset_id} ({index}/{len(ids)}): "
                    f"atteso {header[:200]!r}, trovato {dataset_header[:200]!r}"
                )
            else:
                chunks.append(self._strip_header(dataset_payload))

            logger.info(
                "dataset_ids: [%d/%d] %s (%d byte)",
                index,
                len(ids),
                dataset_id,
                len(dataset_payload),
            )

        if not chunks:
            raise DownloadError(f"Nessun dataset CKAN scaricato su {len(ids)}: falliti {failed}")

        return b"".join(chunks), f"{len(ids)}_datasets.csv"

    def fetch(
        self,
        portal_url: str,
        resource_id: str | None = None,
        dataset_id: str | None = None,
        resource_name: str | None = None,
        *,
        prefer_datastore: bool = True,
        sample_bytes: int | None = None,
    ) -> tuple[bytes, str]:
        last_err: Exception | None = None

        if resource_id:
            api_url = _normalize_resource_show_url(portal_url)
            try:
                metadata = self._get_json(api_url, {"id": str(resource_id)})
                result = metadata.get("result") or {}
                outcome = self._try_resource(
                    result, prefer_datastore, portal_url, api_url, sample_bytes=sample_bytes
                )
                if outcome is not None:
                    return outcome
                # Fallback: try datastore even if prefer_datastore=False, when URL is absent.
                if self._resource_is_datastore_active(result):
                    try:
                        return self._datastore_search(str(resource_id), portal_url), api_url
                    except DownloadError:
                        pass
                last_err = DownloadError(
                    f"CKAN resource_show returned no URL for resource_id={resource_id}"
                )
            except Exception as exc:
                last_err = exc

        package_identifier = dataset_id or resource_id
        if package_identifier:
            api_url = _normalize_package_show_url(portal_url)
            try:
                metadata = self._get_json(api_url, {"id": str(package_identifier)})
                result = metadata.get("result") or {}
                ranked_resources = self._select_resource_from_package(
                    result, resource_id, resource_name
                )
                last_download_err: Exception | None = None
                for resource in ranked_resources:
                    outcome = self._try_resource(
                        resource, prefer_datastore, portal_url, api_url, sample_bytes=sample_bytes
                    )
                    if outcome is not None:
                        return outcome
                    # Capture last error from the loop for a meaningful message
                    last_download_err = DownloadError(
                        f"Failed to fetch resource '{resource.get('name')}' ({resource.get('format')})"
                    )
                if last_download_err:
                    raise DownloadError(str(last_download_err))
            except DownloadError:
                raise
            except Exception as exc:
                last_err = exc

        if last_err:
            raise DownloadError(str(last_err))
        raise DownloadError("CKAN source requires resource_id or dataset_id")
