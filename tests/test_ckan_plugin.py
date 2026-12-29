from __future__ import annotations

import logging

import pytest

from lab_connectors.http import HttpResult
from lab_connectors.testing import FakeHttpClient, fake_response

from toolkit.core.exceptions import DownloadError
from toolkit.plugins.ckan import CkanSource

pytestmark = pytest.mark.adapter


def test_ckan_fetch_resource_show_forces_https():
    """resource_show → download CSV (URL forzato a HTTPS)."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"url": "http://portal.example.org/export/data.csv"},
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/export/data.csv"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", resource_id="abc")

    assert payload == b"a,b\n1,2\n"
    assert origin == "https://portal.example.org/export/data.csv"
    assert fake.requests[1][1] == "https://portal.example.org/export/data.csv"


def test_ckan_fetch_falls_back_to_package_show():
    """resource_show 404 → fallback a package_show → download CSV."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(404),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "resources": [
                        {
                            "id": 33344,
                            "name": "csv dump",
                            "format": "CSV",
                            "url": "http://portal.example.org/api/3/datastore/dump/dataset.csv",
                        }
                    ]
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/datastore/dump/dataset.csv"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch(
        "https://portal.example.org/api/3",
        resource_id="33344",
        dataset_id="dataset-id",
    )

    assert payload == b"a,b\n1,2\n"
    assert origin == "https://portal.example.org/api/3/datastore/dump/dataset.csv"
    assert any("package_show" in req[1] for req in fake.requests)


def test_ckan_fetch_requires_identifier():
    try:
        CkanSource().fetch("https://portal.example.org/api/3")
    except DownloadError as exc:
        assert "resource_id or dataset_id" in str(exc)
    else:
        raise AssertionError("Expected DownloadError")


def test_ckan_fetch_falls_back_to_second_resource_when_first_fails():
    """First resource URL fails (404), second resource succeeds."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "resources": [
                        {
                            "id": "first-res",
                            "name": "first csv",
                            "format": "CSV",
                            "url": "http://portal.example.org/export/first.csv",
                        },
                        {
                            "id": "second-res",
                            "name": "second csv",
                            "format": "CSV",
                            "url": "http://portal.example.org/export/second.csv",
                        },
                    ]
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/export/first.csv"] = HttpResult(
        response=fake_response(404),
        err=None,
    )
    fake.responses["https://portal.example.org/export/second.csv"] = HttpResult(
        response=fake_response(200, text="ok,second"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", dataset_id="dataset-id")

    assert payload == b"ok,second"
    assert "second.csv" in origin
    urls = [req[1] for req in fake.requests]
    assert any("first.csv" in u for u in urls)
    assert any("second.csv" in u for u in urls)


def test_ckan_fetch_package_show_by_resource_name_raises_when_missing():
    """resource_name inesistente → DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "resources": [
                        {
                            "id": "other",
                            "name": "auxiliary export",
                            "format": "CSV",
                            "url": "https://portal.example.org/export/aux.csv",
                        },
                    ]
                },
            },
        ),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="resource_name=target csv export"):
        source.fetch(
            "https://portal.example.org/api/3",
            dataset_id="dataset-id",
            resource_name="target csv export",
        )


def test_ckan_fetch_rejects_package_fallback_when_resource_id_missing():
    """resource_show 404 + package_show non trova resource_id → DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(404),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "resources": [
                        {
                            "id": 33344,
                            "name": "csv dump",
                            "format": "CSV",
                            "url": "http://portal.example.org/api/3/datastore/dump/dataset.csv",
                        },
                    ]
                },
            },
        ),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="resource_id=99999"):
        source.fetch(
            "https://portal.example.org/api/3", resource_id="99999", dataset_id="dataset-id"
        )


def test_ckan_download_bytes_retries_then_succeeds():
    """Retry behavior is in HttpClient; test end-to-end success."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"url": "https://portal.example.org/export/retry.csv"},
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/export/retry.csv"] = HttpResult(
        response=fake_response(200, text="ok-after-retry"),
        err=None,
    )

    source = CkanSource(retries=3)
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", resource_id="abc")
    assert payload == b"ok-after-retry"
    assert origin == "https://portal.example.org/export/retry.csv"


def test_ckan_download_bytes_raises_on_http_error():
    """503 dal server → DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"url": "https://portal.example.org/export/unavailable.csv"},
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/export/unavailable.csv"] = HttpResult(
        response=fake_response(503),
        err=None,
    )
    # Anche package_show fallisce con 503 (stessa origine del download)
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(503),
        err=None,
    )

    source = CkanSource(retries=1)
    source._client = fake

    with pytest.raises(DownloadError, match="HTTP 503"):
        source.fetch("https://portal.example.org/api/3", resource_id="abc")


def test_ckan_fetch_datastore_active_uses_datastore_search():
    """datastore_active=true → chiama datastore_search invece di download URL."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "id": "res-123",
                    "url": "http://portal.example.org/api/3/dump.csv",
                    "datastore_active": True,
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/datastore_search"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "fields": [{"id": "nome"}, {"id": "valore"}],
                    "records": [
                        {"nome": "a", "valore": 1},
                        {"nome": "b", "valore": 2},
                    ],
                },
            },
        ),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", resource_id="res-123")

    text = payload.decode("utf-8")
    assert "nome,valore" in text
    assert "a,1" in text
    assert "b,2" in text
    assert any("datastore_search" in req[1] for req in fake.requests)


def test_ckan_fetch_datastore_fallback_to_url_on_empty_records():
    """datastore_search vuoto → fallback a download URL."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "id": "res-456",
                    "url": "http://portal.example.org/api/3/dump.csv",
                    "datastore_active": True,
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/datastore_search"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"fields": [], "records": []},
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/dump.csv"] = HttpResult(
        response=fake_response(200, text="csv-from-url"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", resource_id="res-456")
    assert payload == b"csv-from-url"
    assert "dump.csv" in origin


def test_ckan_fetch_resource_no_url_no_datastore_raises():
    """Risorsa senza URL e datastore non attivo → DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"id": "no-url-res", "url": "", "datastore_active": False},
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"id": "no-url-res", "resources": []},
            },
        ),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="no URL|no resources"):
        source.fetch("https://portal.example.org/api/3", resource_id="no-url-res")


def test_ckan_fetch_malformed_json_falls_back_to_package_show():
    """resource_show ritorna JSON non valido → fallback a package_show."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        # Simula risposta 200 con body non JSON
        response=fake_response(200, text="not json at all"),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "id": "malformed",
                    "resources": [
                        {
                            "id": "res-xyz",
                            "name": "data",
                            "format": "csv",
                            "url": "http://portal.example.org/data.csv",
                        },
                    ],
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/data.csv"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch("https://portal.example.org/api/3", dataset_id="malformed")
    assert payload == b"a,b\n1,2\n"


def test_ckan_fetch_package_no_resources_raises():
    """Package senza risorse → DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"id": "empty-pkg", "resources": []},
            },
        ),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="no resources"):
        source.fetch("https://portal.example.org/api/3", dataset_id="empty-pkg")


def test_ckan_fetch_prefer_datastore_false_skips_datastore():
    """prefer_datastore=False → download URL anche se datastore e attivo."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/resource_show"] = HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "id": "ds-res",
                    "url": "http://portal.example.org/api/3/dump.csv",
                    "datastore_active": True,
                },
            },
        ),
        err=None,
    )
    fake.responses["https://portal.example.org/api/3/dump.csv"] = HttpResult(
        response=fake_response(200, text="csv-via-url"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch(
        "https://portal.example.org/api/3", resource_id="ds-res", prefer_datastore=False
    )
    assert payload == b"csv-via-url"
    assert "csv-via-url" in origin or "dump.csv" in origin
    assert not any("datastore_search" in req[1] for req in fake.requests)


def _paginated_handler(url, **kwargs):
    """Handler per datastore_search con paginazione."""
    page1 = [{"id": i, "valore": f"record-{i}"} for i in range(3)]
    page2 = [{"id": i + 3, "valore": f"record-{i + 3}"} for i in range(2)]
    total = 5
    params = kwargs.get("params", {})
    offset = int(params.get("offset", 0))
    page = page1 if offset == 0 else page2
    return HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "fields": [{"id": "id"}, {"id": "valore"}],
                    "records": page,
                    "total": total,
                },
            },
        ),
        err=None,
    )


def test_ckan_datastore_search_paginates():
    """_datastore_search pagina quando total > records per chiamata."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/datastore_search"] = _paginated_handler

    source = CkanSource()
    source._client = fake

    csv_bytes = source._datastore_search(
        "res-paginated", "https://portal.example.org/api/3", page_size=3
    )

    text = csv_bytes.decode("utf-8")
    lines = text.strip().splitlines()
    assert lines[0] == "id,valore"
    assert len(lines) - 1 == 5, f"Expected 5 records (header escluso), got {len(lines) - 1}"
    assert lines[1] == "0,record-0"
    assert lines[-1] == "4,record-4"
    ds_calls = [r for r in fake.requests if "datastore_search" in r[1]]
    assert len(ds_calls) == 2, f"Expected 2 API calls, got {len(ds_calls)}"


def _partial_page_handler(url, **kwargs):
    """Handler che simula server che cappa a 2 record per chiamata."""
    params = kwargs.get("params", {})
    offset = int(params.get("offset", 0))
    remaining = 7 - offset
    batch_size = min(2, remaining)
    records = (
        [{"id": offset + i, "valore": f"r-{offset + i}"} for i in range(batch_size)]
        if batch_size > 0
        else []
    )
    return HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {
                    "fields": [{"id": "id"}, {"id": "valore"}],
                    "records": records,
                    "total": 7,
                },
            },
        ),
        err=None,
    )


def test_ckan_datastore_search_partial_page():
    """Server cappa a 100 record: offset avanza per records reali."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/datastore_search"] = (
        _partial_page_handler
    )

    source = CkanSource()
    source._client = fake

    csv_bytes = source._datastore_search(
        "res-capped", "https://portal.example.org/api/3", page_size=32000
    )

    text = csv_bytes.decode("utf-8")
    lines = text.strip().splitlines()
    assert lines[0] == "id,valore"
    assert len(lines) - 1 == 7
    assert lines[1] == "0,r-0"
    assert lines[-1] == "6,r-6"
    ds_calls = [r for r in fake.requests if "datastore_search" in r[1]]
    assert len(ds_calls) == 4, f"Expected 4 API calls (capped at 2/page), got {len(ds_calls)}"


# ---------------------------------------------------------------------------
# fetch_all — download_all support
# ---------------------------------------------------------------------------


def _all_resources_package(package_name: str, resources: list[dict]) -> HttpResult:
    """Helper: build a successful package_show response with given resources."""
    return HttpResult(
        response=fake_response(
            200,
            json_data={
                "success": True,
                "result": {"resources": resources},
            },
        ),
        err=None,
    )


def _csv_resource(name: str, format_: str = "CSV") -> dict:
    """Helper: build a CKAN resource dict pointing to a CSV URL."""
    return {
        "id": f"id-{name}",
        "name": name,
        "format": format_,
        "url": f"https://dl.example.org/{name}.zip",
    }


def test_fetch_all_concatenates_two_csvs():
    """Two CSV resources → one concatenated CSV with header from first only."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("m_2025_01", "CSV"),
            _csv_resource("m_2025_02", "CSV"),
        ],
    )
    # First CSV
    fake.responses["https://dl.example.org/m_2025_01.zip"] = HttpResult(
        response=fake_response(200, text="a,b,c\n1,2,3\n4,5,6\n"),
        err=None,
    )
    # Second CSV
    fake.responses["https://dl.example.org/m_2025_02.zip"] = HttpResult(
        response=fake_response(200, text="a,b,c\n7,8,9\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg")

    assert origin == "test-pkg_all.csv"
    text = payload.decode("utf-8").rstrip("\n")
    lines = text.split("\n")
    assert lines[0] == "a,b,c"  # header from first file
    assert lines[1] == "1,2,3"
    assert lines[2] == "4,5,6"
    assert lines[3] == "7,8,9"  # second file WITHOUT duplicate header
    assert len(lines) == 4


def test_fetch_all_first_resource_fails_fallback_correct():
    """First resource fails → second succeeds → header is from second."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("m_2025_01", "CSV"),
            _csv_resource("m_2025_02", "CSV"),
        ],
    )
    # First fails
    fake.responses["https://dl.example.org/m_2025_01.zip"] = HttpResult(
        response=fake_response(404),
        err=None,
    )
    # Second succeeds
    fake.responses["https://dl.example.org/m_2025_02.zip"] = HttpResult(
        response=fake_response(200, text="x,y\n10,20\n30,40\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg")

    text = payload.decode("utf-8").rstrip("\n")
    lines = text.split("\n")
    assert lines[0] == "x,y"  # header from the only successfully downloaded file
    assert lines[1] == "10,20"
    assert lines[2] == "30,40"
    assert len(lines) == 3


class _BinaryFakeResponse:
    """Minimal response stub with exact bytes content (for ZIP, etc.)."""

    def __init__(self, status_code: int, binary_content: bytes):
        self.status_code = status_code
        self.headers: dict[str, str] = {}
        self.url = ""
        self.reason = ""
        self._binary_content = binary_content

    @property
    def content(self) -> bytes:
        return self._binary_content

    @property
    def text(self) -> str:
        return self._binary_content.decode("latin-1")

    @property
    def ok(self) -> bool:
        return 200 <= self.status_code < 300

    def close(self) -> None:
        return None

    def iter_content(self, chunk_size: int = 65536):
        for i in range(0, len(self._binary_content), chunk_size):
            yield self._binary_content[i : i + chunk_size]


def test_fetch_all_zip_with_csv():
    """Resource returns ZIP → CSV is extracted and concatenated correctly."""
    import io
    import zipfile

    def build_zip(csv_text: str) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("data.csv", csv_text)
        return buf.getvalue()

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("m_01", "CSV"),
            _csv_resource("m_02", "CSV"),
        ],
    )
    fake.responses["https://dl.example.org/m_01.zip"] = HttpResult(
        response=_BinaryFakeResponse(200, build_zip("a,b\n1,2\n3,4\n")), err=None
    )
    fake.responses["https://dl.example.org/m_02.zip"] = HttpResult(
        response=_BinaryFakeResponse(200, build_zip("a,b\n5,6\n")), err=None
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg")

    text = payload.decode("utf-8").rstrip("\n")
    lines = text.split("\n")
    assert lines[0] == "a,b"
    assert lines[1] == "1,2"
    assert lines[2] == "3,4"
    assert lines[3] == "5,6"


def test_fetch_all_zip_without_csv_skipped():
    """Resource is ZIP but contains no CSV → resource is skipped, not fatal."""
    import io
    import zipfile

    def build_zip(content_map: dict[str, str]) -> bytes:
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            for name, text in content_map.items():
                zf.writestr(name, text)
        return buf.getvalue()

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("m_01", "CSV"),
            _csv_resource("m_02", "CSV"),
        ],
    )
    fake.responses["https://dl.example.org/m_01.zip"] = HttpResult(
        response=_BinaryFakeResponse(200, build_zip({"data.json": '{"a":1}'})),
        err=None,
    )
    fake.responses["https://dl.example.org/m_02.zip"] = HttpResult(
        response=_BinaryFakeResponse(200, build_zip({"data.csv": "a,b\n7,8\n"})),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg")

    text = payload.decode("utf-8").rstrip("\n")
    lines = text.split("\n")
    assert len(lines) == 2
    assert lines[0] == "a,b"
    assert lines[1] == "7,8"


def test_fetch_all_log_resources_excluded():
    """Resource with ``logcsv`` in name is excluded from CSV candidates."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("my_csv_logCsv", "CSV"),  # should be excluded
            _csv_resource("m_2025_01", "CSV"),
        ],
    )
    fake.responses["https://dl.example.org/m_2025_01.zip"] = HttpResult(
        response=fake_response(200, text="x\n1\n"), err=None
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg")

    text = payload.decode("utf-8").rstrip("\n")
    lines = text.split("\n")
    assert lines == ["x", "1"]  # only the non-log resource


def test_fetch_all_no_csv_resources_raises():
    """Dataset has zero CSV resources → raises DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            {"id": "r1", "name": "data", "format": "JSON", "url": "https://dl.example.org/d.json"},
        ],
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="No CSV/ZIP resources found"):
        source.fetch_all("https://portal.example.org/api/3", "test-pkg")


def test_fetch_all_no_resources_raises():
    """Dataset has zero resources → raises DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = HttpResult(
        response=fake_response(200, json_data={"success": True, "result": {"resources": []}}),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="returned no resources"):
        source.fetch_all("https://portal.example.org/api/3", "test-pkg")


def test_fetch_all_all_resources_fail_raises():
    """All CSV resources fail to download → raises DownloadError."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            _csv_resource("m_01", "CSV"),
            _csv_resource("m_02", "CSV"),
        ],
    )
    fake.responses["https://dl.example.org/m_01.zip"] = HttpResult(
        response=fake_response(500), err=None
    )
    fake.responses["https://dl.example.org/m_02.zip"] = HttpResult(
        response=fake_response(500), err=None
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="Failed to download any resource"):
        source.fetch_all("https://portal.example.org/api/3", "test-pkg")


def _capture_fetch(monkeypatch):
    """Sostituisce registry.create + CkanSource.fetch e cattura i kwargs."""
    from toolkit.core.registry import registry

    captured: dict = {}

    def fake_fetch(self, *args, **kwargs):
        captured.update(kwargs)
        return b"payload", "http://example.org/x.csv"

    monkeypatch.setattr(registry, "create", lambda *a, **k: CkanSource())
    monkeypatch.setattr(CkanSource, "fetch", fake_fetch)
    return captured


def test_fetch_ckan_forwards_prefer_datastore_false(monkeypatch):
    """_fetch_ckan inoltra prefer_datastore=False a CkanSource.fetch."""
    from toolkit.core.source_types import _fetch_ckan

    captured = _capture_fetch(monkeypatch)
    _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "resource_id": "res-1",
            "prefer_datastore": False,
        },
    )
    assert captured["prefer_datastore"] is False


def test_fetch_ckan_prefer_datastore_default_true(monkeypatch):
    """Senza il flag, _fetch_ckan mantiene il default True."""
    from toolkit.core.source_types import _fetch_ckan

    captured = _capture_fetch(monkeypatch)
    _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "resource_id": "res-1",
        },
    )
    assert captured["prefer_datastore"] is True


def test_fetch_ckan_prefer_datastore_string_false(monkeypatch):
    """Anche la stringa "false" (YAML quotato/interpolato) diventa False."""
    from toolkit.core.source_types import _fetch_ckan

    captured = _capture_fetch(monkeypatch)
    _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "resource_id": "res-1",
            "prefer_datastore": "false",
        },
    )
    assert captured["prefer_datastore"] is False


def test_fetch_ckan_forwards_prefer_datastore_to_fetch_all(monkeypatch):
    """Anche il ramo download_all inoltra prefer_datastore."""
    from toolkit.core.registry import registry
    from toolkit.core.source_types import _fetch_ckan

    captured: dict = {}

    def fake_fetch_all(self, *args, **kwargs):
        captured.update(kwargs)
        return b"payload", "http://example.org/all.csv"

    monkeypatch.setattr(registry, "create", lambda *a, **k: CkanSource())
    monkeypatch.setattr(CkanSource, "fetch_all", fake_fetch_all)

    _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "dataset_id": "pkg-1",
            "download_all": True,
            "prefer_datastore": False,
        },
    )
    assert captured["prefer_datastore"] is False


def test_fetch_all_split_restituisce_uno_zip_ordinato_per_risorsa():
    """split=True → uno ZIP con un CSV per risorsa, prefissato dall'ordine
    cronologico (last_modified), cosi' il clean puo' applicare la sostituzione
    per chiave (full + delta)."""
    import io
    import zipfile

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            # il delta e' elencato prima del full, ma ha last_modified piu' recente
            {
                "id": "id-delta",
                "name": "20260401-agg_csv",
                "format": "CSV",
                "url": "https://dl.example.org/delta.zip",
                "last_modified": "2026-04-02T00:00:00",
            },
            {
                "id": "id-full",
                "name": "agg_csv",
                "format": "CSV",
                "url": "https://dl.example.org/full.zip",
                "last_modified": "2026-01-15T00:00:00",
            },
        ],
    )
    fake.responses["https://dl.example.org/delta.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n9,9\n"), err=None
    )
    fake.responses["https://dl.example.org/full.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"), err=None
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg", split=True)

    assert origin.endswith("_split.zip")
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        nomi = sorted(zf.namelist())
        assert nomi == ["000-agg_csv.csv", "001-20260401-agg_csv.csv"]
        assert zf.read("000-agg_csv.csv").decode() == "a,b\n1,2\n"
        assert zf.read("001-20260401-agg_csv.csv").decode() == "a,b\n9,9\n"


def test_fetch_all_split_fallisce_se_manca_il_full():
    """Senza il full lo ZIP conterrebbe solo i delta (che portano solo novita'):
    meglio un errore esplicito che un dataset ridotto in silenzio."""
    import pytest

    from toolkit.core.exceptions import DownloadError

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            {
                "id": "id-full",
                "name": "full_csv",
                "format": "CSV",
                "url": "https://dl.example.org/broken-full.zip",
                "last_modified": "2026-01-15T00:00:00",
            },
            {
                "id": "id-delta",
                "name": "20260401-delta_csv",
                "format": "CSV",
                "url": "https://dl.example.org/delta.zip",
                "last_modified": "2026-04-02T00:00:00",
            },
        ],
    )
    # il full non risponde: il delta si'
    fake.responses["https://dl.example.org/broken-full.zip"] = HttpResult(
        response=fake_response(404, text="not found"), err=None
    )
    fake.responses["https://dl.example.org/delta.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n9,9\n"), err=None
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="full"):
        source.fetch_all("https://portal.example.org/api/3", "test-pkg", split=True)


def test_fetch_all_split_regge_una_risorsa_senza_last_modified():
    """`last_modified` assente non deve rompere l'ordine: la risorsa finisce
    prima (chiave vuota), quindi resta davanti ai delta."""
    import io
    import zipfile

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _all_resources_package(
        "test-pkg",
        [
            {
                "id": "id-delta",
                "name": "20260401-delta_csv",
                "format": "CSV",
                "url": "https://dl.example.org/delta.zip",
                "last_modified": "2026-04-02T00:00:00",
            },
            {
                "id": "id-full",
                "name": "full_csv",
                "format": "CSV",
                "url": "https://dl.example.org/full.zip",
            },
        ],
    )
    fake.responses["https://dl.example.org/delta.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n9,9\n"), err=None
    )
    fake.responses["https://dl.example.org/full.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"), err=None
    )

    source = CkanSource()
    source._client = fake

    payload, _origin = source.fetch_all("https://portal.example.org/api/3", "test-pkg", split=True)
    with zipfile.ZipFile(io.BytesIO(payload)) as zf:
        assert sorted(zf.namelist()) == ["000-full_csv.csv", "001-20260401-delta_csv.csv"]


def test_fetch_ckan_split_resources_senza_download_all_e_errore(monkeypatch):
    """`split_resources` senza `download_all` scaricherebbe una sola risorsa:
    opzione ignorata in silenzio, quindi tanto vale un errore in config."""
    import pytest

    from toolkit.core.source_types import _fetch_ckan

    with pytest.raises(ValueError, match="download_all"):
        _fetch_ckan(
            "ckan",
            {},
            {
                "portal_url": "https://portal.example.org/api/3",
                "dataset_id": "pkg-1",
                "split_resources": True,
            },
        )


# ---------------------------------------------------------------------------
# fetch_all_datasets — più dataset CKAN omogenei (es. OpenGA, una per sede)
# ---------------------------------------------------------------------------


def _package_show_by_id(mapping: dict[str, HttpResult]):
    """Callable FakeHttpClient: risponde a package_show in base a params["id"]."""

    def _handler(url: str, **kwargs) -> HttpResult:
        dataset_id = (kwargs.get("params") or {}).get("id")
        return mapping[str(dataset_id)]

    return _handler


def test_fetch_all_datasets_concatena_dataset_omogenei():
    """Due dataset con lo stesso schema → un CSV, header del primo soltanto."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _package_show_by_id(
        {
            "ds-a": _all_resources_package("ds-a", [_csv_resource("a1")]),
            "ds-b": _all_resources_package("ds-b", [_csv_resource("b1")]),
        }
    )
    fake.responses["https://dl.example.org/a1.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"),
        err=None,
    )
    fake.responses["https://dl.example.org/b1.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n3,4\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    payload, origin = source.fetch_all_datasets(
        "https://portal.example.org/api/3", ["ds-a", "ds-b"]
    )

    assert origin == "2_datasets.csv"
    assert payload == b"a,b\n1,2\n3,4\n"


def test_fetch_all_datasets_header_diverso_e_errore():
    """Header diversi tra dataset → errore esplicito, non righe disallineate."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _package_show_by_id(
        {
            "ds-a": _all_resources_package("ds-a", [_csv_resource("a1")]),
            "ds-b": _all_resources_package("ds-b", [_csv_resource("b1")]),
        }
    )
    fake.responses["https://dl.example.org/a1.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n1,2\n"),
        err=None,
    )
    fake.responses["https://dl.example.org/b1.zip"] = HttpResult(
        response=fake_response(200, text="a,c\n3,4\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="header CKAN diverso per dataset ds-b"):
        source.fetch_all_datasets("https://portal.example.org/api/3", ["ds-a", "ds-b"])


def test_fetch_all_datasets_skip_salta_dataset_fallito():
    """on_error='skip' → il dataset che risponde 404 viene saltato con warning.

    Handler locale sul logger del plugin: ``get_logger`` imposta
    ``propagate = False`` (output solo su stderr), quindi ``caplog`` non vede
    il record e il test dipendeva dall'ordine dei test nel worker xdist.
    """
    records: list[logging.LogRecord] = []

    class _Collect(logging.Handler):
        def emit(self, record: logging.LogRecord) -> None:
            records.append(record)

    logger = logging.getLogger("toolkit.plugins.ckan")
    handler = _Collect()
    logger.addHandler(handler)

    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _package_show_by_id(
        {
            "ds-a": HttpResult(response=fake_response(404), err=None),
            "ds-b": _all_resources_package("ds-b", [_csv_resource("b1")]),
        }
    )
    fake.responses["https://dl.example.org/b1.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n3,4\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    try:
        payload, origin = source.fetch_all_datasets(
            "https://portal.example.org/api/3", ["ds-a", "ds-b"], on_error="skip"
        )
    finally:
        logger.removeHandler(handler)

    assert origin == "2_datasets.csv"
    assert payload == b"a,b\n3,4\n"
    assert any("salto ds-a" in record.getMessage() for record in records)


def test_fetch_all_datasets_fail_interrompe_al_primo_dataset():
    """on_error='fail' (default) → errore che nomina il dataset e la posizione."""
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _package_show_by_id(
        {
            "ds-a": HttpResult(response=fake_response(404), err=None),
            "ds-b": _all_resources_package("ds-b", [_csv_resource("b1")]),
        }
    )
    fake.responses["https://dl.example.org/b1.zip"] = HttpResult(
        response=fake_response(200, text="a,b\n3,4\n"),
        err=None,
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match=r"ds-a \(1/2\) fallito"):
        source.fetch_all_datasets("https://portal.example.org/api/3", ["ds-a", "ds-b"])


def test_fetch_all_datasets_tutti_falliti_e_errore():
    fake = FakeHttpClient()
    fake.responses["https://portal.example.org/api/3/action/package_show"] = _package_show_by_id(
        {"ds-a": HttpResult(response=fake_response(404), err=None)}
    )

    source = CkanSource()
    source._client = fake

    with pytest.raises(DownloadError, match="Nessun dataset CKAN scaricato"):
        source.fetch_all_datasets("https://portal.example.org/api/3", ["ds-a"], on_error="skip")


def test_fetch_all_datasets_on_error_invalid():
    source = CkanSource()
    with pytest.raises(ValueError, match="on_error"):
        source.fetch_all_datasets("https://portal.example.org/api/3", ["ds-a"], on_error="boh")


def test_fetch_ckan_dataset_ids_dispatch(monkeypatch):
    """Il dispatch passa lista, prefer_datastore e on_error a fetch_all_datasets."""
    from toolkit.core.registry import registry
    from toolkit.core.source_types import _fetch_ckan

    captured: dict = {}

    def fake_fetch_all_datasets(self, *args, **kwargs):
        captured["args"] = args
        captured.update(kwargs)
        return b"payload", "2_datasets.csv"

    monkeypatch.setattr(registry, "create", lambda *a, **k: CkanSource())
    monkeypatch.setattr(CkanSource, "fetch_all_datasets", fake_fetch_all_datasets)

    payload, origin = _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "dataset_ids": ["ds-a", "ds-b"],
            "prefer_datastore": "false",
            "on_error": "skip",
        },
    )

    assert payload == b"payload"
    assert origin == "2_datasets.csv"
    assert captured["args"] == (
        "https://portal.example.org/api/3",
        ["ds-a", "ds-b"],
    )
    assert captured["prefer_datastore"] is False
    assert captured["on_error"] == "skip"


def test_fetch_ckan_dataset_ids_default_on_error_fail(monkeypatch):
    from toolkit.core.registry import registry
    from toolkit.core.source_types import _fetch_ckan

    captured: dict = {}

    def fake_fetch_all_datasets(self, *args, **kwargs):
        captured.update(kwargs)
        return b"payload", "1_datasets.csv"

    monkeypatch.setattr(registry, "create", lambda *a, **k: CkanSource())
    monkeypatch.setattr(CkanSource, "fetch_all_datasets", fake_fetch_all_datasets)

    _fetch_ckan(
        "ckan",
        {},
        {
            "portal_url": "https://portal.example.org/api/3",
            "dataset_ids": ["ds-a"],
        },
    )
    assert captured["on_error"] == "fail"


@pytest.mark.parametrize(
    ("args", "match"),
    [
        (
            {"dataset_id": "pkg-1", "dataset_ids": ["ds-a"]},
            "alternativi",
        ),
        ({"dataset_ids": ["ds-a"], "split_resources": True}, "split_resources"),
        ({"dataset_ids": ["ds-a"], "sample_bytes": 1000}, "sample_bytes"),
        ({"dataset_ids": ["ds-a"], "resource_id": "res-1"}, "resource_id"),
        ({"dataset_ids": []}, "lista non vuota"),
        ({"dataset_ids": "ds-a"}, "lista non vuota"),
    ],
)
def test_fetch_ckan_dataset_ids_validazioni(args, match):
    from toolkit.core.source_types import _fetch_ckan

    payload = {"portal_url": "https://portal.example.org/api/3", **args}
    with pytest.raises(ValueError, match=match):
        _fetch_ckan("ckan", {}, payload)
