"""Contract: ``raw.sources[].client.headers`` arriva ai plugin HTTP (#540).

Il config accettava già ``client.headers`` ma i plugin non lo ricevevano e
andavano in ``TypeError`` (5 su 7). Questi test bloccano il contratto:
gli header di config sono uniti a quelli della richiesta, senza perdere
``Accept``/``Range`` imposti dal plugin.
"""

from __future__ import annotations

import pytest

from lab_connectors.http import HttpResult
from lab_connectors.testing import FakeHttpClient, fake_response

from toolkit.core.config import RawSourceConfig
from toolkit.domain.source_utils import resolve_source
from toolkit.plugins.ckan import CkanSource
from toolkit.plugins.dbnomics import DbnomicsSource
from toolkit.plugins.http_file import HttpFileSource
from toolkit.plugins.http_post_file import HttpPostFileSource
from toolkit.plugins.sdmx import SdmxSource
from toolkit.plugins.sparql import SparqlSource

HEADERS = {"X-Test": "1"}


def _ok(**kwargs) -> HttpResult:
    return HttpResult(response=fake_response(200, **kwargs), err=None)


@pytest.mark.contract
def test_http_file_passes_headers() -> None:
    fake = FakeHttpClient()
    url = "https://example.test/dati.csv"
    fake.responses[url] = _ok(text="a,b\n1,2\n")

    src = HttpFileSource(headers=HEADERS)
    src._client = fake
    src.fetch(url)

    assert fake.requests[0][2]["headers"] == HEADERS


@pytest.mark.contract
def test_http_file_merges_headers_with_range() -> None:
    fake = FakeHttpClient()
    url = "https://example.test/dati.csv"
    fake.responses[url] = _ok(text="a,b\n1,2\n")

    src = HttpFileSource(headers=HEADERS)
    src._client = fake
    src.fetch(url, sample_bytes=10)

    sent = fake.requests[0][2]["headers"]
    assert sent["X-Test"] == "1"
    assert sent["Range"] == "bytes=0-9"


@pytest.mark.contract
def test_http_post_file_passes_headers() -> None:
    fake = FakeHttpClient()
    url = "https://example.test/download"
    fake.responses[url] = _ok(text="a,b\n1,2\n")

    src = HttpPostFileSource(headers=HEADERS)
    src._client = fake
    src.fetch(url, data={"k": "v"})

    assert fake.requests[0][2]["headers"] == HEADERS


@pytest.mark.contract
def test_ckan_passes_headers_on_api_and_download() -> None:
    fake = FakeHttpClient()
    api_url = "https://ckan.example.org/api/3/action/resource_show"
    download_url = "https://ckan.example.org/dataset/file.csv"
    fake.responses[api_url] = _ok(json_data={"success": True, "result": {}})
    fake.responses[download_url] = _ok(text="a,b\n1,2\n")

    src = CkanSource(headers=HEADERS)
    src._client = fake
    src._get_json(api_url, {"id": "abc"})
    src._download_bytes(download_url)

    assert fake.requests[0][2]["headers"] == HEADERS
    assert fake.requests[1][2]["headers"] == HEADERS


@pytest.mark.contract
def test_sdmx_merges_headers_with_accept() -> None:
    fake = FakeHttpClient()
    url = "https://sdmx.example.org/data/path"
    fake.responses[url] = _ok(text="<root/>")

    src = SdmxSource(headers=HEADERS)
    src._client = fake
    src._get_text("https://sdmx.example.org", "data/path", accept="application/xml")

    sent = fake.requests[0][2]["headers"]
    assert sent["X-Test"] == "1"
    assert sent["Accept"] == "application/xml"


@pytest.mark.contract
def test_dbnomics_passes_headers() -> None:
    fake = FakeHttpClient()
    url = "https://api.db.nomics.world/v22/series/ISTAT/93_498"
    fake.responses[url] = _ok(text="{}")

    src = DbnomicsSource(headers=HEADERS)
    src._client = fake
    src._get_json("ISTAT/93_498", {})

    assert fake.requests[0][2]["headers"] == HEADERS


@pytest.mark.contract
def test_sparql_merges_headers_on_post() -> None:
    fake = FakeHttpClient()
    endpoint = "https://sparql.example.org"
    fake.responses[endpoint] = _ok(text="a,b\n1,2\n", headers={"Content-Type": "text/csv"})

    src = SparqlSource(headers=HEADERS)
    src._client = fake
    src._curl_fallback = False
    src._do_fetch(endpoint, "select * where {?s ?p ?o}", "text/csv")

    sent = fake.requests[0][2]["headers"]
    assert sent["X-Test"] == "1"
    assert "Accept" in sent


@pytest.mark.policy
def test_local_file_rejects_headers_explicitly() -> None:
    """Un header su local_file non deve essere ignorato in silenzio."""
    with pytest.raises(ValueError, match=r"client\.headers non è applicabile"):
        RawSourceConfig.from_dict(
            {"name": "locale", "type": "local_file", "client": {"headers": HEADERS}}
        )


@pytest.mark.policy
def test_resolve_source_keeps_headers_for_preflight() -> None:
    """Il preflight costruisce il client dal config: headers non deve sparire."""
    src = RawSourceConfig.from_dict(
        {
            "name": "remoto",
            "type": "http_file",
            "args": {"url": "https://example.test/dati.csv"},
            "client": {"headers": HEADERS},
        }
    )

    resolved = resolve_source(src.to_dict(), 2024)

    assert resolved["client"]["headers"] == HEADERS
