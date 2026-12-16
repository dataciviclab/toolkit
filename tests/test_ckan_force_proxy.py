"""Contratto: ``client.force_proxy`` instrada le richieste CKAN su BLOCKED_SOURCE_PROXY.

Dall'egress CI alcuni host (es. MUR/USTAT) vanno in timeout di connessione:
con ``force_proxy: true`` le richieste passano subito dal proxy, senza
aspettare il timeout diretto. Il fallback tardivo di HttpClient resta per le
fonti senza il flag.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lab_connectors.http import HttpResult
from lab_connectors.testing import FakeHttpClient, fake_response

from toolkit.core.config import RawSourceConfig
from toolkit.domain.preflight import run_preflight
from toolkit.plugins.ckan import CkanSource

PROXY = "http://proxy.test:8888"
PROXIES = {"http": PROXY, "https": PROXY}


def _ok(**kwargs) -> HttpResult:
    return HttpResult(response=fake_response(200, **kwargs), err=None)


@pytest.mark.contract
def test_ckan_force_proxy_forwards_proxies_to_api_and_download(monkeypatch):
    monkeypatch.setenv("BLOCKED_SOURCE_PROXY", PROXY)
    fake = FakeHttpClient()
    api_url = "https://ckan.example.org/api/3/action/resource_show"
    download_url = "https://ckan.example.org/dataset/file.csv"
    fake.responses[api_url] = _ok(json_data={"success": True, "result": {}})
    fake.responses[download_url] = _ok(text="a,b\n1,2\n")

    src = CkanSource(force_proxy=True)
    src._client = fake
    src._get_json(api_url, {"id": "abc"})
    src._download_bytes(download_url)

    assert fake.requests[0][2]["proxies"] == PROXIES
    assert fake.requests[1][2]["proxies"] == PROXIES


@pytest.mark.policy
def test_ckan_without_force_proxy_ignores_proxy_env(monkeypatch):
    monkeypatch.setenv("BLOCKED_SOURCE_PROXY", PROXY)
    fake = FakeHttpClient()
    api_url = "https://ckan.example.org/api/3/action/resource_show"
    fake.responses[api_url] = _ok(json_data={"success": True, "result": {}})

    src = CkanSource()
    src._client = fake
    src._get_json(api_url, {"id": "abc"})

    assert "proxies" not in fake.requests[0][2]


@pytest.mark.policy
def test_ckan_force_proxy_without_env_falls_back_to_direct(monkeypatch):
    monkeypatch.delenv("BLOCKED_SOURCE_PROXY", raising=False)
    fake = FakeHttpClient()
    api_url = "https://ckan.example.org/api/3/action/resource_show"
    fake.responses[api_url] = _ok(json_data={"success": True, "result": {}})

    src = CkanSource(force_proxy=True)
    src._client = fake
    src._get_json(api_url, {"id": "abc"})

    assert "proxies" not in fake.requests[0][2]


@pytest.mark.contract
def test_config_roundtrip_force_proxy():
    src = RawSourceConfig.from_dict(
        {
            "name": "mur",
            "type": "ckan",
            "args": {"portal_url": "https://dati-ustat.mur.gov.it/api/3/action"},
            "client": {"timeout": 15, "retries": 1, "force_proxy": True},
        }
    )
    assert src.force_proxy is True
    assert src.to_dict()["client"]["force_proxy"] is True


@pytest.mark.policy
@pytest.mark.parametrize(
    "stype",
    ["http_file", "http_post_file", "sdmx", "sparql", "local_file", "script"],
)
@pytest.mark.parametrize("value", [True, False])
def test_config_rejects_force_proxy_on_non_ckan_sources(stype, value):
    with pytest.raises(ValueError, match="supportato solo da type=ckan"):
        RawSourceConfig.from_dict(
            {"name": "fonte", "type": stype, "client": {"force_proxy": value}}
        )


@pytest.mark.policy
def test_config_accepts_null_force_proxy_as_absent():
    src = RawSourceConfig.from_dict(
        {
            "name": "mur",
            "type": "ckan",
            "args": {"portal_url": "https://dati-ustat.mur.gov.it/api/3/action"},
            "client": {"timeout": 15, "force_proxy": None},
        }
    )
    assert src.force_proxy is None
    assert "force_proxy" not in src.to_dict().get("client", {})


@pytest.mark.contract
def test_preflight_ckan_uses_force_proxy_client(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("BLOCKED_SOURCE_PROXY", PROXY)
    config_dir = tmp_path / "cfg"
    config_dir.mkdir()
    cfg = config_dir / "dataset.yml"
    cfg.write_text(
        "\n".join(
            [
                f'root: "{(config_dir / "out").as_posix()}"',
                "dataset:",
                '  name: "test_ckan_proxy"',
                "  source_id: test",
                "  years: [2024]",
                "raw:",
                "  sources:",
                "    - name: mur",
                "      type: ckan",
                "      client:",
                "        timeout: 15",
                "        retries: 1",
                "        force_proxy: true",
                "      args:",
                '        portal_url: "https://dati-ustat.mur.gov.it/api/3/action"',
                '        resource_id: "abc"',
                "clean:",
                '  sql: "sql/clean.sql"',
            ]
        ),
        encoding="utf-8",
    )
    (config_dir / "sql").mkdir()
    (config_dir / "sql" / "clean.sql").write_text("SELECT 1", encoding="utf-8")

    captured: dict = {}

    def fake_probe(url, **kwargs):
        captured["url"] = url
        captured["client"] = kwargs.get("client")
        return {
            "requested_url": url,
            "final_url": url,
            "status_code": 200,
            "content_type": "application/json",
            "content_disposition": None,
            "content_length": 10,
            "method": "head",
        }

    monkeypatch.setattr("toolkit.scout.http.probe_url_headers", fake_probe)
    result = run_preflight(str(cfg))

    assert result["status"] == "passed"
    assert captured["url"] == "https://dati-ustat.mur.gov.it/api/3/action"
    client = captured["client"]
    assert client is not None
    assert getattr(client, "_proxies", None) == PROXIES


@pytest.mark.policy
def test_preflight_ckan_without_force_proxy_keeps_default_probe(tmp_path: Path, monkeypatch):
    config_dir = tmp_path / "cfg2"
    config_dir.mkdir()
    cfg = config_dir / "dataset.yml"
    cfg.write_text(
        "\n".join(
            [
                f'root: "{(config_dir / "out").as_posix()}"',
                "dataset:",
                '  name: "test_ckan_plain"',
                "  source_id: test",
                "  years: [2024]",
                "raw:",
                "  sources:",
                "    - name: plain",
                "      type: ckan",
                "      args:",
                '        portal_url: "https://example.org/api/3/action"',
                '        resource_id: "abc"',
                "clean:",
                '  sql: "sql/clean.sql"',
            ]
        ),
        encoding="utf-8",
    )
    (config_dir / "sql").mkdir()
    (config_dir / "sql" / "clean.sql").write_text("SELECT 1", encoding="utf-8")

    captured: dict = {}

    def fake_probe(url, **kwargs):
        captured["client"] = kwargs.get("client")
        return {
            "requested_url": url,
            "final_url": url,
            "status_code": 200,
            "content_type": "application/json",
            "content_disposition": None,
            "content_length": 10,
            "method": "head",
        }

    monkeypatch.setattr("toolkit.scout.http.probe_url_headers", fake_probe)
    result = run_preflight(str(cfg))

    assert result["status"] == "passed"
    assert captured["client"] is None
