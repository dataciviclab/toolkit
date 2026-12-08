"""Plugin `inps`: query multiple, anni, extra columns, errori, queries_file."""

from __future__ import annotations

import csv
import io
import json
from pathlib import Path

import pytest
from lab_connectors.http import HttpResult
from lab_connectors.testing import FakeHttpClient, fake_response

from toolkit.core.exceptions import DownloadError
from toolkit.plugins import inps

URL = f"{inps.API_BASE}/getDatiOsservatorio/"


def _payload(year: str, sesso: str, freq: str) -> dict:
    return {
        "values": [
            {
                "value": year,
                "rows": [
                    {
                        "row_id": "Sesso",
                        "values": [
                            {"value": sesso, "measures": [{"label": "_FREQ_SUM", "value": freq}]}
                        ],
                    }
                ],
            }
        ]
    }


def _client(payloads: dict | None = None, *, status: int = 200):
    """FakeHttpClient che risponde in base al payload POST (anno/sesso)."""

    def _handler(url: str, **kwargs) -> HttpResult:
        if status >= 400:
            return HttpResult(response=fake_response(status), err=None)
        body = json.loads(kwargs["data"].decode("utf-8"))
        year = "2023"
        filters = (body.get("selections") or {}).get("filters") or []
        if filters:
            year = str(filters[0]["values"][0])
        sesso = "M" if str(body.get("id_osservatorio")) == "397" else "F"
        return HttpResult(
            response=fake_response(200, text=json.dumps(_payload(year, sesso, "10"))),
            err=None,
        )

    fake = FakeHttpClient()
    fake.responses[URL] = _handler
    return fake


def _rows(payload: bytes) -> list[dict]:
    return list(csv.DictReader(io.StringIO(payload.decode("utf-8"))))


def test_flatten_nested_rows_columns_measures() -> None:
    data = {
        "values": [
            {
                "value": "2023",
                "rows": [
                    {
                        "row_id": "Sesso",
                        "values": [
                            {
                                "value": "M",
                                "columns": [
                                    {
                                        "col_id": "Classe",
                                        "values": [
                                            {
                                                "value": "A",
                                                "measures": [{"label": "N", "value": "5"}],
                                            }
                                        ],
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ]
    }

    rows = inps.InpsSource.flatten_nested(data)

    assert rows == [{"anno": "2023", "Sesso": "M", "Classe": "A", "N": "5"}]


def test_fetch_multi_query_extra_e_anni(monkeypatch) -> None:
    fake = _client()
    monkeypatch.setattr(inps, "HttpClient", lambda **kwargs: fake)

    spec = {
        "queries": [
            {
                "name": "anno_sesso",
                "observatory_id": "397",
                "payload": {"id_osservatorio": "{obs}", "selections": {"filters": []}},
                "extra": {"tipo_dato": "beneficiari"},
            },
            {
                "name": "anno_sesso",
                "observatory_id": "398",
                "payload": {"id_osservatorio": "{obs}", "selections": {"filters": []}},
                "years": [2023, 2024],
                "year_filter": {"id": "acomp", "label": "Anno"},
                "extra": {"tipo_dato": "trattamenti"},
            },
        ]
    }

    payload, origin = inps.InpsSource().fetch(spec)
    rows = _rows(payload)

    assert origin == "3_queries_inps.csv"
    assert len(rows) == 3
    assert {r["dimensione"] for r in rows} == {"anno_sesso"}
    assert {r["tipo_dato"] for r in rows} == {"beneficiari", "trattamenti"}
    assert {r["anno"] for r in rows} == {"2023", "2024"}
    # il filtro anno è stato aggiunto alla seconda query
    posted = [json.loads(kwargs["data"]) for _, _, kwargs in fake.requests]
    filters = posted[1]["selections"]["filters"]
    assert filters == [{"id": "acomp", "label": "Anno", "values": ["2023"]}]


def test_fetch_on_error_skip_e_fail(monkeypatch) -> None:
    fake = _client(status=500)
    monkeypatch.setattr(inps, "HttpClient", lambda **kwargs: fake)
    spec = {
        "queries": [
            {
                "name": "q",
                "observatory_id": "397",
                "payload": {"selections": {"filters": []}},
            }
        ]
    }

    with pytest.raises(DownloadError, match="INPS getDatiOsservatorio"):
        inps.InpsSource(retries=1).fetch(spec)

    with pytest.raises(DownloadError, match="nessuna riga"):
        inps.InpsSource(retries=1).fetch({**spec, "on_error": "skip"})


def test_fetch_queries_file(monkeypatch, tmp_path: Path) -> None:
    fake = _client()
    monkeypatch.setattr(inps, "HttpClient", lambda **kwargs: fake)
    queries = [
        {
            "name": "anno_sesso",
            "observatory_id": "397",
            "payload": {"selections": {"filters": []}},
        }
    ]
    (tmp_path / "queries.json").write_text(json.dumps(queries), encoding="utf-8")

    payload, _origin = inps.InpsSource().fetch(
        {"queries_file": "queries.json", "_base_dir": str(tmp_path)}
    )

    assert len(_rows(payload)) == 1


def test_fetch_senza_query_e_errore() -> None:
    with pytest.raises(DownloadError, match="lista non vuota"):
        inps.InpsSource().fetch({})


def test_on_error_invalid() -> None:
    with pytest.raises(ValueError, match="on_error"):
        inps.InpsSource().fetch(
            {
                "queries": [{"name": "q", "payload": {}, "observatory_id": "397"}],
                "on_error": "boh",
            }
        )


def test_years_from_structure(monkeypatch) -> None:
    """Anni dinamici da getStrutturaOsservatorio (es. annodec)."""
    fake = FakeHttpClient()
    fake.responses[f"{inps.API_BASE}/getStrutturaOsservatorio/"] = HttpResult(
        response=fake_response(
            200,
            text=json.dumps(
                {"definition": {"fields": [{"id": "annodec", "distinctValues": ["2024", "2025"]}]}}
            ),
        ),
        err=None,
    )

    def _handler(url: str, **kwargs) -> HttpResult:
        body = json.loads(kwargs["data"].decode("utf-8"))
        year = str(body["selections"]["filters"][0]["values"][0])
        return HttpResult(
            response=fake_response(200, text=json.dumps(_payload(year, "M", "1"))),
            err=None,
        )

    fake.responses[URL] = _handler
    monkeypatch.setattr(inps, "HttpClient", lambda **kwargs: fake)

    payload, _origin = inps.InpsSource().fetch(
        {
            "queries": [
                {
                    "name": "anno_sesso",
                    "observatory_id": "475",
                    "payload": {"selections": {"filters": []}},
                    "years_from_structure": {"field": "annodec"},
                    "year_filter": {"id": "annodec"},
                }
            ]
        }
    )

    assert {row["anno"] for row in _rows(payload)} == {"2024", "2025"}
