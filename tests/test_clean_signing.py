"""Signing degli URL CLEAN per supporti external e igiene di persistenza.

Nessuna rete esterna: server HTTP locale e monkeypatch di ``clean_url``.
"""

from __future__ import annotations

import functools
import http.server
import json
import logging
import threading
from collections.abc import Iterator
from pathlib import Path
from urllib.parse import quote, unquote

import pytest

from toolkit.clean.run import run_clean
from toolkit.core.clean_signing import (
    render_sql_pair,
    sign_clean_url,
    signed_template_ctx,
    signing_enabled,
)
from toolkit.core.io import write_json_atomic
from toolkit.core.logging import _RedactUrlsFilter
from toolkit.core.redaction import redact_signature_payload
from toolkit.core.run_records import write_run_record
from toolkit.core.support import external_cache_state_path
from toolkit.domain.support import materialize_external
from toolkit.mart.run import run_mart
from tests.helpers import NoopLogger, write_parquet

CLEAN_URI = "gs://dataciviclab-clean/src/2026/artifact.parquet"
CLEAN_HTTPS = "https://storage.googleapis.com/dataciviclab-clean/src/2026/artifact.parquet"
SIGNATURE = "segretissima"


class _RecordingHandler(http.server.SimpleHTTPRequestHandler):
    requests: list[str] = []

    def do_GET(self) -> None:  # noqa: N802 — API http.server
        type(self).requests.append(self.path)
        super().do_GET()

    def do_HEAD(self) -> None:  # noqa: N802 — API http.server
        type(self).requests.append(self.path)
        super().do_HEAD()

    def log_message(self, *args: object) -> None:  # noqa: D102 — silenzia il server
        return None


@pytest.fixture
def served(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    serve_dir = tmp_path / "serve"
    serve_dir.mkdir()
    write_parquet(serve_dir / "artifact.parquet", "CREATE TABLE t AS SELECT 1 AS id")
    _RecordingHandler.requests = []
    handler = functools.partial(_RecordingHandler, directory=str(serve_dir))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    host, port = server.server_address[0], server.server_address[1]
    try:
        yield f"http://{host}:{port}", serve_dir
    finally:
        server.shutdown()
        thread.join(timeout=5)
        server.server_close()


def _fake_signed_url(base: str) -> str:
    return f"{base}/artifact.parquet?X-Goog-Signature={SIGNATURE}&X-Goog-Expires=600"


@pytest.mark.contract
def test_signing_e_spento_di_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DCL_CLEAN_SIGNING", raising=False)
    assert signing_enabled() is False
    assert sign_clean_url(CLEAN_HTTPS) == CLEAN_HTTPS
    assert sign_clean_url("gs://dataciviclab-clean/src/2026/artifact.parquet") == (
        "gs://dataciviclab-clean/src/2026/artifact.parquet"
    )
    canonical, execution = render_sql_pair(
        "SELECT * FROM read_parquet('{support.src.path}')",
        {"support.src.path": CLEAN_HTTPS},
    )
    assert canonical == execution


@pytest.mark.policy
def test_flag_non_valido_fallisce(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "forse")
    with pytest.raises(ValueError, match="DCL_CLEAN_SIGNING"):
        signing_enabled()


@pytest.mark.contract
def test_signing_solo_clean_e_senza_signer_fallisce(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    monkeypatch.delenv("DCL_GCS_SIGNER", raising=False)

    assert sign_clean_url("https://raw.githubusercontent.com/a/b/file.parquet") == (
        "https://raw.githubusercontent.com/a/b/file.parquet"
    )
    assert sign_clean_url("https://storage.googleapis.com/dataciviclab-mart/x.parquet") == (
        "https://storage.googleapis.com/dataciviclab-mart/x.parquet"
    )
    with pytest.raises(ValueError, match="signer mancante"):
        sign_clean_url(CLEAN_HTTPS)


@pytest.mark.contract
def test_signing_non_supporta_generation_esplicita(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    with pytest.raises(ValueError, match="generation"):
        sign_clean_url(CLEAN_HTTPS + "?generation=7")
    mart = "https://storage.googleapis.com/dataciviclab-mart/m.parquet?generation=7"
    assert sign_clean_url(mart) == mart


@pytest.mark.contract
def test_render_sql_pair_firma_solo_in_esecuzione(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        seen.append(uri)
        return uri.replace("gs://dataciviclab-clean/", "https://signed.test/") + (
            f"?X-Goog-Signature={SIGNATURE}"
        )

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    ctx = {
        "support.src.path": CLEAN_HTTPS,
        "support.src.clean": [
            CLEAN_HTTPS,
            "https://storage.googleapis.com/dataciviclab-mart/m.parquet",
        ],
        "support.mart.path": "https://storage.googleapis.com/dataciviclab-mart/m.parquet",
    }
    canonical, execution = render_sql_pair(
        "SELECT * FROM read_parquet(['{support.src.path}', '{support.mart.path}'])",
        ctx,
    )

    assert SIGNATURE not in canonical
    assert CLEAN_HTTPS in canonical
    assert SIGNATURE in execution
    assert seen == [CLEAN_URI]
    # Il contesto originale non viene mutato e il MART resta pubblico.
    assert ctx["support.src.path"] == CLEAN_HTTPS
    signed = signed_template_ctx(ctx)
    assert signed["support.mart.path"] == ctx["support.mart.path"]
    assert SIGNATURE in signed["support.src.path"]
    assert SIGNATURE in signed["support.src.clean"][0]
    assert SIGNATURE not in signed["support.src.clean"][1]


@pytest.mark.contract
def test_render_sql_pair_risolve_year_prima_della_firma(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        seen.append(uri)
        return uri.replace("gs://dataciviclab-clean/", "https://signed.test/") + (
            f"?X-Goog-Signature={SIGNATURE}"
        )

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    ctx = {
        "year": 2026,
        "support.src.path": (
            "https://storage.googleapis.com/dataciviclab-clean/src/{year}/artifact_{year}.parquet"
        ),
    }
    canonical, execution = render_sql_pair("SELECT * FROM read_parquet('{support.src.path}')", ctx)
    assert seen == ["gs://dataciviclab-clean/src/2026/artifact_2026.parquet"]
    assert "2026/artifact_2026.parquet" in canonical
    assert SIGNATURE not in canonical
    assert "https://signed.test/src/2026/artifact_2026.parquet" in execution
    assert SIGNATURE in execution
    assert "%7Byear%7D" not in execution
    assert "{year}" not in execution


@pytest.mark.contract
def test_render_sql_pair_non_firma_placeholder_non_usati(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []
    unused = "https://storage.googleapis.com/dataciviclab-clean/unused/2026/u.parquet"

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        seen.append(uri)
        return uri.replace("gs://dataciviclab-clean/", "https://signed.test/") + (
            f"?X-Goog-Signature={SIGNATURE}"
        )

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    ctx = {"support.src.path": CLEAN_HTTPS, "support.unused.path": unused}
    _, execution = render_sql_pair("SELECT * FROM read_parquet('{support.src.path}')", ctx)
    assert seen == [CLEAN_URI]
    assert SIGNATURE in execution
    assert "unused" not in execution


@pytest.mark.contract
def test_materialize_firma_probe_e_download_ma_metadata_canonico(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen_probe: list[str] = []
    seen_download: list[str] = []
    seen_methods: list[str] = []

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        assert uri == CLEAN_URI
        seen_methods.append(method)
        return f"{CLEAN_URI.replace('gs://', 'https://signed.test/')}?X-Goog-Signature={SIGNATURE}"

    def fake_probe(_stype, _client, args, **_kwargs):
        seen_probe.append(args["url"])
        return {
            "url": args["url"],
            "final_url": args["url"],
            "status_code": 200,
            "content_length": 4,
            "etag": '"etag-1"',
            "last_modified": None,
        }

    def fake_download(url: str, target: Path) -> tuple[str, int]:
        seen_download.append(url)
        data = b"abcd"
        target.write_bytes(data)
        return "sha", len(data)

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setattr("toolkit.domain.support.probe_fingerprint", fake_probe)
    monkeypatch.setattr("toolkit.domain.support._download_to_file", fake_download)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")

    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": CLEAN_HTTPS, "materialize": True}
    targets = materialize_external(entry, root=root, logger=NoopLogger())
    state_text = external_cache_state_path(root, CLEAN_HTTPS).read_text(encoding="utf-8")
    state = json.loads(state_text)

    assert seen_methods == ["HEAD", "GET"]
    assert seen_probe and "X-Goog-Signature" in seen_probe[0]
    assert seen_download and "X-Goog-Signature" in seen_download[0]
    assert targets[0].is_file()
    assert state["origin"] == CLEAN_URI
    assert state["probe"]["url"] == CLEAN_URI
    assert SIGNATURE not in state_text
    assert "X-Goog" not in state_text


@pytest.mark.contract
def test_clean_sql_esegue_firmato_e_persiste_canonico(
    served: tuple[str, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base, _ = served
    signed = _fake_signed_url(base)

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        assert uri == CLEAN_URI
        return signed

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    sql = tmp_path / "clean.sql"
    sql.write_text("SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8")
    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": CLEAN_HTTPS, "materialize": False}

    run_clean(
        "compose_signed",
        2026,
        str(root),
        {"sql": str(sql)},
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[entry],
        raw_enabled=False,
    )

    rendered = (
        root / "data" / "clean" / "compose_signed" / "2026" / "_run" / "clean_rendered.sql"
    ).read_text()
    metadata_text = (
        root / "data" / "clean" / "compose_signed" / "2026" / "metadata.json"
    ).read_text(encoding="utf-8")
    assert _RecordingHandler.requests
    assert "X-Goog-Signature" in _RecordingHandler.requests[0]
    assert SIGNATURE not in rendered
    assert "X-Goog" not in rendered
    assert CLEAN_HTTPS in rendered
    assert SIGNATURE not in metadata_text
    assert "X-Goog" not in metadata_text
    assert json.loads(metadata_text)["inputs"][0]["origin"] == CLEAN_URI


@pytest.mark.contract
def test_mart_sql_esegue_firmato_e_persiste_canonico(
    served: tuple[str, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base, _ = served
    signed = _fake_signed_url(base)
    monkeypatch.setattr(
        "toolkit.core.clean_signing.clean_url",
        lambda uri, *, method="GET": signed if uri == CLEAN_URI else uri,
    )
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir()
    (sql_dir / "mart.sql").write_text(
        "SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8"
    )
    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": CLEAN_HTTPS, "materialize": False}
    mart_cfg = {"tables": [{"name": "mart_out", "sql": "sql/mart.sql"}]}

    run_mart(
        "compose_signed_mart",
        2026,
        str(root),
        mart_cfg,
        NoopLogger(),
        base_dir=tmp_path,
        clean_cfg={},
        support_cfg=[entry],
    )

    rendered = (
        root
        / "data"
        / "mart"
        / "compose_signed_mart"
        / "2026"
        / "_run"
        / "01_mart_out_rendered.sql"
    ).read_text()
    metadata_text = (
        root / "data" / "mart" / "compose_signed_mart" / "2026" / "metadata.json"
    ).read_text(encoding="utf-8")
    assert _RecordingHandler.requests
    assert "X-Goog-Signature" in _RecordingHandler.requests[0]
    assert SIGNATURE not in rendered
    assert "X-Goog" not in rendered
    assert SIGNATURE not in metadata_text
    assert "X-Goog" not in metadata_text
    assert (root / "data" / "mart" / "compose_signed_mart" / "2026" / "mart_out.parquet").is_file()


@pytest.mark.policy
def test_run_record_redige_url_firmati(tmp_path: Path) -> None:
    signed = f"{CLEAN_HTTPS}?X-Goog-Signature={SIGNATURE}&X-Goog-Expires=600"
    payload = {"status": "FAILED", "error": f"download failed: {signed}"}
    path = write_run_record(tmp_path, "run1", payload)
    text = path.read_text(encoding="utf-8")
    assert SIGNATURE not in text
    assert "X-Goog" not in text
    assert CLEAN_HTTPS in text
    assert json.loads(text)["status"] == "FAILED"


@pytest.mark.policy
def test_json_write_redige_url_firmati(tmp_path: Path) -> None:
    signed = f"{CLEAN_HTTPS}?X-Goog-Signature={SIGNATURE}"
    path = tmp_path / "state.json"
    write_json_atomic(path, {"origin": CLEAN_URI, "url": signed})
    text = path.read_text(encoding="utf-8")
    assert SIGNATURE not in text
    assert "X-Goog" not in text
    assert json.loads(text)["origin"] == CLEAN_URI


@pytest.mark.policy
def test_json_write_resta_valido_con_virgolette_e_preserva_non_firma(tmp_path: Path) -> None:
    signed = f"{CLEAN_HTTPS}?X-Goog-Signature={SIGNATURE}&X-Goog-Expires=600&token=keep"
    html = f'<a href="{signed}">x</a>'
    plain = "https://api.example.it/d?format=csv&key=ABC"
    html_plain = '<a href="https://h.it/p?id=3&token=9">x</a>'
    path = tmp_path / "state.json"
    write_json_atomic(path, {"html": html, "plain": plain, "html_plain": html_plain})
    text = path.read_text(encoding="utf-8")
    data = json.loads(text)
    assert data["html"] == f'<a href="{CLEAN_HTTPS}?token=keep">x</a>'
    assert data["plain"] == plain
    assert data["html_plain"] == html_plain
    assert SIGNATURE not in text
    assert "X-Goog" not in text


@pytest.mark.policy
def test_run_record_resta_valido_con_virgolette_e_preserva_non_firma(tmp_path: Path) -> None:
    signed = f"{CLEAN_HTTPS}?X-Goog-Signature={SIGNATURE}&X-Goog-Expires=600&token=keep"
    payload = {
        "status": "FAILED",
        "error": f'download failed: <a href="{signed}">x</a>',
        "url": "https://api.example.it/d?format=csv&key=ABC",
    }
    path = write_run_record(tmp_path, "run1", payload)
    text = path.read_text(encoding="utf-8")
    data = json.loads(text)
    assert data["error"] == f'download failed: <a href="{CLEAN_HTTPS}?token=keep">x</a>'
    assert data["url"] == payload["url"]
    assert SIGNATURE not in text
    assert "X-Goog" not in text


@pytest.mark.policy
def test_errore_direct_sql_redige_url_firmata(
    served: tuple[str, Path], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    base, _ = served
    signed = f"{base}/missing.parquet?X-Goog-Signature={SIGNATURE}"
    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", lambda uri, *, method="GET": signed)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    sql = tmp_path / "clean.sql"
    sql.write_text("SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8")
    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": CLEAN_HTTPS, "materialize": False}

    with pytest.raises(Exception) as info:
        run_clean(
            "compose_signed_err",
            2026,
            str(root),
            {"sql": str(sql)},
            NoopLogger(),
            base_dir=tmp_path,
            support_cfg=[entry],
            raw_enabled=False,
        )
    message = str(info.value)
    assert SIGNATURE not in message
    assert "X-Goog" not in message


@pytest.mark.policy
def test_log_filter_redige_url_firmati() -> None:
    signed = f"{CLEAN_HTTPS}?X-Goog-Signature={SIGNATURE}"
    record = logging.LogRecord(
        "toolkit.test", logging.WARNING, __file__, 1, "fallito %s", (signed,), None
    )
    assert _RedactUrlsFilter().filter(record) is True
    message = record.getMessage()
    assert SIGNATURE not in message
    assert "X-Goog" not in message
    assert CLEAN_HTTPS in message


@pytest.mark.policy
def test_redazione_forme_codificate_e_amp() -> None:
    base = f"{CLEAN_HTTPS}?X-Goog-Algorithm=G&X-Goog-Signature={SIGNATURE}&token=keep"
    once = quote(base, safe="")
    twice = quote(once, safe="")
    nested = f"https://p.it/?u={once}"
    amp = base.replace("&", "&amp;")
    numeric = base.replace("&", "&#38;")

    for value in (base, once, twice, nested, amp, numeric):
        out = redact_signature_payload(value)
        assert SIGNATURE not in out
        assert "X-Goog" not in out
        assert "X-Goog" not in unquote(unquote(out))
        assert "token=keep" in unquote(unquote(out))


@pytest.mark.contract
def test_render_sql_pair_firma_support_con_trattino(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[str] = []

    def fake_clean_url(uri: str, *, method: str = "GET") -> str:
        seen.append(uri)
        return uri.replace("gs://dataciviclab-clean/", "https://signed.test/") + (
            f"?X-Goog-Signature={SIGNATURE}"
        )

    monkeypatch.setattr("toolkit.core.clean_signing.clean_url", fake_clean_url)
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    _, execution = render_sql_pair(
        "SELECT * FROM read_parquet('{support.my-src.path}')",
        {"support.my-src.path": CLEAN_HTTPS},
    )
    assert seen == [CLEAN_URI]
    assert SIGNATURE in execution
    assert "https://signed.test/src/2026/artifact.parquet" in execution


@pytest.mark.policy
@pytest.mark.parametrize(
    "url",
    [
        CLEAN_HTTPS,
        "gs://dataciviclab-clean/src/2026/artifact.parquet",
    ],
)
def test_render_sql_pair_rifiuta_url_clean_non_firmato(
    monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "on")
    sql = f"SELECT * FROM read_parquet('{url}')"
    with pytest.raises(ValueError, match="non firmato"):
        render_sql_pair(sql, {})
    monkeypatch.setenv("DCL_CLEAN_SIGNING", "off")
    canonical, execution = render_sql_pair(sql, {})
    assert canonical == execution == sql


@pytest.mark.policy
@pytest.mark.parametrize(
    "text",
    [
        "X-Goog-Algorithm=G&X-Goog-Signature=SEGRETO&token=keep",
        "X-Goog-Algorithm=G&amp;X-Goog-Signature=SEGRETO&amp;token=keep",
        "X-Goog-Algorithm=G&#38;X-Goog-Signature=SEGRETO&#38;token=keep",
        "X-Goog-Signature=SEGRETO",
    ],
)
def test_redazione_parametri_isolati(text: str) -> None:
    out = redact_signature_payload(text)
    assert "SEGRETO" not in out
    assert "X-Goog" not in out
    if "token=keep" in text:
        assert "token=keep" in out
