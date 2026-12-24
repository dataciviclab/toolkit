"""Cache dei support `external` — materializzazione full-file con fingerprint.

Il compose legge gli artefatti pubblicati; in un loop locale lo stesso file
viene letto a ogni run. La cache usa la stessa decisione del RAW (ADR-007):
una HEAD per i validatori, riuso del file se coincidono, un download se no.

Nessuna rete esterna: un HTTP server locale serve il parquet e conta HEAD/GET.
"""

from __future__ import annotations

import functools
import hashlib
import http.server
import json
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

from toolkit.cli.app import app
from toolkit.core.config import load_config
from toolkit.clean.run import run_clean
from toolkit.core.support import (
    canonical_external_uri,
    external_cache_path,
    external_cache_state_path,
    resolve_support_payloads,
)
from toolkit.domain.support import materialize_external, resolve_and_run_support
from tests.helpers import NoopLogger, write_parquet
from tests.helpers_assert_paths import assert_no_absolute_paths


class _CountingHandler(http.server.SimpleHTTPRequestHandler):
    head_count = 0
    get_count = 0

    def do_HEAD(self) -> None:  # noqa: N802 — API http.server
        type(self).head_count += 1
        super().do_HEAD()

    def do_GET(self) -> None:  # noqa: N802 — API http.server
        type(self).get_count += 1
        super().do_GET()

    def log_message(self, *args: object) -> None:  # noqa: D102 — silenzia il server
        return None


@pytest.fixture
def served(tmp_path: Path) -> Iterator[tuple[str, Path]]:
    """Server HTTP locale su ``tmp_path/serve`` → ``(base_url, serve_dir)``."""
    serve_dir = tmp_path / "serve"
    serve_dir.mkdir()
    write_parquet(serve_dir / "artifact.parquet", "CREATE TABLE t AS SELECT 1 AS id")

    _CountingHandler.head_count = 0
    _CountingHandler.get_count = 0
    handler = functools.partial(_CountingHandler, directory=str(serve_dir))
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


def _entry(url: str, *, materialize: bool = True) -> dict:
    return {"name": "src", "type": "external", "uri": url, "materialize": materialize}


def _materialize(entry: dict, root: Path, *, refresh: bool = False) -> list[Path]:
    return materialize_external(entry, root=root, refresh=refresh, logger=NoopLogger())


@pytest.mark.contract
def test_first_run_downloads_once_and_writes_state(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    written = _materialize(_entry(url), root)

    target = external_cache_path(root, url)
    assert written == [target]
    assert target.is_file()
    assert _CountingHandler.get_count == 1
    state = json.loads(external_cache_state_path(root, url).read_text())
    assert state["probe"]["url"] == url
    assert state["status"] == "fetched"
    assert state["content_sha256"]
    assert state["content_bytes"] == target.stat().st_size


@pytest.mark.contract
def test_second_run_reuses_without_download(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    _materialize(_entry(url), root)
    gets_after_first = _CountingHandler.get_count
    heads_after_first = _CountingHandler.head_count

    _materialize(_entry(url), root)

    assert _CountingHandler.get_count == gets_after_first
    assert _CountingHandler.head_count > heads_after_first
    state = json.loads(external_cache_state_path(root, url).read_text())
    assert state["status"] == "unchanged"
    assert state["basis"] == "probe"


@pytest.mark.contract
def test_changed_source_redownloads(served, tmp_path: Path) -> None:
    base, serve_dir = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    _materialize(_entry(url), root)
    gets_after_first = _CountingHandler.get_count

    # Contenuto diverso (size diversa): Last-Modified da solo non basta.
    write_parquet(
        serve_dir / "artifact.parquet",
        "CREATE TABLE t AS SELECT 1 AS id, 'nuovo' AS label",
    )
    _materialize(_entry(url), root)

    assert _CountingHandler.get_count == gets_after_first + 1


@pytest.mark.policy
def test_refresh_forces_download(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    _materialize(_entry(url), root)
    gets_after_first = _CountingHandler.get_count

    _materialize(_entry(url), root, refresh=True)

    assert _CountingHandler.get_count == gets_after_first + 1


@pytest.mark.policy
def test_missing_cached_file_redownloads(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    _materialize(_entry(url), root)
    gets_after_first = _CountingHandler.get_count
    external_cache_path(root, url).unlink()

    _materialize(_entry(url), root)

    assert _CountingHandler.get_count == gets_after_first + 1
    assert external_cache_path(root, url).is_file()


@pytest.mark.contract
def test_resolution_prefers_cache_only_when_materialized(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"

    payload = resolve_support_payloads([_entry(url)], require_exists=False, root=root)[0]
    assert payload["path"] == url

    _materialize(_entry(url), root)
    cached = str(external_cache_path(root, url))
    payload = resolve_support_payloads([_entry(url)], require_exists=False, root=root)[0]
    assert payload["path"] == cached

    # Senza `materialize` la cache non viene usata, anche se il file esiste.
    payload = resolve_support_payloads(
        [_entry(url, materialize=False)], require_exists=False, root=root
    )[0]
    assert payload["path"] == url


def _config_with_external(base_dir: Path, url: str, *, support_cache: bool) -> Path:
    base_dir.mkdir(parents=True, exist_ok=True)
    (base_dir / "raw.csv").write_text("x\n1\n", encoding="utf-8")
    path = base_dir / "dataset.yml"
    path.write_text(
        "\n".join(
            [
                f'root: "{(base_dir / "out").as_posix()}"',
                "dataset:",
                '  name: "compose_cache"',
                "  years: [2026]",
                f"support_cache: {'true' if support_cache else 'false'}",
                "raw:",
                "  sources:",
                "    - type: local_file",
                "      args:",
                '        path: "raw.csv"',
                '        filename: "raw.csv"',
                "support:",
                '  - name: "src"',
                "    type: external",
                f'    uri: "{url}"',
                "clean:",
                '  sql: "sql/clean.sql"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


@pytest.mark.policy
def test_support_cache_default_applies_to_external(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"

    on = load_config(str(_config_with_external(tmp_path / "on", url, support_cache=True)))
    assert on.support[0]["materialize"] is True

    off = load_config(str(_config_with_external(tmp_path / "off", url, support_cache=False)))
    assert off.support[0]["materialize"] is False


@pytest.mark.contract
def test_materialized_external_metadata_keeps_url_origin(served, tmp_path: Path) -> None:
    """La provenienza usa l'URL, non il path della cache; sha dal sidecar."""
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": url, "materialize": True}
    materialize_external(entry, root=root, logger=NoopLogger())
    state = json.loads(external_cache_state_path(root, url).read_text())

    sql = tmp_path / "clean.sql"
    sql.write_text("SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8")
    run_clean(
        "compose_cache",
        2026,
        str(root),
        {"sql": str(sql)},
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[entry],
        raw_enabled=False,
    )

    metadata = json.loads(
        (root / "data" / "clean" / "compose_cache" / "2026" / "metadata.json").read_text()
    )
    assert len(metadata["inputs"]) == 1
    support_input = metadata["inputs"][0]
    assert support_input["origin"] == url
    assert support_input["file"] == "artifact.parquet"
    assert support_input["sha256"] == state["content_sha256"]
    assert support_input["bytes"] == state["content_bytes"]
    assert_no_absolute_paths(metadata, root)


@pytest.mark.contract
def test_corrupted_cache_redownloads(served, tmp_path: Path) -> None:
    """Corruzione a pari size: i validatori non la vedono, il checksum locale sì."""
    base, _ = served
    url = f"{base}/artifact.parquet"
    root = tmp_path / "out"
    _materialize(_entry(url), root)
    gets_after_first = _CountingHandler.get_count

    target = external_cache_path(root, url)
    target.write_bytes(b"x" * target.stat().st_size)
    _materialize(_entry(url), root)

    assert _CountingHandler.get_count == gets_after_first + 1


@pytest.mark.smoke
def test_run_clean_reads_materialized_file(served, tmp_path: Path, runner) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    cfg_path = _config_with_external(tmp_path, url, support_cache=True)
    (tmp_path / "sql").mkdir(exist_ok=True)
    (tmp_path / "sql" / "clean.sql").write_text(
        "SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8"
    )

    raw = runner.invoke(app, ["run", "raw", "--config", str(cfg_path)])
    assert raw.exit_code == 0, raw.output

    first = runner.invoke(app, ["run", "clean", "--config", str(cfg_path)])
    assert first.exit_code == 0, first.output
    assert _CountingHandler.get_count == 1

    second = runner.invoke(app, ["run", "clean", "--config", str(cfg_path)])
    assert second.exit_code == 0, second.output
    assert _CountingHandler.get_count == 1, second.output

    refreshed = runner.invoke(app, ["run", "clean", "--config", str(cfg_path), "--refresh-support"])
    assert refreshed.exit_code == 0, refreshed.output
    assert _CountingHandler.get_count == 2, refreshed.output


@pytest.mark.policy
def test_smoke_skips_materialization(served, tmp_path: Path) -> None:
    base, _ = served
    url = f"{base}/artifact.parquet"
    cfg = load_config(str(_config_with_external(tmp_path, url, support_cache=True)))

    status = resolve_and_run_support(
        cfg,
        logger=NoopLogger(),
        dry_run=False,
        smoke=True,
        sample_rows=None,
        sample_bytes=None,
        sample_mode=True,
        refresh=False,
        run_year_fn=lambda *args, **kwargs: None,
        load_cfg_fn=lambda *args, **kwargs: None,
    )

    assert status == "passed"
    assert _CountingHandler.get_count == 0
    assert not external_cache_path(cfg.root, url).exists()


@pytest.mark.contract
@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (
            "gs://dataciviclab-clean/demo/2024/file.parquet",
            "gs://dataciviclab-clean/demo/2024/file.parquet",
        ),
        (
            "https://storage.googleapis.com/dataciviclab-clean/demo/file.parquet"
            "?X-Goog-Signature=abc&X-Goog-Date=20261224T100000Z",
            "gs://dataciviclab-clean/demo/file.parquet",
        ),
        (
            "https://dataciviclab-clean.storage.googleapis.com/demo/file.parquet"
            "?X-Goog-Signature=def",
            "gs://dataciviclab-clean/demo/file.parquet",
        ),
        (
            "http://127.0.0.1:8000/artifact.parquet",
            "http://127.0.0.1:8000/artifact.parquet",
        ),
        (
            "https://raw.githubusercontent.com/dataciviclab/repo/main/file.parquet",
            "https://raw.githubusercontent.com/dataciviclab/repo/main/file.parquet",
        ),
    ],
)
def test_canonical_external_uri(url: str, expected: str) -> None:
    assert canonical_external_uri(url) == expected


@pytest.mark.contract
def test_url_firmati_diversi_stesso_oggetto_riusano_cache(monkeypatch, tmp_path: Path) -> None:
    """La chiave è l'URI canonico: due URL firmati diversi riusano un file solo."""
    root = tmp_path / "out"
    base = "gs://dataciviclab-clean/demo/2024/file.parquet"
    signed_1 = (
        "https://storage.googleapis.com/dataciviclab-clean/demo/2024/file.parquet"
        "?X-Goog-Signature=aaa&X-Goog-Date=20261224T100000Z"
    )
    signed_2 = (
        "https://storage.googleapis.com/dataciviclab-clean/demo/2024/file.parquet"
        "?X-Goog-Signature=bbb&X-Goog-Date=20261224T110000Z"
    )
    probes: list[str] = []
    downloads: list[str] = []

    def fake_probe(_stype, _client, args, **_kwargs):
        probes.append(args["url"])
        return {
            "url": args["url"],
            "final_url": args["url"],
            "status_code": 200,
            "content_length": 4,
            "etag": '"etag-1"',
            "last_modified": None,
        }

    def fake_download(url: str, target: Path) -> tuple[str, int]:
        downloads.append(url)
        data = b"abcd"
        target.write_bytes(data)
        return hashlib.sha256(data).hexdigest(), len(data)

    monkeypatch.setattr("toolkit.domain.support.probe_fingerprint", fake_probe)
    monkeypatch.setattr("toolkit.domain.support._download_to_file", fake_download)

    entry_1 = {"name": "src", "type": "external", "uri": signed_1, "materialize": True}
    entry_2 = dict(entry_1, uri=signed_2)
    out_1 = materialize_external(entry_1, root=root, logger=NoopLogger())
    state_path = external_cache_state_path(root, signed_1)
    state_1 = json.loads(state_path.read_text())
    out_2 = materialize_external(entry_2, root=root, logger=NoopLogger())
    state_2 = json.loads(state_path.read_text())

    assert out_1 == out_2 == [external_cache_path(root, base)]
    assert downloads == [signed_1]
    assert probes == [signed_1, signed_2]
    assert external_cache_path(root, signed_1) == external_cache_path(root, signed_2)
    assert state_2["origin"] == base
    assert state_2["probe"]["url"] == base
    assert state_2["probe"]["final_url"] == base
    assert state_2["status"] == "unchanged"
    assert state_2["content_sha256"] == state_1["content_sha256"]
    assert state_2["content_bytes"] == 4
    assert state_2["source_hash"] == state_1["source_hash"]
    assert len(list((root / "data" / "support" / "_external").iterdir())) == 1


@pytest.mark.contract
def test_clean_metadata_con_url_firmato_usa_origine_canonica(monkeypatch, tmp_path: Path) -> None:
    serve_dir = tmp_path / "serve"
    serve_dir.mkdir()
    parquet = serve_dir / "artifact.parquet"
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS id")
    data = parquet.read_bytes()
    base = "gs://dataciviclab-clean/src/2026/artifact.parquet"
    signed = (
        "https://storage.googleapis.com/dataciviclab-clean/src/2026/artifact.parquet"
        "?X-Goog-Signature=ccc"
    )

    def fake_probe(_stype, _client, args, **_kwargs):
        return {
            "url": args["url"],
            "final_url": args["url"],
            "status_code": 200,
            "content_length": len(data),
            "etag": '"etag-1"',
            "last_modified": None,
        }

    def fake_download(_url: str, target: Path) -> tuple[str, int]:
        target.write_bytes(data)
        return hashlib.sha256(data).hexdigest(), len(data)

    monkeypatch.setattr("toolkit.domain.support.probe_fingerprint", fake_probe)
    monkeypatch.setattr("toolkit.domain.support._download_to_file", fake_download)
    root = tmp_path / "out"
    entry = {"name": "src", "type": "external", "uri": signed, "materialize": True}
    materialize_external(entry, root=root, logger=NoopLogger())

    sql = tmp_path / "clean.sql"
    sql.write_text("SELECT * FROM read_parquet('{support.src.path}')", encoding="utf-8")
    run_clean(
        "compose_cache",
        2026,
        str(root),
        {"sql": str(sql)},
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[entry],
        raw_enabled=False,
    )
    metadata = json.loads(
        (root / "data" / "clean" / "compose_cache" / "2026" / "metadata.json").read_text()
    )
    support_input = metadata["inputs"][0]
    assert support_input["origin"] == base
    assert support_input["file"] == "artifact.parquet"
    assert support_input["sha256"] == hashlib.sha256(data).hexdigest()
    assert support_input["bytes"] == len(data)
    assert_no_absolute_paths(metadata, root)
