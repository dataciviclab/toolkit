"""Test del fingerprint delle fonti RAW (``raw.sources[].freshness``).

Protegge:
- le regole di confronto dei validatori HTTP (ETag forte, Last-Modified debole,
  "senza validatori non si indovina");
- il riuso dei file già scritti: skip del download (``probe``) e skip della
  riscrittura a byte identici (``content``), che con ``output_policy:
  versioned`` duplicava il raw a ogni run;
- il fail-fast di config: ``freshness`` su un tipo senza validatori è un
  errore al load, non un'opzione inerte.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from toolkit.core.config import RawSourceConfig
from toolkit.core.exceptions import DownloadError
from toolkit.raw import freshness

CSV_V1 = b"comune,popolazione\nRoma,2748109\nMilano,1371498\n"
CSV_V2 = b"comune,popolazione\nRoma,2749039\nMilano,1371498\n"

ETAG_V1 = {
    "url": "https://x/dati.csv",
    "final_url": "https://x/dati.csv",
    "status_code": 200,
    "content_length": len(CSV_V1),
    "etag": '"v1"',
    "last_modified": "Tue, 01 Dec 2026 06:00:00 GMT",
}


def _sha256(payload: bytes) -> str:
    import hashlib

    return hashlib.sha256(payload).hexdigest()


# ── confronto validatori ────────────────────────────────────────────────


@pytest.mark.pure_unit
class TestFingerprintsMatch:
    @pytest.mark.pure_unit
    def test_etag_wins(self):
        prev = {**ETAG_V1, "last_modified": "old"}
        assert freshness.fingerprints_match(prev, ETAG_V1) is True
        assert freshness.fingerprints_match({**ETAG_V1, "etag": '"v0"'}, ETAG_V1) is False

    @pytest.mark.pure_unit
    def test_last_modified_plus_length(self):
        prev = {"last_modified": ETAG_V1["last_modified"], "content_length": 10}
        curr = {"last_modified": ETAG_V1["last_modified"], "content_length": 10}
        assert freshness.fingerprints_match(prev, curr) is True
        assert freshness.fingerprints_match(prev, {**curr, "content_length": 11}) is False
        assert freshness.fingerprints_match(prev, {**curr, "last_modified": "other"}) is False

    @pytest.mark.pure_unit
    def test_last_modified_without_length_is_weak_but_used(self):
        prev = {"last_modified": "Mon, 30 Nov 2026 10:00:00 GMT"}
        assert freshness.fingerprints_match(prev, dict(prev)) is True

    @pytest.mark.pure_unit
    def test_no_validators_never_matches(self):
        """Senza ETag né Last-Modified si scarica: 'non lo so' ≠ 'invariato'."""
        no_validators = {"status_code": 200, "content_length": 10}
        assert freshness.fingerprints_match(no_validators, no_validators) is False
        assert freshness.fingerprints_match(None, ETAG_V1) is False
        assert freshness.fingerprints_match(ETAG_V1, None) is False


@pytest.mark.pure_unit
class TestProbeFingerprint:
    @pytest.mark.pure_unit
    def test_type_without_probe_returns_none(self):
        assert freshness.probe_fingerprint("sdmx", {}, {"flow": "X"}) is None
        assert freshness.probe_fingerprint("sparql", {}, {"endpoint": "https://x"}) is None

    @pytest.mark.pure_unit
    def test_http_file_returns_validators(self, monkeypatch):
        monkeypatch.setattr(freshness, "probe_url_headers", lambda *a, **k: dict(ETAG_V1))
        fp = freshness.probe_fingerprint("http_file", {}, {"url": "https://x/dati.csv"})
        assert fp is not None
        assert fp["etag"] == '"v1"'
        assert fp["content_length"] == len(CSV_V1)

    @pytest.mark.pure_unit
    def test_probe_error_is_not_fatal(self, monkeypatch):
        def _boom(*a, **k):
            raise RuntimeError("HEAD failed")

        monkeypatch.setattr(freshness, "probe_url_headers", _boom)
        assert freshness.probe_fingerprint("http_file", {}, {"url": "https://x/dati.csv"}) is None

    @pytest.mark.pure_unit
    def test_non_200_returns_none(self, monkeypatch):
        monkeypatch.setattr(
            freshness, "probe_url_headers", lambda *a, **k: {**ETAG_V1, "status_code": 403}
        )
        assert freshness.probe_fingerprint("http_file", {}, {"url": "https://x/dati.csv"}) is None


@pytest.mark.pure_unit
class TestSourceHash:
    """L'impronta copre la fonte, non il dataset.yml intero."""

    def _hash(self, **over):
        base = {
            "stype": "http_file",
            "args": {"url": "https://x/dati.csv", "filename": "dati.csv"},
            "extractor": None,
            "client": {},
            "output_policy": "versioned",
        }
        return freshness.source_hash(**{**base, **over})

    @pytest.mark.pure_unit
    def test_stable_for_the_same_source(self):
        assert self._hash() == self._hash()

    @pytest.mark.pure_unit
    def test_changes_with_args(self):
        assert self._hash() != self._hash(args={"url": "https://x/altro.csv"})

    @pytest.mark.pure_unit
    def test_changes_with_extractor(self):
        assert self._hash() != self._hash(extractor={"type": "unzip_first_csv"})

    @pytest.mark.pure_unit
    def test_changes_with_type_and_policy(self):
        assert self._hash() != self._hash(stype="ckan")
        assert self._hash() != self._hash(output_policy="overwrite")

    @pytest.mark.pure_unit
    def test_ignores_path_objects_in_args(self, tmp_path: Path):
        """`local_file` passa PosixPath: il JSON deve restare canonico."""
        assert self._hash(args={"path": tmp_path}) == self._hash(args={"path": tmp_path})


@pytest.mark.pure_unit
class TestReusableFiles:
    @pytest.mark.pure_unit
    def test_all_files_present(self, tmp_path: Path):
        (tmp_path / "a.csv").write_bytes(CSV_V1)
        state = {"files": [{"file": "a.csv", "bytes": 1, "sha256": "x"}]}
        assert freshness.reusable_files(state, tmp_path) == state["files"]

    @pytest.mark.pure_unit
    def test_one_missing_file_invalidates_the_whole_source(self, tmp_path: Path):
        (tmp_path / "a.csv").write_bytes(CSV_V1)
        state = {"files": [{"file": "a.csv"}, {"file": "b.csv"}]}
        assert freshness.reusable_files(state, tmp_path) is None

    @pytest.mark.pure_unit
    def test_no_state(self, tmp_path: Path):
        assert freshness.reusable_files(None, tmp_path) is None
        assert freshness.reusable_files({"files": []}, tmp_path) is None


# ── contratto config ────────────────────────────────────────────────────


@pytest.mark.contract
def test_freshness_round_trip_on_probe_capable_type():
    src = RawSourceConfig.from_dict(
        {
            "name": "anag",
            "type": "http_file",
            "freshness": "probe",
            "args": {"url": "https://x/dati.csv"},
        }
    )
    assert src.freshness == "probe"
    assert src.to_dict()["freshness"] == "probe"


@pytest.mark.policy
def test_freshness_on_type_without_validators_fails_at_load():
    """Un'opzione inerte in silenzio è peggio di un errore: sdmx non ha HEAD."""
    with pytest.raises(ValueError, match="non espone validatori"):
        RawSourceConfig.from_dict(
            {"name": "x", "type": "sdmx", "freshness": "probe", "args": {"flow": "X"}}
        )


@pytest.mark.policy
def test_unknown_freshness_mode_fails_at_load():
    with pytest.raises(ValueError, match="freshness must be one of"):
        RawSourceConfig.from_dict(
            {"name": "x", "type": "http_file", "freshness": "etag", "args": {"url": "https://x"}}
        )


@pytest.mark.contract
def test_probe_capability_is_declared_in_the_source_catalog():
    from toolkit.core.source_types import contract_source_types, supports_probe

    assert supports_probe("http_file") is True
    assert supports_probe("sdmx") is False
    probe_types = {entry["type"] for entry in contract_source_types() if entry.get("probe")}
    assert probe_types == {"http_file"}


# ── run_raw: riuso end-to-end ───────────────────────────────────────────


def _config(*, freshness_mode: str | None, policy: str = "versioned") -> dict:
    source: dict = {
        "name": "anag",
        "type": "http_file",
        "primary": True,
        "args": {"url": "https://x/dati.csv", "filename": "dati.csv"},
    }
    if freshness_mode:
        source["freshness"] = freshness_mode
    return {"output_policy": policy, "sources": [source]}


def _raw_dir(root: Path) -> Path:
    return root / "data" / "raw" / "ds" / "2026"


def _run(root: Path, cfg: dict, *, base_dir: Path | None = None) -> dict:
    from toolkit.raw import run as raw_run

    return raw_run.run_raw("ds", 2026, str(root), cfg, logging.getLogger("t"), base_dir=base_dir)


def _metadata(root: Path) -> dict:
    return json.loads((_raw_dir(root) / "metadata.json").read_text(encoding="utf-8"))


@pytest.fixture
def fetch(monkeypatch):
    """Fetch stub: byte serviti dal test, contatore delle chiamate."""
    from toolkit.raw import run as raw_run

    calls: list[str] = []
    payload = {"data": CSV_V1}

    def _fake(stype, client, formatted_args, **kwargs):
        calls.append(str(formatted_args.get("url")))
        return payload["data"], str(formatted_args.get("url"))

    monkeypatch.setattr(raw_run, "_fetch_payload", _fake)
    return {"calls": calls, "payload": payload}


@pytest.mark.policy
def test_probe_unchanged_skips_download_and_keeps_the_file(tmp_path: Path, fetch, monkeypatch):
    """Validatori invariati → nessun download, file intatto, stato registrato."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    first = _run(tmp_path, _config(freshness_mode="probe"))
    assert first["reused_sources"] == []
    target = _raw_dir(tmp_path) / "dati.csv"
    before = target.read_bytes()

    def _no_fetch(*a, **k):  # il secondo run non deve scaricare
        raise AssertionError("download eseguito con fingerprint invariato")

    monkeypatch.setattr(raw_run, "_fetch_payload", _no_fetch)
    second = _run(tmp_path, _config(freshness_mode="probe"))

    assert second["reused_sources"] == [{"source": "anag", "basis": "probe"}]
    assert target.read_bytes() == before
    assert sorted(p.name for p in _raw_dir(tmp_path).glob("dati*.csv")) == ["dati.csv"]
    state = _metadata(tmp_path)["fingerprints"]["anag"]
    assert state["status"] == "unchanged"
    assert state["basis"] == "probe"
    assert state["content_sha256"] == _sha256(CSV_V1)


@pytest.mark.policy
def test_probe_changed_refetches(tmp_path: Path, fetch, monkeypatch):
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"))

    fetch["payload"]["data"] = CSV_V2
    changed = {**ETAG_V1, "etag": '"v2"', "content_length": len(CSV_V2)}
    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(changed))
    result = _run(tmp_path, _config(freshness_mode="probe"))

    assert result["reused_sources"] == []
    assert len(fetch["calls"]) == 2
    state = _metadata(tmp_path)["fingerprints"]["anag"]
    assert state["status"] == "fetched"
    assert state["probe"]["etag"] == '"v2"'


@pytest.mark.policy
def test_probe_unchanged_but_file_missing_refetches(tmp_path: Path, fetch, monkeypatch):
    """Lo stato senza l'artefatto non è riusabile: il raw è locale, non su GCS."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"))
    (_raw_dir(tmp_path) / "dati.csv").unlink()

    result = _run(tmp_path, _config(freshness_mode="probe"))
    assert result["reused_sources"] == []
    assert len(fetch["calls"]) == 2
    assert (_raw_dir(tmp_path) / "dati.csv").is_file()


@pytest.mark.policy
def test_probe_failure_falls_back_to_download(tmp_path: Path, fetch, monkeypatch):
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"))

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: None)
    result = _run(tmp_path, _config(freshness_mode="probe"))
    # Il download avviene (probe inutilizzabile), ma i byte sono identici:
    # il file non viene riscritto. Il `basis` dice quale dei due è successo.
    assert len(fetch["calls"]) == 2
    assert result["reused_sources"] == [{"source": "anag", "basis": "content"}]


@pytest.mark.policy
def test_identical_bytes_do_not_duplicate_versioned_output(tmp_path: Path, fetch):
    """Nessun opt-in: byte identici → nessun `dati_1.csv` (era la copia a ogni run)."""
    first = _run(tmp_path, _config(freshness_mode=None))
    second = _run(tmp_path, _config(freshness_mode=None))

    assert first["reused_sources"] == []
    assert second["reused_sources"] == [{"source": "anag", "basis": "content"}]
    assert sorted(p.name for p in _raw_dir(tmp_path).glob("dati*.csv")) == ["dati.csv"]
    state = _metadata(tmp_path)["fingerprints"]["anag"]
    assert state["status"] == "unchanged"
    assert state["basis"] == "content"


@pytest.mark.policy
def test_changed_bytes_write_a_new_version(tmp_path: Path, fetch):
    _run(tmp_path, _config(freshness_mode=None))
    fetch["payload"]["data"] = CSV_V2
    result = _run(tmp_path, _config(freshness_mode=None))

    assert result["reused_sources"] == []
    assert sorted(p.name for p in _raw_dir(tmp_path).glob("dati*.csv")) == [
        "dati.csv",
        "dati_1.csv",
    ]
    assert _metadata(tmp_path)["fingerprints"]["anag"]["status"] == "fetched"


@pytest.mark.policy
def test_source_config_change_invalidates_the_fingerprint(tmp_path: Path, fetch, monkeypatch):
    """Args diversi (es. filename) → il file precedente non è riusabile."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"))

    changed = _config(freshness_mode="probe")
    changed["sources"][0]["args"]["filename"] = "dati_v2.csv"
    result = _run(tmp_path, changed)

    assert result["reused_sources"] == []
    assert len(fetch["calls"]) == 2


@pytest.mark.policy
def test_config_outside_the_source_does_not_invalidate(tmp_path: Path, fetch, monkeypatch):
    """Cambiare clean/mart (o abilitare ``freshness``) non tocca il raw."""
    from toolkit.raw import run as raw_run

    (tmp_path / "dataset.yml").write_text("clean: {sql: sql/clean.sql}\n", encoding="utf-8")
    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    first = _run(tmp_path, _config(freshness_mode=None), base_dir=tmp_path)
    assert first["reused_sources"] == []

    # La config del dataset cambia fuori dal blocco raw e si abilita `probe`:
    # il file non va riscritto né duplicato.
    (tmp_path / "dataset.yml").write_text(
        "clean: {sql: sql/clean.sql, required_columns: [x]}\n", encoding="utf-8"
    )
    second = _run(tmp_path, _config(freshness_mode="probe"), base_dir=tmp_path)

    assert second["reused_sources"] == [{"source": "anag", "basis": "content"}]
    assert sorted(p.name for p in _raw_dir(tmp_path).glob("dati*.csv")) == ["dati.csv"]


@pytest.mark.policy
def test_sample_mode_never_reuses(tmp_path: Path, fetch):
    """Un campione troncato non è confrontabile: mai riuso."""
    cfg = _config(freshness_mode=None)
    _run(tmp_path, cfg)
    result = _run(tmp_path, cfg)
    assert result["reused_sources"] == [{"source": "anag", "basis": "content"}]

    from toolkit.raw import run as raw_run

    sampled = raw_run.run_raw(
        "ds",
        2026,
        str(tmp_path),
        cfg,
        logging.getLogger("t"),
        sample_bytes=10,
    )
    assert sampled["reused_sources"] == []


@pytest.mark.policy
def test_profile_is_reused_when_nothing_changed(tmp_path: Path, fetch, monkeypatch):
    """Il profilo è deterministico da file + config: rigenerarlo è costo puro."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    first = _run(tmp_path, _config(freshness_mode="probe"))
    assert first["output_rows"] == 2
    assert first["col_count"] == 2

    calls: list[int] = []
    real_profile = raw_run.profile_raw

    def _counting(*args, **kwargs):
        calls.append(1)
        return real_profile(*args, **kwargs)

    monkeypatch.setattr(raw_run, "profile_raw", _counting)
    second = _run(tmp_path, _config(freshness_mode="probe"))

    assert calls == []
    assert second["output_rows"] == first["output_rows"]
    assert second["col_count"] == first["col_count"]
    assert _metadata(tmp_path)["profile"]["reused"] is True


@pytest.mark.policy
@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(lambda m: m["profile"].update(status="failed"), id="profilo-fallito"),
        pytest.param(lambda m: m.update(toolkit_version="0.0.1"), id="toolkit-diverso"),
    ],
)
def test_profile_guards_force_regeneration(tmp_path: Path, fetch, monkeypatch, mutate):
    """Un profilo ``failed`` o di un'altra versione non si eredita."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"))

    meta_path = _raw_dir(tmp_path) / "metadata.json"
    meta = _metadata(tmp_path)
    mutate(meta)
    meta_path.write_text(json.dumps(meta), encoding="utf-8")

    calls: list[int] = []
    real_profile = raw_run.profile_raw
    monkeypatch.setattr(
        raw_run, "profile_raw", lambda *a, **k: (calls.append(1), real_profile(*a, **k))[1]
    )
    _run(tmp_path, _config(freshness_mode="probe"))

    assert calls == [1]


@pytest.mark.policy
def test_profile_regenerated_when_dataset_config_changes(tmp_path: Path, fetch, monkeypatch):
    """`clean.read` entra nel profilo: se il dataset.yml cambia, si riprofila."""
    from toolkit.raw import run as raw_run

    (tmp_path / "dataset.yml").write_text("schema_version: 1\n", encoding="utf-8")
    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))
    _run(tmp_path, _config(freshness_mode="probe"), base_dir=tmp_path)

    (tmp_path / "dataset.yml").write_text("schema_version: 2\n", encoding="utf-8")

    calls: list[int] = []
    real_profile = raw_run.profile_raw
    monkeypatch.setattr(
        raw_run, "profile_raw", lambda *a, **k: (calls.append(1), real_profile(*a, **k))[1]
    )
    result = _run(tmp_path, _config(freshness_mode="probe"), base_dir=tmp_path)

    # Il raw resta riusato (la config della *fonte* non è cambiata), il
    # profilo no: la sua chiave è il dataset.yml intero.
    assert result["reused_sources"] == [{"source": "anag", "basis": "probe"}]
    assert calls == [1]


@pytest.mark.policy
def test_download_error_is_not_swallowed_by_freshness(tmp_path: Path, monkeypatch):
    """La probe non deve mai mascherare un errore reale della fonte."""
    from toolkit.raw import run as raw_run

    monkeypatch.setattr(raw_run, "probe_fingerprint", lambda *a, **k: dict(ETAG_V1))

    def _boom(*a, **k):
        raise DownloadError("HTTP 404")

    monkeypatch.setattr(raw_run, "_fetch_payload", _boom)
    with pytest.raises(DownloadError):
        _run(tmp_path, _config(freshness_mode="probe"))
