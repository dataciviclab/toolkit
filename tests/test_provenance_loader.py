"""Loader dei sidecar: locale vs remoto, e fallback al sidecar a livello dataset.

Protegge la risoluzione del `metadata.json` del mart multi-anno:
`{slug}/metadata.json` (flat), non `{slug}/{year}/metadata.json`.
"""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from toolkit.cli.inspect import provenance_ops as ops

pytestmark = pytest.mark.contract


def _write(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


# ---------------------------------------------------------------------------
# locale
# ---------------------------------------------------------------------------


def test_locale_prende_il_sidecar_dell_anno(tmp_path):
    _write(tmp_path / "data" / "mart" / "ds" / "2024" / "metadata.json", {"layer": "mart"})
    sides = ops._local_sidecars(SimpleNamespace(root=str(tmp_path)), "ds", 2024, "mart")
    assert sides.metadata == {"layer": "mart"}
    assert sides.dataset_level is False


def test_locale_cade_sul_sidecar_a_livello_dataset(tmp_path):
    _write(
        tmp_path / "data" / "mart" / "ds" / "metadata.json",
        {"layer": "mart_multi_year", "years": [2023, 2024]},
    )
    sides = ops._local_sidecars(SimpleNamespace(root=str(tmp_path)), "ds", 2024, "mart")
    assert sides.metadata is not None
    assert sides.metadata["layer"] == "mart_multi_year"
    assert sides.dataset_level is True


def test_locale_senza_sidecar_ritorna_none(tmp_path):
    sides = ops._local_sidecars(SimpleNamespace(root=str(tmp_path)), "ds", 2024, "mart")
    assert sides.metadata is None
    assert sides.dataset_level is False


def test_locale_non_cade_sul_flat_per_il_clean(tmp_path):
    """Il fallback è solo per mart: un clean flat non esiste."""
    _write(tmp_path / "data" / "mart" / "ds" / "metadata.json", {"layer": "mart"})
    sides = ops._local_sidecars(SimpleNamespace(root=str(tmp_path)), "ds", 2024, "clean")
    assert sides.metadata is None


# ---------------------------------------------------------------------------
# remoto
# ---------------------------------------------------------------------------


def test_remoto_cade_sul_sidecar_flat(monkeypatch):
    from lab_connectors.gcs.paths import resolve

    try:
        resolve("metadata_json_flat", slug="ds")
    except KeyError:
        pytest.skip("pattern 'metadata_json_flat' non ancora in lab-connectors")

    def fake_fetch(_client, url: str):
        if url.endswith("/ds/metadata.json"):
            return {"layer": "mart_multi_year"}
        return None

    monkeypatch.setattr(ops, "_fetch_json", fake_fetch)
    sides = ops._remote_sidecars(object(), "", "ds", 2024, "mart")
    assert sides.metadata == {"layer": "mart_multi_year"}
    assert sides.dataset_level is True
    assert sides.run is None
    assert sides.where.endswith("/ds/metadata.json")


def test_remoto_usa_il_per_anno_quando_esiste(monkeypatch):
    def fake_fetch(_client, url: str):
        if "/ds/2024/metadata.json" in url:
            return {"layer": "mart"}
        return None

    monkeypatch.setattr(ops, "_fetch_json", fake_fetch)
    sides = ops._remote_sidecars(object(), "", "ds", 2024, "mart")
    assert sides.metadata == {"layer": "mart"}
    assert sides.dataset_level is False
