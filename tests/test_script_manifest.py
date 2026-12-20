"""Test per toolkit.core.script_manifest (helper di scrittura manifest)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit.core.script_manifest import MANIFEST_ENV, write_script_manifest

pytestmark = pytest.mark.contract


def test_write_script_manifest_noop_without_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(MANIFEST_ENV, raising=False)
    assert write_script_manifest(output_rows=1) is None


def test_write_script_manifest_writes_json(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "nested" / "manifest.json"
    monkeypatch.setenv(MANIFEST_ENV, str(target))

    written = write_script_manifest(
        inputs=[{"url": "https://example.test/data.csv", "rows": 3}],
        output_rows=3,
        transformations=[{"op": "select_entries"}],
        source_files=["preprocess.py"],
        warnings=["prova"],
    )

    assert written == target
    payload = json.loads(target.read_text(encoding="utf-8"))
    assert payload == {
        "inputs": [{"url": "https://example.test/data.csv", "rows": 3}],
        "output_rows": 3,
        "transformations": [{"op": "select_entries"}],
        "source_files": ["preprocess.py"],
        "warnings": ["prova"],
    }
