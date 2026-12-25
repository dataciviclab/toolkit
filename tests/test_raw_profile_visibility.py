"""Visibilità dello stato del profilo RAW nel metadata e nel validation gate.

`profile_raw` non solleva quando DuckDB non riesce a leggere il file: cattura,
scrive i warning in `_profile/raw_profile.json` e restituisce zero colonne.
Senza uno stato esplicito il run resta verde e il layer CLEAN legge con i soli
hint dello sniff leggero — misurato sul workspace: 219 profili vuoti su 1480.

Questi test proteggono il contratto: un profilo vuoto è uno stato dichiarato
(`profile.status = failed` + warning nel gate), non un silenzio.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path

import pytest

from toolkit.core.paths import METADATA, RAW_PROFILE, RAW_PROFILE_DIR, layer_year_dir
from toolkit.profile.raw import load_raw_profile_status
from toolkit.raw import run as raw_run
from toolkit.raw.validate import run_raw_validation

LOGGER = logging.getLogger("test.raw.profile")


def _raw_cfg(tmp_path: Path, csv_text: str, *, read_mode: str = "fallback") -> dict:
    src = tmp_path / "input.csv"
    src.write_text(csv_text, encoding="utf-8")
    return {
        "sources": [{"name": "src", "type": "local_file", "args": {"path": str(src)}}],
        "output_policy": "overwrite",
    }, read_mode


def _run(tmp_path: Path, csv_text: str, *, read_mode: str = "fallback") -> dict:
    raw_cfg, mode = _raw_cfg(tmp_path, csv_text, read_mode=read_mode)
    clean_cfg = {"read_mode": mode, "read": {"delim": ";"}}
    raw_run.run_raw(
        "demo",
        2024,
        str(tmp_path),
        raw_cfg,
        LOGGER,
        clean_cfg=clean_cfg,
    )
    out_dir = layer_year_dir(str(tmp_path), "raw", "demo", 2024)
    return json.loads((out_dir / METADATA).read_text())


@pytest.mark.contract
def test_metadata_records_profile_ok(tmp_path: Path):
    metadata = _run(tmp_path, "id;valore\n1;10\n2;20\n")

    assert metadata["profile"]["status"] == "ok"
    assert metadata["profile"]["columns"] == 2
    assert metadata["profile"]["row_count"] == 2


@pytest.mark.contract
def test_metadata_records_profile_failed_and_validation_warns(tmp_path: Path):
    """File che la read config dichiarata non riesce a leggere in strict."""
    metadata = _run(tmp_path, "col1;col2\n1;2;3\n4;5\n", read_mode="strict")

    assert metadata["profile"]["status"] == "failed"
    assert metadata["profile"]["columns"] == 0
    assert any("profile_failed" in w for w in metadata["profile"]["warnings"])

    summary = run_raw_validation(str(tmp_path), "demo", 2024, LOGGER)
    assert any("raw_profile_empty" in w for w in summary["warnings"]), summary["warnings"]
    assert summary["summary"]["profile_status"] == "failed"


@pytest.mark.contract
def test_raw_profile_warnings_surface_in_validation_without_failing(tmp_path: Path):
    """Un warning del profilo compare nel gate RAW ma non rende il run rosso."""
    csv_path = tmp_path / "input.csv"
    csv_path.write_text("titolo report\nvoce;importo\nA;1,5\n", encoding="utf-8")
    raw_cfg = {
        "sources": [{"name": "src", "type": "local_file", "args": {"path": str(csv_path)}}],
        "output_policy": "overwrite",
    }
    clean_cfg = {"read_mode": "fallback", "read": {"delim": ";", "all_varchar": True}}
    raw_run.run_raw("demo", 2024, str(tmp_path), raw_cfg, LOGGER, clean_cfg=clean_cfg)

    summary = run_raw_validation(str(tmp_path), "demo", 2024, LOGGER)

    assert summary["passed"] is True
    assert any("header_preamble_detected" in w for w in summary["warnings"]), summary["warnings"]
    assert summary["summary"]["profile_status"] == "ok"


@pytest.mark.contract
def test_inspect_raw_schema_payload_includes_profile_warnings(tmp_path: Path):
    from tests.helpers import make_config
    from toolkit.domain.inspect_utils import _raw_schema_payload

    root = tmp_path / "root"
    raw_dir = layer_year_dir(str(root), "raw", "demo", 2024)
    raw_dir.mkdir(parents=True)
    (raw_dir / METADATA).write_text(
        json.dumps({"profile_hints": {"file_used": "data.csv", "warnings": []}}),
        encoding="utf-8",
    )
    profile_dir = raw_dir / RAW_PROFILE_DIR
    profile_dir.mkdir(parents=True)
    (profile_dir / RAW_PROFILE).write_text(
        json.dumps(
            {
                "file_used": "data.csv",
                "columns_raw": ["a"],
                "row_count": 2,
                "warnings": ["profile_read_retry: strict read failed, profiled with robust preset"],
            }
        ),
        encoding="utf-8",
    )
    cfg = make_config(root=root, base_dir=root, dataset="demo")

    payload = _raw_schema_payload(cfg, 2024)

    assert any("profile_read_retry" in w for w in payload["warnings"])


@pytest.mark.contract
def test_review_readiness_includes_profile_warnings(tmp_path: Path):
    """`review_readiness` deve propagare i warning del profilo RAW, non solo lo sniff."""
    from toolkit.domain.readiness import review_readiness, summary
    from toolkit.core.paths import layer_year_dir

    proj = tmp_path
    (proj / "sql").mkdir()
    (proj / "sql" / "clean.sql").write_text("select 1 as x", encoding="utf-8")
    config_path = proj / "dataset.yml"
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(proj / "out").as_posix()}"',
                "dataset:",
                '  name: "ds"',
                "  years: [2024]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart: {}",
            ]
        ),
        encoding="utf-8",
    )
    raw_year = layer_year_dir(proj / "out", "raw", "ds", 2024)
    raw_year.mkdir(parents=True)
    (raw_year / "data.csv").write_text("a\n1\n", encoding="utf-8")
    (raw_year / METADATA).write_text(
        json.dumps(
            {
                "primary_output_file": "data.csv",
                "profile_hints": {"file_used": "data.csv", "warnings": []},
            }
        ),
        encoding="utf-8",
    )
    profile_dir = raw_year / RAW_PROFILE_DIR
    profile_dir.mkdir()
    (profile_dir / RAW_PROFILE).write_text(
        json.dumps(
            {
                "file_used": "data.csv",
                "columns_raw": ["a"],
                "row_count": 1,
                "warnings": ["profile_read_retry: strict read failed, profiled with robust preset"],
            }
        ),
        encoding="utf-8",
    )

    s = summary(str(config_path), 2024)
    assert any("profile_read_retry" in w for w in s["layers"]["raw"]["profile_warnings"])
    r = review_readiness(str(config_path), 2024)
    assert any("profile_read_retry" in w for w in r["layers"]["raw"]["profile_warnings"])


@pytest.mark.contract
def test_load_raw_profile_status_missing_profile(tmp_path: Path):
    state = load_raw_profile_status(tmp_path)

    assert state["status"] == "missing"
    assert state["columns"] == 0


@pytest.mark.parametrize(
    ("columns", "expected"),
    [(["a", "b"], "ok"), ([], "failed")],
)
@pytest.mark.contract
def test_load_raw_profile_status_reads_artifact(tmp_path: Path, columns, expected):
    profile_dir = tmp_path / RAW_PROFILE_DIR
    profile_dir.mkdir(parents=True)
    (profile_dir / RAW_PROFILE).write_text(
        json.dumps({"file_used": "x.csv", "columns_raw": columns, "row_count": 3, "warnings": []}),
        encoding="utf-8",
    )

    state = load_raw_profile_status(tmp_path)

    assert state["status"] == expected
    assert state["columns"] == len(columns)
