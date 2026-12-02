"""Il lato scrittura della provenienza: cosa finisce in ``metadata.json``.

La catena si può ricostruire solo se il layer che pubblica porta con sé il
ponte al run (``run_id``) e l'origine dei byte (``origin``). Questi due campi
erano assenti: il clean conosceva gli sha256 ma non da dove arrivavano.
"""

from __future__ import annotations

import json

import pytest

from toolkit.clean.run import _clean_metadata_payload, _source_origins

pytestmark = pytest.mark.contract


def _payload(tmp_path, *, run_id=None, origins=None):
    raw = tmp_path / "input_2024.csv"
    raw.write_text("a,b\n1,2\n", encoding="utf-8")
    return _clean_metadata_payload(
        dataset="ds",
        year=2024,
        base_dir=tmp_path,
        root_dir=tmp_path,
        clean_cfg={},
        sql_path_obj=tmp_path / "clean.sql",
        rendered_sql_path=tmp_path / "_run" / "clean_rendered.sql",
        template_ctx={},
        read_mode="auto",
        read_params_source=[],
        read_source_used="",
        read_params_used={},
        input_files=[raw],
        outputs=[],
        run_id=run_id,
        origins=origins,
    )


def test_clean_payload_propaga_run_id(tmp_path):
    payload = _payload(tmp_path, run_id="20261202T000000Z_abcdef12")
    assert payload["run_id"] == "20261202T000000Z_abcdef12"


def test_clean_payload_senza_run_id_non_scrive_il_campo(tmp_path):
    payload = _payload(tmp_path)
    assert "run_id" not in payload


def test_clean_payload_propaga_origin_dell_input(tmp_path):
    payload = _payload(tmp_path, origins={"input_2024.csv": "https://esempio.gov.it/dati.csv"})
    assert payload["inputs"][0]["origin"] == "https://esempio.gov.it/dati.csv"


def test_clean_payload_senza_origin_non_scrive_il_campo(tmp_path):
    payload = _payload(tmp_path)
    assert "origin" not in payload["inputs"][0]


def test_source_origins_legge_il_metadata_del_raw(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "metadata.json").write_text(
        json.dumps(
            {
                "layer": "raw",
                "inputs": [
                    {"file": "a.csv", "sha256": "x", "origin": "https://esempio.gov.it/a.csv"},
                    {"file": "b.csv", "sha256": "y"},
                    "non-un-dict",
                ],
            }
        ),
        encoding="utf-8",
    )
    assert _source_origins(raw_dir) == {"a.csv": "https://esempio.gov.it/a.csv"}


def test_source_origins_ignora_path_locali(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "metadata.json").write_text(
        json.dumps(
            {
                "layer": "raw",
                "inputs": [
                    {"file": "a.csv", "sha256": "x", "origin": str(tmp_path / "a.csv")},
                    {"file": "b.csv", "sha256": "y", "origin": "https://esempio.gov.it/b.csv"},
                ],
            }
        ),
        encoding="utf-8",
    )
    assert _source_origins(raw_dir) == {"b.csv": "https://esempio.gov.it/b.csv"}


def test_source_origins_su_raw_senza_metadata_e_vuoto(tmp_path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    assert _source_origins(raw_dir) == {}
