"""Regressioni per stale: metadati descrittivi, config CLEAN/MART, upstream."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.helpers import write_parquet, write_text
from toolkit.cli.app import app
from toolkit.core.config import load_config
from toolkit.core.metadata import config_hash_for_year
from toolkit.core.paths import layer_year_dir

runner = CliRunner()
pytestmark = [pytest.mark.contract, pytest.mark.policy]


def _make_project(tmp_path: Path) -> tuple[Path, Path]:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "data" / "input.csv", "id,value\n1,10\n2,20\n")
    write_text(
        project / "sql" / "clean.sql",
        "select CAST(id AS INTEGER) as id, CAST(value AS INTEGER) as value from raw_input",
    )
    write_text(
        project / "sql" / "mart_total.sql",
        "select COUNT(*) as n, SUM(value) as total from clean_input",
    )
    cfg_path = project / "dataset.yml"
    write_text(
        cfg_path,
        """
        root: "out"
        dataset:
          name: demo
          years: [2022]
          description: "descrizione originale"
          tags: [demo]
          category: economia
        raw:
          sources:
            - type: local_file
              args:
                path: "data/input.csv"
                filename: "input.csv"
        clean:
          sql: "sql/clean.sql"
          read:
            delim: ","
        mart:
          tables:
            - name: mart_total
              sql: "sql/mart_total.sql"
        """,
    )
    return project, cfg_path


def _run_pipeline(cfg_path: Path) -> None:
    result = runner.invoke(app, ["run", "--config", str(cfg_path)])
    assert result.exit_code == 0, result.output


def _states(cfg_path: Path) -> dict[str, dict]:
    result = runner.invoke(app, ["inspect", "-c", str(cfg_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    return json.loads(result.output)["layers"]


def _add_flat_mart(
    project: Path,
    cfg_path: Path,
    *,
    years: str = "[2022]",
) -> None:
    write_text(
        project / "sql" / "mart_flat.sql",
        "select COUNT(*) as n, SUM(value) as total from clean_input",
    )
    text = cfg_path.read_text(encoding="utf-8")
    old = '    - name: mart_total\n      sql: "sql/mart_total.sql"\n'
    assert old in text
    cfg_path.write_text(
        text.replace(
            old,
            old
            + '    - name: mart_flat\n      sql: "sql/mart_flat.sql"\n'
            + f"      years: {years}\n",
        ),
        encoding="utf-8",
    )


def test_descriptive_metadata_change_does_not_mark_stale(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    text = cfg_path.read_text(encoding="utf-8").replace(
        '  description: "descrizione originale"\n',
        '  description: "descrizione cambiata"\n  notes: "solo descrittivo"\n',
    )
    cfg_path.write_text(text, encoding="utf-8")

    # prova che il vecchio hash dell'intero dataset.yml cambierebbe
    cfg = load_config(str(cfg_path))
    raw_meta = json.loads(
        (layer_year_dir(project / "out", "raw", "demo", 2022) / "metadata.json").read_text()
    )
    assert raw_meta["config_hash"] != config_hash_for_year(cfg.base_dir, 2022)

    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "present"
    assert layers["mart"]["state"] == "present"
    assert layers["raw"]["freshness"]["config"]["status"] == "verified"
    assert layers["clean"]["freshness"]["config"]["status"] == "verified"
    assert layers["mart"]["freshness"]["config"]["status"] == "verified"


def test_clean_sql_change_marks_clean_and_mart_stale_not_raw(tmp_path: Path) -> None:
    _project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    clean_sql = cfg_path.parent / "sql" / "clean.sql"
    clean_sql.write_text(
        "select CAST(id AS INTEGER) as id, CAST(value AS INTEGER) * 2 as value from raw_input",
        encoding="utf-8",
    )
    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "stale"
    assert "operational_config_hash" in layers["clean"]["state_reason"]
    assert layers["clean"]["freshness"]["config"]["status"] == "mismatch"
    assert layers["mart"]["state"] == "stale"
    assert "upstream clean" in layers["mart"]["state_reason"]
    assert layers["mart"]["freshness"]["upstream"]["status"] == "not_verified"


def test_clean_read_config_change_marks_clean_and_mart_stale_not_raw(tmp_path: Path) -> None:
    _project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    cfg_path.write_text(
        cfg_path.read_text(encoding="utf-8").replace('delim: ","', 'delim: ";"'),
        encoding="utf-8",
    )
    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "stale"
    assert "operational_config_hash" in layers["clean"]["state_reason"]
    assert layers["mart"]["state"] == "stale"
    assert "upstream clean" in layers["mart"]["state_reason"]


def test_mart_sql_change_marks_only_mart_stale(tmp_path: Path) -> None:
    _project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    (cfg_path.parent / "sql" / "mart_total.sql").write_text(
        "select COUNT(*) as n, MAX(value) as total from clean_input",
        encoding="utf-8",
    )
    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "present"
    assert layers["mart"]["state"] == "stale"
    assert "operational_config_hash" in layers["mart"]["state_reason"]


def test_upstream_clean_output_change_marks_mart_stale(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    clean_path = project / "out" / "data" / "clean" / "demo" / "2022" / "demo_2022_clean.parquet"
    write_parquet(clean_path, "CREATE TABLE t AS SELECT 1 AS id, 999 AS value")
    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    # C: il parquet clean non corrisponde più al metadata pubblicato (hash/bytes)
    assert layers["clean"]["state"] == "incoherent"
    assert layers["clean"]["publication"]["status"] == "incoherent"
    assert layers["mart"]["state"] == "stale"
    assert "upstream clean" in layers["mart"]["state_reason"]
    assert layers["mart"]["freshness"]["upstream"]["status"] == "not_verified"


def test_upstream_raw_output_change_marks_clean_and_mart_stale(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    raw_path = project / "out" / "data" / "raw" / "demo" / "2022" / "input.csv"
    raw_path.write_text("id,value\n1,50\n2,60\n", encoding="utf-8")
    layers = _states(cfg_path)
    # C: il file raw modificato non corrisponde più al metadata pubblicato
    assert layers["raw"]["state"] == "incoherent"
    assert layers["raw"]["publication"]["status"] == "incoherent"
    assert layers["clean"]["state"] == "stale"
    assert "upstream raw" in layers["clean"]["state_reason"]
    assert layers["mart"]["state"] == "stale"
    assert "upstream clean" in layers["mart"]["state_reason"]


def test_legacy_metadata_state_present_but_freshness_unverified(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    _run_pipeline(cfg_path)
    clean_meta = project / "out" / "data" / "clean" / "demo" / "2022" / "metadata.json"
    payload = json.loads(clean_meta.read_text(encoding="utf-8"))
    payload.pop("operational_config_hash", None)
    clean_meta.write_text(json.dumps(payload), encoding="utf-8")

    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["raw"]["freshness"]["config"]["status"] == "verified"
    assert layers["raw"]["freshness"]["upstream"]["status"] == "not_applicable"
    assert layers["clean"]["state"] == "present"
    assert layers["clean"]["freshness"]["config"]["status"] == "legacy_unverified"
    assert layers["clean"]["freshness"]["upstream"]["status"] == "verified"
    assert layers["clean"]["freshness"]["upstream"]["checked"] == 1
    assert layers["mart"]["state"] == "present"
    assert layers["mart"]["freshness"]["config"]["status"] == "verified"
    assert layers["mart"]["freshness"]["upstream"]["status"] == "verified"

    human = runner.invoke(app, ["inspect", "-c", str(cfg_path), "-y", "2022"])
    assert human.exit_code == 0, human.output
    assert "freshness:" in human.output
    assert "legacy_unverified" in human.output


def test_mixed_mart_flat_sql_change_marks_mart_stale(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    _add_flat_mart(project, cfg_path)
    _run_pipeline(cfg_path)

    layers = _states(cfg_path)
    assert layers["mart"]["state"] == "present"
    assert layers["mart"]["freshness"]["config"]["status"] == "verified"
    assert layers["mart"]["freshness"]["upstream"]["status"] == "verified"

    (project / "sql" / "mart_flat.sql").write_text(
        "select COUNT(*) as n, MAX(value) as total from clean_input",
        encoding="utf-8",
    )
    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "present"
    assert layers["mart"]["state"] == "stale"
    assert layers["mart"]["freshness"]["config"]["status"] == "mismatch"
    reason = layers["mart"]["state_reason"] or ""
    assert "flat" in reason
    assert "operational_config_hash" in reason


def test_mixed_mart_flat_upstream_input_change_marks_mart_stale(tmp_path: Path) -> None:
    project, cfg_path = _make_project(tmp_path)
    text = cfg_path.read_text(encoding="utf-8")
    old = "  years: [2022]\n"
    assert old in text
    cfg_path.write_text(
        text.replace(old, "  years: [2022, 2023]\n", 1),
        encoding="utf-8",
    )
    _add_flat_mart(project, cfg_path, years="[2022, 2023]")
    _run_pipeline(cfg_path)

    clean_2023 = project / "out" / "data" / "clean" / "demo" / "2023" / "demo_2023_clean.parquet"
    write_parquet(clean_2023, "CREATE TABLE t AS SELECT 999 AS id, 999 AS value")

    layers = _states(cfg_path)
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "present"
    assert layers["mart"]["state"] == "stale"
    assert layers["mart"]["freshness"]["config"]["status"] == "verified"
    assert layers["mart"]["freshness"]["upstream"]["status"] == "mismatch"
    reason = layers["mart"]["state_reason"] or ""
    assert "flat" in reason
    assert "upstream input" in reason
