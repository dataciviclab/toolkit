"""Test contratto della CLI ``toolkit profile config``."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.helpers import write_parquet, write_text
from toolkit.cli.app import app

runner = CliRunner()
pytestmark = [pytest.mark.contract]


def _parquet(path: Path, sql: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(path, sql)


def _project(tmp_path: Path) -> tuple[Path, Path]:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_year.sql", "select * from clean_input")
    write_text(project / "sql" / "mart_multi.sql", "select * from clean_input")
    raw_dir = project / "out" / "data" / "raw" / "demo" / "2022"
    raw_dir.mkdir(parents=True)
    (raw_dir / "dati.csv").write_text("id;value\n1;10\n2;20\n", encoding="utf-8")
    _parquet(
        project / "out" / "data" / "clean" / "demo" / "2022" / "demo_2022_clean.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 10.0), (2, 20.0)) v(id, value)",
    )
    _parquet(
        project / "out" / "data" / "mart" / "demo" / "2022" / "mart_year.parquet",
        "CREATE TABLE t AS SELECT 1 AS k, 10.0 AS total UNION ALL SELECT 2, 20.0",
    )
    _parquet(
        project / "out" / "data" / "mart" / "demo" / "mart_multi.parquet",
        "CREATE TABLE t AS SELECT 1 AS k, 5.0 AS total UNION ALL SELECT 2, 6.0",
    )
    cfg_path = project / "dataset.yml"
    write_text(
        cfg_path,
        """
        root: "out"
        dataset:
          name: demo
          years: [2021, 2022]
        raw:
          sources:
            - type: local_file
              args:
                path: "unused.csv"
        clean:
          sql: "sql/clean.sql"
          read:
            delim: ";"
            encoding: "utf-8"
          validate:
            primary_key: [id]
        mart:
          tables:
            - name: mart_year
              sql: "sql/mart_year.sql"
            - name: mart_multi
              sql: "sql/mart_multi.sql"
              years: [2022]
          validate:
            table_rules:
              mart_year:
                primary_key: [k]
              mart_multi:
                primary_key: [k]
        """,
    )
    return project, cfg_path


def _strip_ansi(text: str) -> str:
    return re.sub(r"\x1b\[[0-9;]*[a-zA-Z]", "", text)


def test_profile_cli_raw_respects_clean_read_by_year(tmp_path: Path) -> None:
    _project_dir, cfg_path = _project(tmp_path)
    text = cfg_path.read_text(encoding="utf-8")
    old = '    delim: ";"\n    encoding: "utf-8"\n'
    assert old in text
    cfg_path.write_text(
        text.replace(
            old,
            '    delim: ","\n    encoding: "utf-8"\n  read_by_year:\n    2022:\n      delim: ";"\n',
        ),
        encoding="utf-8",
    )
    result = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "raw",
            "--year",
            "2022",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert list(payload["columns"]) == ["id", "value"]
    assert payload["columns"]["value"]["role"] == "metric"


def test_profile_cli_help() -> None:
    top = runner.invoke(app, ["profile", "--help"])
    assert top.exit_code == 0
    assert "config" in _strip_ansi(top.output)
    sub = runner.invoke(app, ["profile", "config", "--help"])
    assert sub.exit_code == 0
    output = _strip_ansi(sub.output)
    for option in ("--layer", "--year", "--table", "--depth", "--columns", "--out", "--json"):
        assert option in output


def test_profile_cli_clean_json_default_latest_year_and_timings(tmp_path: Path) -> None:
    project, cfg_path = _project(tmp_path)
    before = {p.relative_to(project) for p in project.rglob("*")}

    result = runner.invoke(
        app,
        ["profile", "config", "-c", str(cfg_path), "--layer", "clean", "--json"],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    assert payload["profile_schema_version"] == 1
    assert payload["layer"] == "clean"
    assert payload["dataset"] == "demo"
    assert payload["year"] == 2022  # default: ultimo anno configurato
    assert payload["table"] is None
    assert payload["source"]["kind"] == "clean_parquet"
    assert payload["columns"]["id"]["role"] == "identifier"
    assert payload["options"]["primary_keys"] == [["id"]]
    assert set(payload["timings"]) == {
        "prepare_seconds",
        "profile_seconds",
        "total_seconds",
    }
    for value in payload["timings"].values():
        assert isinstance(value, (int, float))
        assert value >= 0
    # nessuna scrittura senza --out
    after = {p.relative_to(project) for p in project.rglob("*")}
    assert after == before


def test_profile_cli_mart_human_and_out_writes_only_with_flag(tmp_path: Path) -> None:
    project, cfg_path = _project(tmp_path)
    human = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "mart",
            "--table",
            "mart_year",
        ],
    )
    assert human.exit_code == 0, human.output
    assert "Profile: demo · mart · year=2022 · table=mart_year" in human.output
    assert "Source:" in human.output
    assert "Structure:" in human.output
    assert "Columns (" in human.output
    assert "Timings:" in human.output
    out_path = project / "reports" / "mart_year.json"
    assert not out_path.exists()

    with_out = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "mart",
            "--table",
            "mart_year",
            "--json",
            "--out",
            str(out_path),
        ],
    )
    assert with_out.exit_code == 0, with_out.output
    stdout_payload = json.loads(with_out.output)
    file_payload = json.loads(out_path.read_text(encoding="utf-8"))
    assert file_payload["profile_schema_version"] == 1
    assert file_payload["table"] == "mart_year"
    assert file_payload["source"]["layout"] == "year"
    assert file_payload["timings"] == stdout_payload["timings"]


def test_profile_cli_mart_requires_table_with_json_error(tmp_path: Path) -> None:
    _project_dir, cfg_path = _project(tmp_path)
    result = runner.invoke(
        app,
        ["profile", "config", "-c", str(cfg_path), "--layer", "mart", "--json"],
    )
    assert result.exit_code == 1
    payload = json.loads(result.output)
    assert "Specificare table" in payload["error"]
    assert "mart_year" in payload["error"]


def test_profile_cli_raw_timings_and_deep_options(tmp_path: Path) -> None:
    _project_dir, cfg_path = _project(tmp_path)
    raw = runner.invoke(
        app,
        ["profile", "config", "-c", str(cfg_path), "--layer", "raw", "--json"],
    )
    assert raw.exit_code == 0, raw.output
    raw_payload = json.loads(raw.output)
    assert raw_payload["layer"] == "raw"
    assert raw_payload["source"]["kind"] == "raw"
    assert raw_payload["structure"]["row_count"] == 2
    assert raw_payload["timings"]["prepare_seconds"] >= 0
    assert raw_payload["timings"]["profile_seconds"] >= 0

    deep = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "clean",
            "--depth",
            "deep",
            "--columns",
            "id,value",
            "--deep-columns",
            "value",
            "--include-duplicates",
            "--json",
        ],
    )
    assert deep.exit_code == 0, deep.output
    payload = json.loads(deep.output)
    assert set(payload["columns"]) == {"id", "value"}
    assert payload["options"]["depth"] == "deep"
    assert payload["options"]["deep_columns"] == ["value"]
    assert payload["columns"]["value"]["numeric"]["median"] == pytest.approx(15.0)
    assert payload["duplicates"]["rows"]["excess_rows"] == 0

    # opzione colonna inesistente -> errore JSON con exit 1
    bad = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "clean",
            "--columns",
            "missing",
            "--json",
        ],
    )
    assert bad.exit_code == 1
    assert "non trovate" in json.loads(bad.output)["error"]


def test_profile_cli_container_columns_no_traceback(tmp_path: Path) -> None:
    project, cfg_path = _project(tmp_path)
    _parquet(
        project / "out" / "data" / "clean" / "demo" / "2022" / "demo_2022_clean.parquet",
        """
        CREATE TABLE t AS
        SELECT 1 AS id, CAST([1, 2] AS BIGINT[]) AS numeri, 5.0 AS valore
        UNION ALL
        SELECT 2 AS id, CAST([3] AS BIGINT[]) AS numeri, 7.0 AS valore
        """,
    )
    result = runner.invoke(
        app,
        [
            "profile",
            "config",
            "-c",
            str(cfg_path),
            "--layer",
            "clean",
            "--year",
            "2022",
            "--depth",
            "deep",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Traceback" not in result.output
    payload = json.loads(result.output)
    assert payload["columns"]["numeri"]["numeric"] is None
    assert payload["columns"]["numeri"]["skipped"]["numeric"] == "unsupported_type"
    assert payload["columns"]["valore"]["numeric"]["mean"] == pytest.approx(6.0)
