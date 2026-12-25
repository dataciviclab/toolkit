"""Test degli adapter RAW/CLEAN/MART sullo stesso engine di profiling."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests.helpers import write_parquet, write_text
from toolkit.core.layer_profile import ProfileOptions
from toolkit.domain.profiling import profile_layer

pytestmark = [pytest.mark.contract]


def _parquet(path: Path, sql: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(path, sql)
    return path


def test_profile_layer_raw_uses_configured_reader(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_x.sql", "select * from clean_input")
    raw_dir = project / "out" / "data" / "raw" / "demo" / "2022"
    raw_dir.mkdir(parents=True)
    (raw_dir / "dati.csv").write_bytes("comune;valore\nCittà;10\nMilano;20\n".encode("cp1252"))
    cfg_path = project / "dataset.yml"
    write_text(
        cfg_path,
        """
        root: "out"
        dataset:
          name: demo
          years: [2022]
        raw:
          sources:
            - type: local_file
              args:
                path: "unused.csv"
        clean:
          sql: "sql/clean.sql"
          read:
            delim: ";"
            encoding: "cp1252"
            header: true
        mart:
          tables:
            - name: mart_x
              sql: "sql/mart_x.sql"
        """,
    )

    profile = profile_layer(cfg_path, "raw", year=2022, options=ProfileOptions(top_n=5))
    data = profile.to_dict()
    assert data["layer"] == "raw"
    assert data["dataset"] == "demo"
    assert data["year"] == 2022
    assert data["table"] is None
    assert data["source"]["kind"] == "raw"
    assert data["source"]["dir"] == "data/raw/demo/2022"
    assert data["source"]["files"] == ["dati.csv"]
    assert data["source"]["read_mode"] == "fallback"
    assert data["structure"]["row_count"] == 2
    assert list(data["columns"]) == ["comune", "valore"]
    assert data["columns"]["comune"]["role"] == "dimension"
    values = {item["value"] for item in data["columns"]["comune"]["categorical"]["top_values"]}
    assert "Città" in values
    assert data["columns"]["valore"]["role"] == "metric"
    assert data["columns"]["valore"]["numeric"]["mean"] == pytest.approx(15.0)


def test_profile_layer_clean_defaults_latest_year_and_uses_primary_key(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_x.sql", "select * from clean_input")
    _parquet(
        project / "out" / "data" / "clean" / "demo" / "2022" / "demo_2022_clean.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 10.0), (2, 20.0)) v(id, value)",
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
          validate:
            primary_key: [id]
        mart:
          tables:
            - name: mart_x
              sql: "sql/mart_x.sql"
        """,
    )

    profile = profile_layer(
        cfg_path,
        "clean",
        options=ProfileOptions(depth="deep", deep_columns=("value",)),
    )
    data = profile.to_dict()
    assert data["layer"] == "clean"
    assert data["dataset"] == "demo"
    assert data["year"] == 2022
    assert data["table"] is None
    assert data["source"]["kind"] == "clean_parquet"
    assert data["source"]["path"] == "data/clean/demo/2022/demo_2022_clean.parquet"
    assert data["columns"]["id"]["role"] == "identifier"
    assert data["columns"]["id"]["role_source"] == "primary_key"
    assert data["duplicates"]["keys"] == [
        {
            "columns": ["id"],
            "duplicate_groups": 0,
            "mode": "exact",
            "rows_in_duplicate_groups": 0,
            "skipped": None,
            "unique": True,
        }
    ]
    assert data["columns"]["value"]["numeric"]["median"] == pytest.approx(15.0)


def test_profile_layer_mart_yearly_and_flat_multi_year(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_year.sql", "select * from clean_input")
    write_text(project / "sql" / "mart_multi.sql", "select * from clean_input")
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
          years: [2022]
        raw:
          sources:
            - type: local_file
              args:
                path: "unused.csv"
        clean:
          sql: "sql/clean.sql"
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

    yearly = profile_layer(cfg_path, "mart", year=2022, table="mart_year").to_dict()
    assert yearly["layer"] == "mart"
    assert yearly["table"] == "mart_year"
    assert yearly["year"] == 2022
    assert yearly["source"]["kind"] == "mart_parquet"
    assert yearly["source"]["layout"] == "year"
    assert yearly["source"]["path"] == "data/mart/demo/2022/mart_year.parquet"
    assert yearly["columns"]["k"]["role_source"] == "primary_key"
    assert yearly["duplicates"]["keys"][0]["unique"] is True
    assert yearly["structure"]["row_count"] == 2

    flat = profile_layer(cfg_path, "mart", year=2022, table="mart_multi").to_dict()
    assert flat["table"] == "mart_multi"
    assert flat["source"]["layout"] == "flat"
    assert flat["source"]["path"] == "data/mart/demo/mart_multi.parquet"
    assert flat["source"]["years"] == [2022]
    assert flat["columns"]["k"]["role_source"] == "primary_key"
    assert flat["duplicates"]["keys"][0]["columns"] == ["k"]

    with pytest.raises(ValueError, match="Specificare table"):
        profile_layer(cfg_path, "mart", year=2022)
    with pytest.raises(ValueError, match="non dichiarata"):
        profile_layer(cfg_path, "mart", year=2022, table="missing")


def test_profile_layer_errors_for_disabled_raw_and_missing_outputs(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    cfg_path = project / "dataset.yml"
    write_text(
        cfg_path,
        """
        root: "out"
        dataset:
          name: demo
          years: [2022]
        raw:
          enabled: false
        support:
          - name: src
            type: file
            path: data/input.csv
        clean:
          sql: "sql/clean.sql"
        mart: {}
        """,
    )
    with pytest.raises(ValueError, match="raw non applicabile"):
        profile_layer(cfg_path, "raw", year=2022)
    with pytest.raises(FileNotFoundError, match="Parquet CLEAN non trovato"):
        profile_layer(cfg_path, "clean", year=2022)
    with pytest.raises(ValueError, match="nessuna tabella MART"):
        profile_layer(cfg_path, "mart", year=2022)
    with pytest.raises(ValueError, match="layer deve essere"):
        profile_layer(cfg_path, "other", year=2022)
    with pytest.raises(ValueError, match="Year 2023 is not configured"):
        profile_layer(cfg_path, "clean", year=2023)


def test_profile_layer_container_types_are_skipped_without_cast(tmp_path: Path) -> None:
    """Tipi container (array/list/struct/map) non vanno castati a DOUBLE."""
    project = tmp_path / "project"
    project.mkdir()
    write_text(project / "sql" / "clean.sql", "select 1 as x")
    write_text(project / "sql" / "mart_x.sql", "select * from clean_input")
    _parquet(
        project / "out" / "data" / "clean" / "demo" / "2022" / "demo_2022_clean.parquet",
        """
        CREATE TABLE t AS
        SELECT
          1 AS id,
          CAST([1, 2] AS BIGINT[]) AS numeri,
          CAST(['a', 'b'] AS VARCHAR[]) AS tags,
          CAST({'a': 1} AS STRUCT(a INTEGER)) AS payload,
          5.0 AS valore
        UNION ALL
        SELECT
          2 AS id,
          CAST([3] AS BIGINT[]) AS numeri,
          CAST(['c'] AS VARCHAR[]) AS tags,
          CAST({'a': 2} AS STRUCT(a INTEGER)) AS payload,
          7.0 AS valore
        """,
    )
    cfg_path = project / "dataset.yml"
    write_text(
        cfg_path,
        """
        root: "out"
        dataset:
          name: demo
          years: [2022]
        raw:
          sources:
            - type: local_file
              args:
                path: "unused.csv"
        clean:
          sql: "sql/clean.sql"
        mart:
          tables:
            - name: mart_x
              sql: "sql/mart_x.sql"
        """,
    )

    profile = profile_layer(
        cfg_path,
        "clean",
        options=ProfileOptions(depth="deep", deep_columns=("numeri", "valore")),
    )
    data = profile.to_dict()

    for column in ("numeri", "tags", "payload"):
        info = data["columns"][column]
        assert info["numeric"] is None
        assert info["temporal"] is None
        assert info["categorical"] is None
        assert info["role"] == "dimension"
        assert info["skipped"]["numeric"] == "unsupported_type"
        assert info["skipped"]["temporal"] == "unsupported_type"
        assert info["skipped"]["categorical.top_values"] == "unsupported_type"
        assert info["skipped"]["completeness.empty_strings"] == "unsupported_type"

    assert data["columns"]["valore"]["numeric"]["mean"] == pytest.approx(6.0)
    assert data["columns"]["valore"]["role"] == "metric"
