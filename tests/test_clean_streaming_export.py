"""Test per l'export streaming del layer CLEAN (senza CREATE TABLE intermedio)."""

import json
from pathlib import Path

import pytest
from lab_connectors.duckdb import safe_connect

from tests.helpers import NoopLogger

from toolkit.clean.run import run_clean


@pytest.mark.policy
def test_run_clean_streaming_export_profile_and_parquet(tmp_path: Path):
    raw_dir = tmp_path / "data" / "raw" / "demo" / "2024"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "raw.csv").write_text("a;b\n1;x\n2;y\n", encoding="utf-8")

    sql_path = tmp_path / "clean.sql"
    sql_path.write_text(
        'SELECT cast_int("a") AS a, normalize_string("b") AS b FROM raw_input;\n',
        encoding="utf-8",
    )

    run_clean(
        "demo",
        2024,
        str(tmp_path),
        {
            "sql": str(sql_path),
            "read": {"mode": "latest", "delim": ";", "header": True},
        },
        NoopLogger(),
    )

    out_dir = tmp_path / "data" / "clean" / "demo" / "2024"
    out = out_dir / "demo_2024_clean.parquet"
    assert out.exists()

    with safe_connect() as con:
        rows = con.execute(
            f"SELECT a, b FROM read_parquet('{out.as_posix()}') ORDER BY a"
        ).fetchall()
    assert rows == [(1, "x"), (2, "y")]

    metadata = json.loads((out_dir / "metadata.json").read_text(encoding="utf-8"))
    profile = metadata["output_profile"]
    assert profile["row_count"] == 2
    assert [c["name"] for c in profile["columns"]] == ["a", "b"]
    assert [c["type"] for c in profile["columns"]] == ["INTEGER", "VARCHAR"]


@pytest.mark.policy
def test_run_clean_streaming_export_empty_result_keeps_schema(tmp_path: Path):
    raw_dir = tmp_path / "data" / "raw" / "demo" / "2024"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "raw.csv").write_text("a;b\n1;x\n", encoding="utf-8")

    sql_path = tmp_path / "clean.sql"
    sql_path.write_text(
        'SELECT cast_int("a") AS a, normalize_string("b") AS b FROM raw_input WHERE a > 99',
        encoding="utf-8",
    )

    run_clean(
        "demo",
        2024,
        str(tmp_path),
        {
            "sql": str(sql_path),
            "read": {"mode": "latest", "delim": ";", "header": True},
        },
        NoopLogger(),
    )

    out_dir = tmp_path / "data" / "clean" / "demo" / "2024"
    assert (out_dir / "demo_2024_clean.parquet").exists()
    metadata = json.loads((out_dir / "metadata.json").read_text(encoding="utf-8"))
    profile = metadata["output_profile"]
    assert profile["row_count"] == 0
    assert [c["name"] for c in profile["columns"]] == ["a", "b"]


@pytest.mark.policy
@pytest.mark.parametrize(
    "sql",
    [
        'SELECT cast_int("a") AS a FROM raw_input; -- fine',
        'SELECT cast_int("a") AS a FROM raw_input;\n-- commento finale',
        'SELECT cast_int("a") AS a FROM raw_input; /* blocco finale */',
    ],
)
def test_run_clean_streaming_export_semicolon_with_trailing_comment(tmp_path: Path, sql: str):
    raw_dir = tmp_path / "data" / "raw" / "demo" / "2024"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "raw.csv").write_text("a\n1\n2\n", encoding="utf-8")

    sql_path = tmp_path / "clean.sql"
    sql_path.write_text(sql, encoding="utf-8")

    result = run_clean(
        "demo",
        2024,
        str(tmp_path),
        {
            "sql": str(sql_path),
            "read": {"mode": "latest", "delim": ",", "header": True},
        },
        NoopLogger(),
    )

    assert result["output_rows"] == 2
    out = tmp_path / "data" / "clean" / "demo" / "2024" / "demo_2024_clean.parquet"
    with safe_connect() as con:
        rows = con.execute(f"SELECT a FROM read_parquet('{out.as_posix()}') ORDER BY a").fetchall()
    assert rows == [(1,), (2,)]


@pytest.mark.policy
def test_run_clean_streaming_export_semicolon_in_string_literal(tmp_path: Path):
    raw_dir = tmp_path / "data" / "raw" / "demo" / "2024"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "raw.csv").write_text("a\n1\n", encoding="utf-8")

    sql_path = tmp_path / "clean.sql"
    sql_path.write_text("SELECT ';' AS a FROM raw_input;", encoding="utf-8")

    result = run_clean(
        "demo",
        2024,
        str(tmp_path),
        {
            "sql": str(sql_path),
            "read": {"mode": "latest", "delim": ",", "header": True},
        },
        NoopLogger(),
    )

    assert result["output_rows"] == 1
    out = tmp_path / "data" / "clean" / "demo" / "2024" / "demo_2024_clean.parquet"
    with safe_connect() as con:
        rows = con.execute(f"SELECT a FROM read_parquet('{out.as_posix()}')").fetchall()
    assert rows == [(";",)]


@pytest.mark.policy
def test_run_clean_streaming_export_sample_rows_with_trailing_comment(tmp_path: Path):
    raw_dir = tmp_path / "data" / "raw" / "demo" / "2024"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "raw.csv").write_text("a\n1\n2\n", encoding="utf-8")

    sql_path = tmp_path / "clean.sql"
    sql_path.write_text(
        'SELECT cast_int("a") AS a FROM raw_input; -- commento finale',
        encoding="utf-8",
    )

    result = run_clean(
        "demo",
        2024,
        str(tmp_path),
        {
            "sql": str(sql_path),
            "read": {"mode": "latest", "delim": ",", "header": True},
        },
        NoopLogger(),
        sample_rows=1,
    )

    assert result["output_rows"] == 1
