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
