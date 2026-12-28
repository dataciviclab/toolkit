from pathlib import Path
from tests.helpers import write_parquet

import duckdb
import pytest

from toolkit.clean.validate import validate_clean
from toolkit.core.column_rules import (
    check_column_types,
    check_max_null_pct,
    check_not_null,
    check_primary_key,
    check_ranges,
)
from toolkit.core.config import RangeRuleConfig


@pytest.mark.policy
def test_validate_clean_pk_duplicates_fails(tmp_path: Path):
    p = tmp_path / "clean.parquet"
    write_parquet(
        p,
        """
        CREATE TABLE t AS
        SELECT * FROM (VALUES
          (2022, 'A', 1),
          (2022, 'A', 2)  -- duplicate key (anno, comune)
        ) v(anno, comune, valore)
        """,
    )

    res = validate_clean(
        p,
        required=["anno", "comune", "valore"],
        primary_key=["anno", "comune"],
    )
    assert res.ok is False
    assert any("Primary key duplicates found" in e for e in res.errors)


@pytest.mark.policy
def test_validate_clean_range_fails(tmp_path: Path):
    p = tmp_path / "clean.parquet"
    write_parquet(
        p,
        """
        CREATE TABLE t AS
        SELECT * FROM (VALUES
          (10.0),
          (120.0) -- out of range > 100
        ) v(pct_rd)
        """,
    )

    res = validate_clean(
        p,
        required=["pct_rd"],
        ranges={"pct_rd": {"min": 0, "max": 100}},
    )
    assert res.ok is False
    assert any("Range check failed for 'pct_rd'" in e for e in res.errors)


@pytest.mark.policy
def test_validate_clean_null_pct_fails(tmp_path: Path):
    p = tmp_path / "clean.parquet"
    write_parquet(
        p,
        """
        CREATE TABLE t AS
        SELECT * FROM (VALUES
          (NULL),
          (NULL),
          (1.0),
          (2.0)
        ) v(ru_tot_t)
        """,
    )

    # 2 null su 4 = 50% > 5%
    res = validate_clean(
        p,
        required=["ru_tot_t"],
        max_null_pct={"ru_tot_t": 0.05},
    )
    assert res.ok is False
    assert any("null_pct too high" in e for e in res.errors)


@pytest.mark.policy
def test_check_column_types_warns_on_name_type_mismatch():
    """Una colonna chiamata 'importo' ma di tipo VARCHAR deve produrre warning."""
    cols = [("importo", "VARCHAR"), ("anno", "BIGINT"), ("regione", "VARCHAR")]
    err, warn = check_column_types(cols)
    assert len(err) == 0
    assert len(warn) == 1
    assert "importo" in warn[0]
    assert "VARCHAR" in warn[0]


@pytest.mark.policy
def test_check_column_types_ok_when_types_match():
    """Colonne con nome numerico e tipo numerico non devono produrre warning."""
    cols = [("importo", "DOUBLE"), ("anno", "INTEGER"), ("valore", "DECIMAL(10,2)")]
    err, warn = check_column_types(cols)
    assert len(err) == 0
    assert len(warn) == 0


@pytest.mark.policy
def test_check_column_types_non_numeric_name_ignored():
    """Colonne con nome non numerico non vengono controllate."""
    cols = [("regione", "VARCHAR"), ("comune", "VARCHAR")]
    err, warn = check_column_types(cols)
    assert len(err) == 0
    assert len(warn) == 0


# --- P0.1: confini semantici delle regole valori (proposti 27/11, ri-verificati 27/12) ---


def _boundary_write(tmp_path: Path, sql: str) -> Path:
    p = tmp_path / "boundary.parquet"
    con = duckdb.connect()
    con.execute(f"COPY ({sql}) TO '{p}' (FORMAT parquet)")
    con.close()
    return p


def _boundary_table(sql: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS {sql}")
    return con


@pytest.mark.policy
def test_ranges_min_bound_rejects_negative_value(tmp_path: Path) -> None:
    """Un importo negativo con min=0 deve far fallire il gate."""
    p = _boundary_write(tmp_path, "SELECT * FROM (VALUES (-5.0)) v(importo)")
    res = validate_clean(p, required=["importo"], ranges={"importo": {"min": 0, "max": 100}})
    assert res.ok is False
    assert any("Range check failed for 'importo'" in e for e in res.errors)


@pytest.mark.policy
def test_ranges_boundaries_are_inclusive() -> None:
    """I valori esattamente al min e al max sono validi."""
    con = _boundary_table("SELECT * FROM (VALUES (0.0), (100.0)) v(x)")
    errors, warnings = check_ranges(con, "t", {"x": RangeRuleConfig(min=0, max=100)}, ["x"])
    assert errors == []
    assert warnings == []


@pytest.mark.policy
def test_ranges_just_below_min_fails() -> None:
    """Un valore appena sotto il minimo non e' tollerato."""
    con = _boundary_table("SELECT * FROM (VALUES (-0.000000001)) v(x)")
    errors, _ = check_ranges(con, "t", {"x": RangeRuleConfig(min=0, max=100)}, ["x"])
    assert errors and "bad_rows=1" in errors[0]


@pytest.mark.policy
def test_ranges_min_bound_nonzero() -> None:
    """Con un minimo diverso da zero il bound deve restare un limite inferiore."""
    con = _boundary_table("SELECT * FROM (VALUES (1.0), (10.0)) v(x)")
    errors, _ = check_ranges(con, "t", {"x": RangeRuleConfig(min=5, max=100)}, ["x"])
    assert errors and "bad_rows=1" in errors[0]


@pytest.mark.policy
def test_ranges_null_is_not_a_violation() -> None:
    """Un NULL non e' un valore fuori range: lo gestisce not_null."""
    con = _boundary_table("SELECT * FROM (VALUES (NULL), (50.0)) v(x)")
    errors, warnings = check_ranges(con, "t", {"x": RangeRuleConfig(min=0, max=100)}, ["x"])
    assert errors == []
    assert warnings == []


@pytest.mark.policy
def test_ranges_rejects_nan_and_infinity() -> None:
    """NaN e Infinity non devono passare un range numerico."""
    con = _boundary_table("SELECT * FROM (VALUES ('NaN'::DOUBLE), ('Infinity'::DOUBLE)) v(x)")
    errors, _ = check_ranges(con, "t", {"x": RangeRuleConfig(min=0, max=100)}, ["x"])
    assert errors and "bad_rows=2" in errors[0]


@pytest.mark.policy
def test_not_null_rejects_single_null() -> None:
    """Un solo NULL su molte righe deve far fallire not_null."""
    con = _boundary_table("SELECT * FROM (VALUES (1.0), (2.0), (NULL)) v(x)")
    errors, _ = check_not_null(con, "t", ["x"], ["x"])
    assert errors and "has NULLs: 1" in errors[0]


@pytest.mark.policy
def test_max_null_pct_boundary_is_strict() -> None:
    """Esattamente alla soglia passa; un punto percentuale sopra fallisce."""
    con = _boundary_table("SELECT * FROM (VALUES (NULL),(NULL),(1),(2)) v(x)")  # 50% null
    ok_errors, _ = check_max_null_pct(con, "t", {"x": 0.5}, ["x"], 4)
    assert ok_errors == []
    ko_errors, _ = check_max_null_pct(con, "t", {"x": 0.49}, ["x"], 4)
    assert ko_errors and "null_pct too high" in ko_errors[0]


@pytest.mark.policy
def test_ranges_missing_column_is_error() -> None:
    """Una regola ranges su colonna inesistente deve bloccare il gate (P0.2 opzione A)."""
    con = _boundary_table("SELECT 1.0 AS x")
    errors, warnings = check_ranges(con, "t", {"missing": RangeRuleConfig(min=0, max=1)}, ["x"])
    assert errors and "column missing" in errors[0]
    assert warnings == []


@pytest.mark.policy
def test_not_null_missing_column_is_error() -> None:
    """Una regola not_null su colonna inesistente deve bloccare il gate."""
    con = _boundary_table("SELECT 1.0 AS x")
    errors, warnings = check_not_null(con, "t", ["missing"], ["x"])
    assert errors and "column missing" in errors[0]
    assert warnings == []


@pytest.mark.policy
def test_primary_key_missing_column_is_error() -> None:
    """Una primary_key con colonne inesistenti deve bloccare il gate."""
    con = _boundary_table("SELECT 1.0 AS x")
    errors, warnings = check_primary_key(con, "t", ["missing"], ["x"])
    assert errors and "not all present" in errors[0]
    assert warnings == []


@pytest.mark.policy
def test_max_null_pct_missing_column_is_error() -> None:
    """Una regola max_null_pct su colonna inesistente deve bloccare il gate."""
    con = _boundary_table("SELECT * FROM (VALUES (1), (2), (3), (4)) v(x)")
    errors, warnings = check_max_null_pct(con, "t", {"missing": 0.05}, ["x"], 4)
    assert errors and "column missing" in errors[0]
    assert warnings == []


@pytest.mark.policy
def test_validate_clean_missing_range_column_fails(tmp_path: Path) -> None:
    """End-to-end: validate_clean non deve passare con una regola su colonna assente."""
    p = _boundary_write(tmp_path, "SELECT * FROM (VALUES (1.0)) v(x)")
    res = validate_clean(p, ranges={"missing": {"min": 0, "max": 1}})
    assert res.ok is False


@pytest.mark.policy
def test_max_null_pct_missing_column_is_error_on_empty_table() -> None:
    """Anche con row_count=0 una regola su colonna inesistente deve fallire."""
    con = _boundary_table("SELECT 1.0 AS x WHERE false")
    errors, warnings = check_max_null_pct(con, "t", {"missing": 0.05}, ["x"], 0)
    assert errors and "column missing" in errors[0]
    assert warnings == []
