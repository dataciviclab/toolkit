"""Test del profiler tabellare universale (Step 2, Passaggio A)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from lab_connectors.duckdb import safe_connect

from tests.helpers import write_parquet
from toolkit.core.layer_profile import (
    PROFILE_SCHEMA_VERSION,
    ColumnSpec,
    ProfileOptions,
    classify_column_role,
    profile_parquet,
    profile_table,
    profile_relation,
)

pytestmark = [pytest.mark.contract, pytest.mark.pure_unit]


def _parquet(path: Path, sql: str) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(path, sql)
    return path


def test_empty_table_has_explicit_null_and_skipped(tmp_path: Path) -> None:
    path = _parquet(
        tmp_path / "empty.parquet",
        "CREATE TABLE t AS SELECT "
        "1::INTEGER AS id, 'x'::VARCHAR AS name, 1.0::DOUBLE AS amount, "
        "DATE '2024-01-01' AS dt WHERE false",
    )
    result = profile_parquet(
        path,
        columns=[
            ColumnSpec(name="id", duckdb_type="INTEGER", is_primary_key=True),
            ColumnSpec(name="name", duckdb_type="VARCHAR"),
            ColumnSpec(name="amount", duckdb_type="DOUBLE"),
            ColumnSpec(name="dt", duckdb_type="DATE"),
        ],
    )
    data = result.to_dict()
    assert data["profile_schema_version"] == PROFILE_SCHEMA_VERSION
    assert data["structure"]["row_count"] == 0
    assert data["structure"]["column_count"] == 4
    assert any("empty table" in note for note in data["notes"])
    for name in ("id", "name", "amount", "dt"):
        col = data["columns"][name]
        assert col["completeness"]["n_null"] == 0
        assert col["completeness"]["null_pct"] is None
        assert col["cardinality"]["n_distinct"] == 0
        assert col["cardinality"]["distinct_ratio"] is None
        assert col["cardinality"]["unique"] is None
        assert col["skipped"]
    assert data["columns"]["amount"]["numeric"]["median"] is None
    assert data["columns"]["amount"]["skipped"]["numeric.median"] == "empty_table"
    assert data["columns"]["dt"]["temporal"] == {"min": None, "max": None}
    assert data["columns"]["dt"]["skipped"]["temporal.min"] == "empty_table"


def test_standard_profiles_nulls_empty_cardinality_numeric_date_top_values(
    tmp_path: Path,
) -> None:
    path = _parquet(
        tmp_path / "sample.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES "
        "(1, 'a', 1.5, DATE '2024-01-01', 'x', 'id1'), "
        "(2, '', NULL, DATE '2024-01-02', 'y', 'id2'), "
        "(3, NULL, 3.0, NULL, 'x', 'id3'), "
        "(4, 'a', 4.5, DATE '2024-01-03', 'y', 'id4'), "
        "(5, 'b', 5.5, DATE '2024-01-04', 'x', 'id5')"
        ") AS v(id, name, amount, dt, low_card, high_card)",
    )
    options = ProfileOptions(
        depth="standard",
        top_n=5,
        categorical_cardinality_limit=3,
        primary_keys=(("id",),),
    )
    result = profile_parquet(
        path,
        options=options,
        columns=[
            ColumnSpec(name="id", duckdb_type="INTEGER"),
            ColumnSpec(name="name", duckdb_type="VARCHAR"),
            ColumnSpec(name="amount", duckdb_type="DOUBLE"),
            ColumnSpec(name="dt", duckdb_type="DATE"),
            ColumnSpec(name="low_card", duckdb_type="VARCHAR"),
            ColumnSpec(name="high_card", duckdb_type="VARCHAR"),
        ],
    )
    data = result.to_dict()
    cols = data["columns"]
    assert data["structure"]["row_count"] == 5
    assert data["structure"]["column_count"] == 6
    assert "quality_score" not in json.dumps(data)

    # id: esplicito primary_key -> identifier, e controllo chiave eseguito
    assert cols["id"]["role"] == "identifier"
    assert cols["id"]["role_source"] == "primary_key"
    keys = data["duplicates"]["keys"]
    assert keys == [
        {
            "columns": ["id"],
            "duplicate_groups": 0,
            "mode": "exact",
            "rows_in_duplicate_groups": 0,
            "skipped": None,
            "unique": True,
        }
    ]
    assert data["duplicates"]["candidate_single_columns"] == []

    # name: null + stringa vuota distinti
    name = cols["name"]
    assert name["completeness"]["n_null"] == 1
    assert name["completeness"]["null_pct"] == 20.0
    assert name["completeness"]["n_empty_strings"] == 1
    assert name["completeness"]["empty_strings_pct"] == 20.0
    assert name["cardinality"]["n_distinct"] == 3  # 'a', '', 'b'
    assert name["cardinality"]["mode"] == "exact"
    assert name["cardinality"]["unique"] is False

    # amount: statistiche standard, mediana/quantili richiedono deep
    amount = cols["amount"]
    assert amount["role"] == "metric"
    assert amount["numeric"]["min"] == 1.5
    assert amount["numeric"]["max"] == 5.5
    assert amount["numeric"]["mean"] == pytest.approx(3.625)
    assert amount["numeric"]["median"] is None
    assert amount["numeric"]["quantiles"] is None
    assert amount["skipped"]["numeric.median"] == "depth=standard"
    assert amount["skipped"]["numeric.quantiles"] == "depth=standard"
    assert amount["completeness"]["n_null"] == 1

    # dt: min/max, niente top values
    dt = cols["dt"]
    assert dt["role"] == "date"
    assert dt["temporal"] == {"min": "2024-01-01", "max": "2024-01-04"}
    assert dt["completeness"]["n_null"] == 1
    assert dt["categorical"] is None
    assert dt["skipped"]["categorical.top_values"] == "temporal"

    # low_card: top-N ordinato per frequenza
    low = cols["low_card"]
    assert low["categorical"]["truncated"] is False
    assert [(item["value"], item["n"]) for item in low["categorical"]["top_values"]] == [
        ("x", 3),
        ("y", 2),
    ]
    assert low["categorical"]["top_values"][0]["pct"] == 60.0

    # high_card: cardinalità sopra il limite -> non calcolato, motivo esplicito
    high = cols["high_card"]
    assert high["categorical"] is None
    assert high["skipped"]["categorical.top_values"].startswith("cardinality_above_limit")

    # standard non esegue duplicati di riga completi
    assert data["duplicates"]["rows"] == {
        "distinct_rows": None,
        "excess_rows": None,
        "mode": "exact",
        "skipped": "not_requested",
    }
    assert data["duplicates"]["definitions"] == {
        "excess_rows": "row_count - distinct_rows (full-row duplicates beyond first occurrence)",
        "rows_in_duplicate_groups": "rows belonging to key groups with count > 1",
    }


def test_deep_quantiles_selective_and_duplicates(tmp_path: Path) -> None:
    path = _parquet(
        tmp_path / "deep.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES "
        "(1, 10.0, 1.0, 'v1'), "
        "(1, 10.0, 1.0, 'v1'), "
        "(2, 20.0, 2.0, 'v3'), "
        "(3, 30.0, 3.0, 'v4'), "
        "(4, 40.0, 4.0, 'v5')"
        ") AS v(id, value, other, code)",
    )
    options = ProfileOptions(
        depth="deep",
        top_n=2,
        categorical_cardinality_limit=2,
        quantiles=(0.25, 0.75),
        deep_columns=("value", "code"),
        include_duplicates=True,
        primary_keys=(("id",),),
    )
    result = profile_parquet(
        path,
        options=options,
        columns=[
            ColumnSpec(name="id", duckdb_type="INTEGER"),
            ColumnSpec(name="value", duckdb_type="DOUBLE"),
            ColumnSpec(name="other", duckdb_type="DOUBLE"),
            ColumnSpec(name="code", duckdb_type="VARCHAR"),
        ],
    )
    data = result.to_dict()
    cols = data["columns"]

    # value selezionata per il deep: mediana/quantili calcolati
    value = cols["value"]["numeric"]
    assert value["median"] == pytest.approx(20.0)
    assert set(value["quantiles"]) == {"0.25", "0.5", "0.75"}
    assert value["quantiles"]["0.5"] == pytest.approx(20.0)

    # other non in deep_columns: deep non calcolato, motivo esplicito
    other = cols["other"]
    assert other["numeric"]["median"] is None
    assert other["numeric"]["quantiles"] is None
    assert other["skipped"]["numeric.median"] == "not_in_deep_columns"

    # code ad alta cardinalità ma selezionata: top-N calcolato in deep
    code = cols["code"]
    assert code["categorical"] is not None
    assert code["categorical"]["truncated"] is True
    assert len(code["categorical"]["top_values"]) == 2
    assert code["skipped"].get("categorical.top_values") is None

    # duplicati: righe complete e chiave esplicita sono concetti distinti
    rows_dup = data["duplicates"]["rows"]
    assert rows_dup == {
        "distinct_rows": 4,
        "excess_rows": 1,
        "mode": "exact",
        "skipped": None,
    }
    key = data["duplicates"]["keys"][0]
    assert key["columns"] == ["id"]
    assert key["duplicate_groups"] == 1
    assert key["rows_in_duplicate_groups"] == 2
    assert key["unique"] is False


def test_deep_duplicate_row_limit_is_explicit(tmp_path: Path) -> None:
    path = _parquet(
        tmp_path / "limit.parquet",
        "CREATE TABLE t AS SELECT range AS id FROM range(5)",
    )
    result = profile_parquet(
        path,
        options=ProfileOptions(
            depth="deep",
            include_duplicates=True,
            duplicate_row_limit=2,
        ),
    )
    rows_dup = result.to_dict()["duplicates"]["rows"]
    assert rows_dup["excess_rows"] is None
    assert rows_dup["distinct_rows"] is None
    assert "duplicate_row_limit" in rows_dup["skipped"]


def test_standard_does_not_execute_deep_operations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import toolkit.core.layer_profile as lp

    path = _parquet(
        tmp_path / "standard.parquet",
        "CREATE TABLE t AS SELECT range AS id, range * 1.0 AS amount FROM range(5)",
    )

    def _boom(*args, **kwargs):
        raise AssertionError("operazione deep eseguita in standard")

    monkeypatch.setattr(lp, "_compute_quantiles", _boom)
    monkeypatch.setattr(lp, "_compute_row_duplicates", _boom)

    result = profile_parquet(
        path,
        options=ProfileOptions(
            depth="standard",
            include_duplicates=True,
            deep_columns=("amount",),
        ),
    )
    data = result.to_dict()
    assert data["columns"]["amount"]["numeric"]["median"] is None
    assert data["duplicates"]["rows"]["skipped"] == "depth=standard"


def test_role_classification_is_conservative() -> None:
    assert classify_column_role("x", "INTEGER", role="metric") == {
        "role": "metric",
        "role_source": "explicit",
        "role_suggestion": None,
    }
    assert classify_column_role("anno", "INTEGER", semantic_type="year")["role"] == "date"
    assert (
        classify_column_role("codice_comune", "VARCHAR", semantic_type="municipality_code")["role"]
        == "geography"
    )
    assert classify_column_role("data", "DATE")["role"] == "date"
    assert classify_column_role("id", "INTEGER", is_primary_key=True)["role"] == "identifier"
    assert classify_column_role("amount", "DOUBLE") == {
        "role": "metric",
        "role_source": "type",
        "role_suggestion": None,
    }
    # suffix di semantic_type non riconosciuto: non diventa identifier da solo
    assert classify_column_role("x", "VARCHAR", semantic_type="custom_code") == {
        "role": "dimension",
        "role_source": "type",
        "role_suggestion": None,
    }
    assert (
        classify_column_role("x", "VARCHAR", semantic_type="fiscal_code")["role_source"]
        == "semantic_type"
    )
    # nome da identificativo senza informazione esplicita: unknown, non dimensione
    assert classify_column_role("codice_fiscale", "VARCHAR") == {
        "role": "unknown",
        "role_source": "name_heuristic",
        "role_suggestion": "identifier",
    }
    # nome geografico senza semantica/vocabolario esplicito: resta dimensione
    assert classify_column_role("comune", "VARCHAR")["role"] == "dimension"
    with pytest.raises(ValueError):
        classify_column_role("x", "VARCHAR", role="invalid")


def test_wide_table_high_cardinality_and_deterministic_serialization(
    tmp_path: Path,
) -> None:
    columns_sql = []
    for i in range(40):
        columns_sql.append(f"{i}::INTEGER AS c{i:02d}")
    for i in range(39):
        columns_sql.append(f"'v{i}'::VARCHAR AS d{i:02d}")
    columns_sql.append("CAST(range AS VARCHAR) AS high_card")
    path = _parquet(
        tmp_path / "wide.parquet",
        f"CREATE TABLE t AS SELECT {', '.join(columns_sql)} FROM range(300)",
    )
    options = ProfileOptions(categorical_cardinality_limit=50)
    first = profile_parquet(path, options=options)
    second = profile_parquet(path, options=options)
    data = first.to_dict()

    assert data["structure"]["row_count"] == 300
    assert data["structure"]["column_count"] == 80
    assert data["columns"]["high_card"]["categorical"] is None
    assert data["columns"]["high_card"]["skipped"]["categorical.top_values"].startswith(
        "cardinality_above_limit"
    )
    # serializzazione deterministica e ordinata
    assert first.to_json() == second.to_json()
    parsed = json.loads(first.to_json())
    assert parsed["profile_schema_version"] == 1
    assert list(parsed["columns"]) == sorted(parsed["columns"])
    assert "quality_score" not in first.to_json()


def test_profile_table_relation_and_backward_compatible_profile_relation(
    tmp_path: Path,
) -> None:
    path = _parquet(
        tmp_path / "rel.parquet",
        "CREATE TABLE t AS SELECT 1 AS id, 'abc' AS label",
    )
    with safe_connect() as con:
        con.execute(f"CREATE VIEW v AS SELECT * FROM read_parquet('{path.as_posix()}')")
        legacy = profile_relation(con, "v")
        assert legacy == {
            "row_count": 1,
            "columns": [
                {"name": "id", "type": "INTEGER"},
                {"name": "label", "type": "VARCHAR"},
            ],
        }
        profiled = profile_table(
            con,
            "v",
            columns=[ColumnSpec(name="id", duckdb_type="INTEGER")],
            options=ProfileOptions(columns=("id",)),
        )
        data = profiled.to_dict()
        assert data["structure"]["row_count"] == 1
        assert list(data["columns"]) == ["id"]


def test_deep_without_selection_skips_per_column_deep_stats(tmp_path: Path) -> None:
    path = _parquet(
        tmp_path / "deep-default.parquet",
        "CREATE TABLE t AS SELECT range AS id, range * 2.0 AS amount FROM range(5)",
    )
    result = profile_parquet(path, options=ProfileOptions(depth="deep"))
    data = result.to_dict()
    assert data["columns"]["amount"]["numeric"]["median"] is None
    assert data["columns"]["amount"]["numeric"]["quantiles"] is None
    assert data["columns"]["amount"]["skipped"]["numeric.median"] == "not_in_deep_columns"
    assert any("no columns selected" in note for note in data["notes"])
    # duplicati globali restano disponibili se richiesti esplicitamente
    assert data["duplicates"]["rows"]["skipped"] == "not_requested"


def test_deep_with_general_columns_selection_applies_to_selected_columns(
    tmp_path: Path,
) -> None:
    path = _parquet(
        tmp_path / "deep-columns.parquet",
        "CREATE TABLE t AS SELECT range AS id, range * 2.0 AS amount, "
        "range * 3.0 AS other FROM range(5)",
    )
    result = profile_parquet(
        path,
        options=ProfileOptions(depth="deep", columns=("id", "amount")),
    )
    data = result.to_dict()
    assert set(data["columns"]) == {"id", "amount"}
    assert data["columns"]["amount"]["numeric"]["median"] == pytest.approx(4.0)
    assert "other" not in data["columns"]


def test_approx_distinct_does_not_claim_unique_or_candidate_keys(tmp_path: Path) -> None:
    path = _parquet(
        tmp_path / "approx.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1, 'a'), (2, 'b'), (3, 'c')) v(id, codice_fiscale)",
    )
    specs = [
        ColumnSpec(name="id", duckdb_type="INTEGER"),
        ColumnSpec(name="codice_fiscale", duckdb_type="VARCHAR"),
    ]
    approx = profile_parquet(
        path,
        columns=specs,
        options=ProfileOptions(exact_distinct=False, primary_keys=(("id",),)),
    ).to_dict()
    for col_name in ("id", "codice_fiscale"):
        cardinality = approx["columns"][col_name]["cardinality"]
        assert cardinality["mode"] == "approx"
        assert cardinality["unique"] is None
        assert approx["columns"][col_name]["skipped"]["cardinality.unique"] == "approx_distinct"
    assert approx["duplicates"]["candidate_single_columns"] == []
    assert approx["duplicates"]["candidate_single_columns_skipped"] == "distinct_mode=approx"
    key = approx["duplicates"]["keys"][0]
    assert key["mode"] == "exact"
    assert key["unique"] is True
    assert any("unique/candidate keys non verificati" in note for note in approx["notes"])

    exact = profile_parquet(
        path,
        columns=specs,
        options=ProfileOptions(exact_distinct=True, primary_keys=(("id",),)),
    ).to_dict()
    assert exact["columns"]["codice_fiscale"]["cardinality"]["mode"] == "exact"
    assert exact["columns"]["codice_fiscale"]["cardinality"]["unique"] is True
    assert exact["duplicates"]["candidate_single_columns"] == [
        {"columns": ["codice_fiscale"], "mode": "exact", "unique": True}
    ]
    assert exact["duplicates"]["candidate_single_columns_skipped"] is None


def test_invalid_options_and_unknown_columns(tmp_path: Path) -> None:
    path = _parquet(tmp_path / "inv.parquet", "CREATE TABLE t AS SELECT 1 AS id")
    with pytest.raises(ValueError):
        ProfileOptions(depth="fast")
    with pytest.raises(ValueError):
        ProfileOptions(top_n=0)
    with pytest.raises(ValueError):
        ProfileOptions(quantiles=(1.5,))
    with pytest.raises(ValueError):
        profile_parquet(path, options=ProfileOptions(columns=("missing",)))
    with pytest.raises(ValueError):
        profile_parquet(
            path,
            options=ProfileOptions(depth="deep", deep_columns=("missing",)),
        )


def test_profile_parquet_gcs_uri_keeps_remote_source_and_uses_https(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from contextlib import contextmanager

    import toolkit.core.layer_profile as layer_profile
    from lab_connectors.gcs.paths import public_url

    assert (
        public_url("gs://bucket/dir/remote.parquet")
        == "https://storage.googleapis.com/bucket/dir/remote.parquet"
    )

    local = _parquet(
        tmp_path / "remote.parquet",
        "CREATE TABLE t AS SELECT 1 AS id",
    )
    captured: dict[str, str] = {}

    @contextmanager
    def fake_gcs_connect(ref: str):
        captured["ref"] = ref
        with safe_connect() as con:
            yield con

    monkeypatch.setattr(layer_profile, "gcs_connect", fake_gcs_connect)
    monkeypatch.setattr(layer_profile, "public_url", lambda _uri: str(local))

    result = profile_parquet("gs://bucket/dir/remote.parquet")
    data = result.to_dict()
    assert captured["ref"] == str(local)
    assert data["source"] == {"kind": "parquet", "path": "gs://bucket/dir/remote.parquet"}
    assert data["structure"]["row_count"] == 1
