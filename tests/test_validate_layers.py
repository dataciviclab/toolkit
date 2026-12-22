import json
from tests.helpers import write_parquet
from pathlib import Path
import re
from types import SimpleNamespace

import pytest

from toolkit.raw.validate import validate_raw_output
from toolkit.clean.validate import validate_clean, run_clean_validation, validate_promotion
from toolkit.core.config import TransitionConfig
from toolkit.core.validation import check_transitions
from toolkit.mart.validate import run_mart_validation, validate_mart
from toolkit.core.validation import write_validation_json


def _noop(*_a, **_k):
    return None


_noop_logger = SimpleNamespace(info=_noop, debug=_noop, warning=_noop, error=_noop)


def _assert_portable_json_report(path: Path, *, root: Path, field: str, expected: str):
    payload = json.loads(path.read_text(encoding="utf-8"))
    serialized = json.dumps(payload, ensure_ascii=False)

    assert not re.search(r"[A-Za-z]:\\\\", serialized)
    assert '": "/' not in serialized
    assert '": "\\\\' not in serialized
    assert str(root.resolve()) not in serialized
    assert payload["summary"][field] == expected


@pytest.mark.policy
def test_validate_raw_detects_html_in_csv(tmp_path: Path):
    out_dir = tmp_path / "raw"
    out_dir.mkdir(parents=True, exist_ok=True)

    # finto CSV che in realtà è HTML (pagina di errore)
    bad = out_dir / "data.csv"
    bad.write_text("<html><body>error</body></html>", encoding="utf-8")

    files_written = [{"file": "data.csv", "bytes": bad.stat().st_size, "sha256": "fake"}]
    res = validate_raw_output(out_dir, files_written)

    assert res.ok is False
    assert any("contain HTML" in e for e in res.errors)


@pytest.mark.policy
def test_validate_clean_ok_and_missing_required(tmp_path: Path):
    p = tmp_path / "clean.parquet"
    write_parquet(p, "CREATE TABLE t AS SELECT 1 AS a, 'x' AS b")

    ok = validate_clean(p, required=["a", "b"])
    assert ok.ok is True
    assert ok.summary["row_count"] == 1

    bad = validate_clean(p, required=["missing_col"])
    assert bad.ok is False
    assert any("Missing required columns" in e for e in bad.errors)


@pytest.mark.policy
def test_validate_clean_report_uses_root_relative_path(tmp_path: Path):
    root = tmp_path / "root"
    parquet = root / "data" / "clean" / "demo" / "2024" / "demo_2024_clean.parquet"
    parquet.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS a, 'x' AS b")

    result = validate_clean(parquet, required=["a", "b"], root=root)
    report = write_validation_json(parquet.parent / "_validate" / "clean_validation.json", result)

    _assert_portable_json_report(
        report,
        root=root,
        field="path",
        expected="data/clean/demo/2024/demo_2024_clean.parquet",
    )


@pytest.mark.policy
def test_validate_mart_required_tables(tmp_path: Path):
    d = tmp_path / "mart"
    d.mkdir(parents=True, exist_ok=True)

    write_parquet(d / "foo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    res = validate_mart(d, required_tables=["foo", "bar"])
    assert res.ok is False
    assert any("Missing required MART tables" in e for e in res.errors)


@pytest.mark.policy
def test_validate_mart_min_rows_rule(tmp_path: Path):
    d = tmp_path / "mart"
    d.mkdir(parents=True, exist_ok=True)

    write_parquet(d / "foo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    bad = validate_mart(d, table_rules={"foo": {"min_rows": 2}})
    assert bad.ok is False
    assert any("[foo] row_count too small: 1 < 2" in e for e in bad.errors)

    ok = validate_mart(d, table_rules={"foo": {"min_rows": 1}})
    assert ok.ok is True


@pytest.mark.policy
def test_validate_mart_warns_on_orphan_table_rules_against_declared_tables(tmp_path: Path):
    d = tmp_path / "mart"
    d.mkdir(parents=True, exist_ok=True)

    write_parquet(d / "foo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    result = validate_mart(
        d,
        declared_tables=["foo"],
        table_rules={"bar": {"min_rows": 1}},
    )

    assert result.ok is True
    assert any("not declared in mart.tables" in warning for warning in result.warnings)
    assert result.summary["declared_tables"] == ["foo"]
    assert result.summary["orphan_table_rules"] == ["bar"]


@pytest.mark.policy
def test_validate_mart_report_uses_root_relative_dir(tmp_path: Path):
    root = tmp_path / "root"
    mart_dir = root / "data" / "mart" / "demo" / "2024"
    mart_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(mart_dir / "foo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    result = validate_mart(mart_dir, required_tables=["foo"], root=root)
    report = write_validation_json(mart_dir / "_validate" / "mart_validation.json", result)

    _assert_portable_json_report(
        report,
        root=root,
        field="dir",
        expected="data/mart/demo/2024",
    )


@pytest.mark.policy
def test_validate_mart_max_null_pct_rule(tmp_path: Path):
    d = tmp_path / "mart"
    d.mkdir(parents=True, exist_ok=True)

    # Two rows: one has NULL (50% nulls > 10% threshold)
    write_parquet(
        d / "foo.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1), (NULL)) v(valore)",
    )

    bad = validate_mart(d, table_rules={"foo": {"max_null_pct": {"valore": 0.1}}})
    assert bad.ok is False
    assert any("null_pct too high" in e for e in bad.errors)

    ok = validate_mart(d, table_rules={"foo": {"max_null_pct": {"valore": 0.6}}})
    assert ok.ok is True


@pytest.mark.policy
def test_check_transitions_warns_on_row_drop_over_threshold_and_removed_columns() -> None:
    transition_profiles = [
        {
            "target_name": "mart_demo",
            "source_row_count": 100,
            "target_row_count": 70,
            "removed_columns": ["col_a", "col_b"],
        }
    ]

    report = check_transitions(
        transition_profiles,
        TransitionConfig(
            max_row_drop_pct=20, warn_removed_columns=True, fail_on_row_drop_exceeded=False
        ),
    )

    assert report["warnings_count"] == 2
    assert len(report["warnings"]) == 2
    assert report["profiles_count"] == 1
    assert any("row drop 30.0%" in warning for warning in report["warning_messages"])
    assert any("net drop" in warning for warning in report["warning_messages"])
    assert any(item["kind"] == "row_drop_pct" for item in report["warnings"])
    assert any(item["kind"] == "removed_columns" for item in report["warnings"])


@pytest.mark.policy
def test_check_transitions_respects_optional_threshold_and_removed_columns_toggle() -> None:
    transition_profiles = [
        {
            "target_name": "mart_demo",
            "source_row_count": 100,
            "target_row_count": 70,
            "removed_columns": ["col_a"],
        }
    ]

    no_threshold = check_transitions(
        transition_profiles,
        TransitionConfig(max_row_drop_pct=None, warn_removed_columns=False),
    )
    assert no_threshold["warning_messages"] == []
    assert no_threshold["warnings"] == []

    removed_only = check_transitions(
        transition_profiles,
        TransitionConfig(max_row_drop_pct=None, warn_removed_columns=True),
    )
    assert len(removed_only["warnings"]) == 1
    assert removed_only["warnings"][0]["kind"] == "removed_columns"
    assert "columns removed from clean" in removed_only["warning_messages"][0]


@pytest.mark.policy
def test_run_mart_validation_merges_transition_warnings_into_report(tmp_path: Path):
    root = tmp_path / "root"
    mart_dir = root / "data" / "mart" / "demo" / "2024"
    mart_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(mart_dir / "mart_demo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    (mart_dir / "metadata.json").write_text(
        json.dumps(
            {
                "outputs": [{"name": "mart_demo", "path": "mart_demo.parquet"}],
                "transition_profiles": [
                    {
                        "target_name": "mart_demo",
                        "source_row_count": 100,
                        "target_row_count": 70,
                        "removed_columns": ["legacy_col"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    cfg = make_config(
        root=root,
        base_dir=root,
        dataset="demo",
        mart={
            "tables": [{"name": "mart_demo", "sql": "sql/mart_demo.sql"}],
            "required_tables": ["mart_demo"],
            "validate": {
                "transition": {
                    "max_row_drop_pct": 20,
                    "warn_removed_columns": True,
                    "fail_on_row_drop_exceeded": False,
                }
            },
        },
    )

    summary = run_mart_validation(cfg, 2024, logger=_noop_logger)

    assert summary["passed"] is True
    assert summary["warnings_count"] == 2

    warnings = summary.get("warnings") or []
    assert len(warnings) == 2
    assert any("row drop 30.0%" in warning for warning in warnings)
    assert any("net drop" in warning for warning in warnings)
    sections = summary.get("sections") or {}
    transition = sections.get("transition") or {}
    assert transition.get("profiles_count") == 1
    assert transition.get("warnings_count") == 2
    assert transition.get("config") == {
        "max_row_drop_pct": 20.0,
        "warn_removed_columns": True,
        "fail_on_row_drop_exceeded": False,
    }
    transition_warnings = transition.get("warnings") or []
    assert any(item["kind"] == "row_drop_pct" for item in transition_warnings)
    assert any(item["kind"] == "removed_columns" for item in transition_warnings)


@pytest.mark.parametrize(
    ("validate_cfg", "expect_pass"),
    [
        (None, True),
        ({"infer_not_null": True}, False),
        ({"infer_not_null": True, "infer_not_null_exclude": ["col_beta"]}, True),
    ],
    ids=["default-off", "opt-in", "opt-in-exclude"],
)
@pytest.mark.policy
def test_run_clean_validation_not_null_inference_is_opt_in(
    tmp_path: Path, validate_cfg: dict | None, expect_pass: bool
):
    """L'inferenza NOT NULL da raw completo è opt-in e escludibile.

    Regressione #609: un clean che azzera sentinelle crea NULL da un raw
    completo; l'inferenza implicita faceva fallire la validazione. Default
    false ripristina il comportamento storico.
    """
    root = tmp_path / "root"
    dataset = "demo"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "data.csv").write_text("col_alpha,col_beta\n1,2\n", encoding="utf-8")
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True, exist_ok=True)
    (profile_dir / "raw_profile.json").write_text(
        json.dumps(
            {
                "columns_raw": ["col_alpha", "col_beta"],
                "columns_norm": ["col_alpha", "col_beta"],
                "row_count": 2,
                "null_counts": {"col_alpha": 0.0, "col_beta": 0.0},
            }
        ),
        encoding="utf-8",
    )

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    clean_file = clean_dir / f"{dataset}_{year}_clean.parquet"
    write_parquet(
        clean_file,
        "CREATE TABLE t AS SELECT 1 AS col_alpha, NULL::INTEGER AS col_beta UNION ALL SELECT 2, 3",
    )
    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "input_files": ["data.csv"],
                "output_profile": {
                    "columns": [
                        {"name": "col_alpha", "type": "INTEGER"},
                        {"name": "col_beta", "type": "INTEGER"},
                    ],
                    "row_count": 2,
                },
                "outputs": [clean_file.name],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    clean_cfg = {"validate": validate_cfg} if validate_cfg else {}
    cfg = make_config(root=root, base_dir=root, dataset=dataset, clean=clean_cfg)
    summary = run_clean_validation(cfg, year, logger=_noop_logger)

    assert summary["passed"] is expect_pass
    if not expect_pass:
        assert any(
            "col_beta" in str(err) and "NULLs" in str(err) for err in summary.get("errors", [])
        ), summary.get("errors")


@pytest.mark.policy
@pytest.mark.policy
def test_run_clean_validation_uses_columns_raw_from_raw_profile(tmp_path: Path):
    """Regression test for issue #145: raw_col_count must come from columns_raw in
    raw_profile.json, not from _profile_raw_input which may read the CSV with
    broken read_params_used and get placeholder names (column00, column01, ...)."""
    root = tmp_path / "root"
    dataset = "demo"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "data.csv").write_text("a,b,c\n1,2,3\n", encoding="utf-8")

    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True, exist_ok=True)
    real_columns = ["col_alpha", "col_beta", "col_gamma"]
    (profile_dir / "raw_profile.json").write_text(
        json.dumps(
            {
                "columns_raw": real_columns,
                "columns_norm": [c.lower() for c in real_columns],
                "row_count": 1,
            }
        ),
        encoding="utf-8",
    )

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet",
        "CREATE TABLE t AS SELECT 1 AS col_alpha, 2 AS col_beta",
    )

    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "input_files": ["data.csv"],
                "read_params_used": {"header": False},
                "output_profile": {
                    "columns": [
                        {"name": "col_alpha", "type": "INTEGER"},
                        {"name": "col_beta", "type": "INTEGER"},
                    ],
                    "row_count": 1,
                },
                "outputs": [],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    cfg = make_config(root=root, base_dir=root, dataset=dataset)

    summary = run_clean_validation(cfg, year, logger=_noop_logger)

    assert summary["stats"]["raw_cols"] == len(real_columns)
    assert summary["stats"]["col_drop_count"] == len(real_columns) - 2

    # raw_probe_source must be "raw_profile" when profile exists
    assert summary["stats"].get("raw_probe_source") == "raw_profile"


@pytest.mark.policy
def test_run_clean_validation_raw_probe_source_legacy_autodetect(tmp_path: Path):
    """When no profile exists and a CSV raw file is present, validation falls back
    to read_csv(auto_detect=true) and sets raw_probe_source = 'legacy_autodetect'."""
    root = tmp_path / "root"
    dataset = "demo"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    # No profile created — simulating a candidate that hasn't run init
    (raw_dir / "data.csv").write_text("col1,col2,col3\nval1,val2,val3\n", encoding="utf-8")

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet",
        "CREATE TABLE t AS SELECT 1 AS col1, 2 AS col2",
    )

    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "input_files": ["data.csv"],
                "read_params_used": {},
                "output_profile": {
                    "columns": [
                        {"name": "col1", "type": "INTEGER"},
                        {"name": "col2", "type": "INTEGER"},
                    ],
                    "row_count": 1,
                },
                "outputs": [],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    cfg = make_config(root=root, base_dir=root, dataset=dataset)
    logger = _noop_logger

    result = run_clean_validation(cfg, year, logger=logger)

    # With no profile, the probe must fall back to legacy autodetect
    assert result["stats"].get("raw_probe_source") == "legacy_autodetect"
    # Fallback message now goes to logger.debug, not to warnings


@pytest.mark.policy
def test_run_clean_validation_raw_probe_source_unavailable_when_no_raw_file(
    tmp_path: Path,
):
    """When neither profile nor raw file exist, raw_probe_source = 'unavailable'."""
    root = tmp_path / "root"
    dataset = "demo"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    # No profile, no raw file

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet", "CREATE TABLE t AS SELECT 1 AS col1"
    )

    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "input_files": ["data.csv"],
                "read_params_used": {},
                "output_profile": {
                    "columns": [{"name": "col1", "type": "INTEGER"}],
                    "row_count": 1,
                },
                "outputs": [],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    cfg = make_config(root=root, base_dir=root, dataset=dataset)
    logger = _noop_logger

    result = run_clean_validation(cfg, year, logger=logger)

    assert result["stats"].get("raw_probe_source") == "unavailable"


def _read_warnings_from_validation_report(clean_dir: Path) -> list[str]:
    """Read warnings from the written validation JSON (legacy, file may not exist)."""
    report_path = clean_dir / "_validate" / "clean_validation.json"
    if report_path.exists():
        data = json.loads(report_path.read_text(encoding="utf-8"))
        return data.get("warnings", [])
    return []


@pytest.mark.policy
def test_ensure_dict_preserves_validate_alias() -> None:
    """Verify ensure_dict converts validate_config -> validate (by_alias=True)."""
    from toolkit.core.config import PipelineConfig, CleanConfig, MartConfig

    cfg = PipelineConfig(
        base_dir=Path("/tmp"),
        root=Path("/tmp/out"),
        root_source="test",
        dataset="test",
        years=[2024],
        clean=CleanConfig.from_dict(
            {
                "sql": "sql/clean.sql",
                "validate": {
                    "primary_key": "id",
                    "not_null": "val",
                    "ranges": {"a": {"min": 0, "max": 100}},
                },
            }
        ),
        mart=MartConfig.from_dict(
            {
                "tables": [{"name": "m1", "sql": "sql/mart/m1.sql"}],
                "validate": {
                    "transition": {"max_row_drop_pct": 10},
                },
            }
        ),
    )

    from toolkit.core.config import ensure_dict

    clean_dict = ensure_dict(cfg.clean)
    assert "validate" in clean_dict, (
        f"expected 'validate' key in clean_dict, got keys: {list(clean_dict.keys())}"
    )
    v = clean_dict["validate"]
    assert v["primary_key"] == ["id"], f"validate.primary_key={v.get('primary_key')}"
    assert v["not_null"] == ["val"]
    assert v["ranges"]["a"]["min"] == 0

    mart_dict = ensure_dict(cfg.mart)
    assert "validate" in mart_dict, (
        f"expected 'validate' key in mart_dict, got keys: {list(mart_dict.keys())}"
    )
    mv = mart_dict["validate"]
    assert mv["transition"]["max_row_drop_pct"] == 10


@pytest.mark.regression
def test_validate_promotion_fallback_row_count_when_profile_has_null(tmp_path: Path):
    """Regression: raw_profile.json con row_count=null ma columns_raw presenti.

    validate_promotion() deve fare fallback al conteggio effettivo dei file raw
    invece di usare row_count=None, altrimenti il gate di transizione non vede
    la perdita di righe.
    """
    root = tmp_path / "root"
    dataset = "test"
    year = 2024

    # Raw dir con CSV da 4 righe (1 header + 3 dati)
    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "data.csv").write_text("a,b,c\n1,2,3\n4,5,6\n7,8,9\n", encoding="utf-8")

    # Profilo raw SALVATO ma con row_count=null (il caso reale pnrr-progetti)
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True, exist_ok=True)
    (profile_dir / "raw_profile.json").write_text(
        json.dumps(
            {
                "row_count": None,
                "columns_raw": ["a", "b", "c"],
                "columns_norm": ["a", "b", "c"],
            }
        ),
        encoding="utf-8",
    )

    # Clean dir con 2 righe (drop di 1 riga)
    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    from tests.helpers import write_parquet

    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,2,3), (4,5,6)) v(a,b,c)",
    )

    clean_meta = {
        "input_files": ["data.csv"],
        "read_params_used": {"delim": ",", "header": True},
        "output_profile": {
            "columns": [
                {"name": "a", "type": "INTEGER"},
                {"name": "b", "type": "INTEGER"},
                {"name": "c", "type": "INTEGER"},
            ],
            "row_count": 2,
        },
        "outputs": [f"{dataset}_{year}_clean.parquet"],
    }
    (clean_dir / "metadata.json").write_text(json.dumps(clean_meta), encoding="utf-8")

    transition = TransitionConfig(max_row_drop_pct=10, fail_on_row_drop_exceeded=True)

    result = validate_promotion(raw_dir, clean_dir, root=root, transition=transition)

    # Deve fallire: 3 raw rows → 2 clean rows = 33% drop > 10% soglia
    assert result.ok is False, (
        f"Expected transition error (33% drop > 10%), got ok=True. errors={result.errors}"
    )
    assert any("row drop" in e.lower() for e in result.errors), (
        f"Expected row drop error, got: {result.errors}"
    )


@pytest.mark.pure_unit
def test_read_cfg_from_clean_metadata_drops_audit_keys():
    """Le chiavi di audit (inject_column) non sono opzioni di lettura."""
    from toolkit.clean.validate import _read_cfg_from_clean_metadata

    cfg = _read_cfg_from_clean_metadata(
        {
            "read_params_used": {
                "delim": ",",
                "header": False,
                "columns": {"col0": "VARCHAR"},
                "inject_column": {"tipo_carico": {"a.csv": "total"}},
            }
        }
    )

    assert "inject_column" not in cfg
    assert cfg["delim"] == ","
    assert cfg["header"] is False
    assert cfg["columns"] == {"col0": "VARCHAR"}


@pytest.mark.regression
def test_validate_promotion_ignores_inject_column_in_read_params(tmp_path: Path):
    """Regression: read_params_used con inject_column non deve far fallire la validazione.

    La validazione di promozione ri-profila il raw riusando `read_params_used`,
    che contiene anche `inject_column` (metadato di audit). Senza filtro,
    `normalize_read_cfg` rifiuta la chiave e il clean fallisce a valle del run
    (caso reale: dataset multi-source con inject_column, es. terna_load_oraria).
    """
    root = tmp_path / "root"
    dataset = "test"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "total.csv").write_text("a,b,c\n1,2,3\n4,5,6\n", encoding="utf-8")

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,2,3)) v(a,b,c)",
    )

    clean_meta = {
        "input_files": ["total.csv"],
        "read_params_used": {
            "delim": ",",
            "header": False,
            "inject_column": {"tipo_carico": {"total.csv": "total"}},
        },
        "output_profile": {
            "columns": [
                {"name": "a", "type": "INTEGER"},
                {"name": "b", "type": "INTEGER"},
                {"name": "c", "type": "INTEGER"},
            ],
            "row_count": 1,
        },
        "outputs": [f"{dataset}_{year}_clean.parquet"],
    }
    (clean_dir / "metadata.json").write_text(json.dumps(clean_meta), encoding="utf-8")

    # Senza il filtro questo solleva ValueError("Unsupported clean.read options ...")
    result = validate_promotion(raw_dir, clean_dir, root=root)

    assert result is not None
    assert isinstance(result.ok, bool)


@pytest.mark.contract
def test_validate_promotion_errors_on_ignore_errors_rejected_rows(tmp_path: Path):
    """B4: i metadata clean con reject diventano errore, salvo opt-out esplicito."""
    root = tmp_path / "root"
    dataset = "test"
    year = 2024

    raw_dir = root / "data" / "raw" / dataset / str(year)
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "total.csv").write_text("a,b,c\n1,2,3\n4,5,6\n", encoding="utf-8")

    clean_dir = root / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(
        clean_dir / f"{dataset}_{year}_clean.parquet",
        "CREATE TABLE t AS SELECT * FROM (VALUES (1,2,3),(4,5,6)) v(a,b,c)",
    )

    clean_meta = {
        "input_files": ["total.csv"],
        "read_params_used": {
            "delim": ",",
            "header": False,
            "rejected_rows": 2,
            "reject_reasons": {"MISSING COLUMNS": 2},
            "ignore_errors_strict_readable": False,
        },
        "output_profile": {
            "columns": [
                {"name": "a", "type": "INTEGER"},
                {"name": "b", "type": "INTEGER"},
                {"name": "c", "type": "INTEGER"},
            ],
            "row_count": 2,
        },
        "outputs": [f"{dataset}_{year}_clean.parquet"],
    }
    (clean_dir / "metadata.json").write_text(json.dumps(clean_meta), encoding="utf-8")

    result = validate_promotion(raw_dir, clean_dir, root=root)

    assert not result.ok
    joined_errors = "\n".join(result.errors)
    assert "scartato 2 righe" in joined_errors
    assert "allow_rejected_rows" in joined_errors
    assert "NON e' leggibile senza ignore_errors" in "\n".join(result.warnings)

    # Opt-out esplicito: torna warning, non errore.
    clean_meta["read_params_used"]["allow_rejected_rows"] = True
    (clean_dir / "metadata.json").write_text(json.dumps(clean_meta), encoding="utf-8")
    allowed = validate_promotion(raw_dir, clean_dir, root=root)
    assert allowed.ok
    assert "scartato 2 righe" in "\n".join(allowed.warnings)


# ---------------------------------------------------------------------------
# Gap 5 — Transition errors when fail_on_row_drop_exceeded=True
# ---------------------------------------------------------------------------


@pytest.mark.policy
def test_check_transitions_errors_when_fail_on_row_drop_exceeded_true() -> None:
    """Con fail_on_row_drop_exceeded=True, il row drop eccessivo produce
    errori (non warnings) e impatta ok=False."""
    profiles = [
        {
            "target_name": "mart_demo",
            "source_row_count": 100,
            "target_row_count": 50,  # 50% drop > 20% soglia
            "removed_columns": [],
        }
    ]

    # Default: solo warning (comportamento attuale, backward compat)
    default_report = check_transitions(
        profiles,
        TransitionConfig(max_row_drop_pct=20, fail_on_row_drop_exceeded=False),
    )
    assert default_report["warnings_count"] == 1
    assert default_report["errors_count"] == 0
    assert any("row drop" in w for w in default_report["warning_messages"])

    # fail_on_row_drop_exceeded=True: errore invece di warning
    fail_report = check_transitions(
        profiles,
        TransitionConfig(max_row_drop_pct=20, fail_on_row_drop_exceeded=True),
    )
    assert fail_report["errors_count"] == 1
    assert fail_report["warnings_count"] == 0
    assert any("row drop" in e for e in fail_report["error_messages"])
    assert len(fail_report["errors"]) == 1
    assert fail_report["errors"][0]["kind"] == "row_drop_pct"


@pytest.mark.policy
def test_check_transitions_respects_fail_on_row_drop_exceeded_threshold() -> None:
    """Con fail_on_row_drop_exceeded=True, drop sotto soglia continua a
    non produrre ne' errori ne' warnings (come prima)."""
    profiles = [
        {
            "target_name": "mart_demo",
            "source_row_count": 100,
            "target_row_count": 95,  # 5% drop < 20% soglia
            "removed_columns": [],
        }
    ]

    report = check_transitions(
        profiles,
        TransitionConfig(max_row_drop_pct=20, fail_on_row_drop_exceeded=True),
    )
    assert report["errors_count"] == 0
    assert report["warnings_count"] == 0
    assert report["error_messages"] == []
    assert report["warning_messages"] == []


@pytest.mark.policy
def test_run_mart_validation_transition_errors_set_ok_false(tmp_path: Path):
    """run_mart_validation con fail_on_row_drop_exceeded=True deve
    propagare le transizioni come errori e marcare ok=False."""
    root = tmp_path / "root"
    mart_dir = root / "data" / "mart" / "demo" / "2024"
    mart_dir.mkdir(parents=True, exist_ok=True)
    write_parquet(mart_dir / "mart_demo.parquet", "CREATE TABLE t AS SELECT 1 AS k")

    (mart_dir / "metadata.json").write_text(
        json.dumps(
            {
                "outputs": [{"name": "mart_demo", "path": "mart_demo.parquet"}],
                "transition_profiles": [
                    {
                        "target_name": "mart_demo",
                        "source_row_count": 100,
                        "target_row_count": 50,  # 50% drop > 20% soglia
                        "removed_columns": [],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    from tests.helpers import make_config

    cfg = make_config(
        root=root,
        base_dir=root,
        dataset="demo",
        mart={
            "tables": [{"name": "mart_demo", "sql": "sql/mart_demo.sql"}],
            "required_tables": ["mart_demo"],
            "validate": {
                "transition": {
                    "max_row_drop_pct": 20,
                    "fail_on_row_drop_exceeded": True,
                }
            },
        },
    )

    summary = run_mart_validation(cfg, 2024, logger=_noop_logger)

    assert summary["passed"] is False, (
        f"Expected failed with fail_on_row_drop_exceeded=True, got: {summary}"
    )
    assert summary["errors_count"] >= 1, "Expected at least 1 transition error"

    # Verifica che il summary contenga l'errore
    errors = summary.get("errors") or []
    assert len(errors) >= 1
    assert any("row drop" in e for e in errors)


# ---------------------------------------------------------------------------
# Gap 1 — Quality score nella validazione
# ---------------------------------------------------------------------------


@pytest.mark.policy
def test_quality_score_perfect_dataset():
    """0 errori, 0 warnings → score=100, verdict='buona'."""
    from toolkit.core.validation import _compute_quality_score, _quality_verdict

    score = _compute_quality_score(0, 0)
    assert score == 100
    assert _quality_verdict(score) == "buona"


@pytest.mark.policy
def test_quality_score_with_errors():
    """Gli errori pesano -20 ciascuno."""
    from toolkit.core.validation import _compute_quality_score, _quality_verdict

    # 1 errore → 80, ancora buona
    score = _compute_quality_score(1, 0)
    assert score == 80
    assert _quality_verdict(score) == "buona"

    # 3 errori → 40, scarsa
    score = _compute_quality_score(3, 0)
    assert score == 40
    assert _quality_verdict(score) == "scarsa"


@pytest.mark.policy
def test_quality_score_with_warnings():
    """I warnings pesano -5 ciascuno — visibili ma non bloccanti."""
    from toolkit.core.validation import _compute_quality_score, _quality_verdict

    # 6 warnings → 70, accettabile
    score = _compute_quality_score(0, 6)
    assert score == 70
    assert _quality_verdict(score) == "accettabile"

    # 1 errore + 4 warnings → 60, accettabile
    score = _compute_quality_score(1, 4)
    assert score == 60
    assert _quality_verdict(score) == "accettabile"


@pytest.mark.policy
def test_quality_score_clamped():
    """Score non scende sotto 0 ne' supera 100."""
    from toolkit.core.validation import _compute_quality_score

    # 100 errori → clamped a 0
    score = _compute_quality_score(100, 0)
    assert score == 0

    # errori negativi (non dovrebbe capitare) → clamped a 100
    score = _compute_quality_score(-1, 0)
    assert score == 100


@pytest.mark.policy
def test_build_validation_summary_includes_quality_score():
    """build_validation_summary() deve includere quality_score e quality_verdict."""
    from toolkit.core.validation import ValidationResult, build_validation_summary

    result = ValidationResult(
        ok=True,
        errors=[],
        warnings=["warning 1", "warning 2"],
    )
    summary = build_validation_summary(result)

    assert "quality_score" in summary
    assert "quality_verdict" in summary
    assert summary["quality_score"] == 90  # 100 - 2*5 = 90
    assert summary["quality_verdict"] == "buona"


@pytest.mark.policy
def test_build_validation_summary_passed_true_with_warnings_has_reduced_score():
    """Un dataset con passed=True ma warnings deve avere quality_score < 100."""
    from toolkit.core.validation import ValidationResult, build_validation_summary

    result = ValidationResult(
        ok=True,  # passed
        errors=[],
        warnings=["w1", "w2", "w3"],
    )
    summary = build_validation_summary(result)

    assert summary["passed"] is True
    assert summary["quality_score"] == 85  # 100 - 3*5 = 85
    assert summary["warnings_count"] == 3


@pytest.mark.policy
def test_sql_uses_dynamic_columns_detects_unpivot(tmp_path: Path) -> None:
    """UNPIVOT + COLUMNS() = colonne consumate per pattern, non per nome."""
    from toolkit.clean.validate import _sql_uses_dynamic_columns

    sql = tmp_path / "clean.sql"
    sql.write_text(
        "UNPIVOT wide ON COLUMNS('^[0-9]') INTO NAME mese VALUE valore",
        encoding="utf-8",
    )
    cfg = SimpleNamespace(
        clean=SimpleNamespace(sql="clean.sql"),
        resolve=lambda p: tmp_path / p,
    )
    assert _sql_uses_dynamic_columns(cfg) is True

    sql.write_text("SELECT * FROM raw_input", encoding="utf-8")
    assert _sql_uses_dynamic_columns(cfg) is False
