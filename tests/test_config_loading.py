"""Tests for config loading: happy path, path resolution, env vars, repo layout."""

from pathlib import Path

import pytest

from toolkit.core.config import RawSourceConfig, load_config


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# Base YAML structure shared by most tests.
# All tests use this as foundation; overrides add/replace keys.
YAML_BASE = {
    "root": None,
    "dataset": {"name": "demo", "years": [2022]},
    "raw": {
        "sources": [
            {
                "type": "local_file",
                "args": {"path": "unused.csv"},
            }
        ]
    },
    "clean": {},
    "mart": {},
}


def _yml(path: Path, **overrides) -> Path:
    """Write a dataset.yml merging YAML_BASE with per-test overrides.

    Args:
        path: path to write to (yml file)
        **overrides: top-level keys to override in YAML_BASE
                    (e.g. root=".", raw={...})
                    Special keys: 'years' is merged into dataset.years.

    Returns:
        The path (unchanged, for chaining with load_config)
    """
    import copy
    import yaml

    merged = copy.deepcopy(YAML_BASE)
    # years goes inside dataset block
    if "years" in overrides:
        merged["dataset"]["years"] = overrides.pop("years")
    merged.update(overrides)
    path.write_text(yaml.safe_dump(merged, sort_keys=False), encoding="utf-8")
    return path


def _yml_str(path: Path, body: str) -> Path:
    """Write a dataset.yml from an explicit multi-line YAML string.

    Use for complex structures (mart.tables, cross_year) that are
    easier to express inline than via _yml overrides.
    """
    path.write_text(body.strip() + "\n", encoding="utf-8")
    return path


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


@pytest.mark.contract
def test_load_config_ok(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml(yml, years=[2022, 2023])

    cfg = load_config(yml)
    assert cfg.dataset == "demo"
    assert cfg.years == [2022, 2023]
    assert cfg.base_dir == tmp_path
    assert cfg.root == tmp_path
    assert cfg.root_source == "base_dir_fallback"


@pytest.mark.contract
def test_load_config_reads_clean_validate_infer_not_null(tmp_path: Path):
    yml = _yml(
        tmp_path / "dataset.yml",
        clean={
            "validate": {
                "infer_not_null": True,
                "infer_not_null_exclude": ["col_beta"],
            }
        },
    )
    cfg = load_config(yml)
    assert cfg.clean.validate is not None
    assert cfg.clean.validate.infer_not_null is True
    assert cfg.clean.validate.infer_not_null_exclude == ["col_beta"]
    assert cfg.clean.validate.to_dict()["infer_not_null"] is True
    assert cfg.clean.validate.to_dict()["infer_not_null_exclude"] == ["col_beta"]


@pytest.mark.contract
def test_load_config_parses_duckdb_memory_limit(tmp_path: Path):
    """duckdb.memory_limit viene letto e default assente → None."""
    yml = tmp_path / "dataset.yml"
    _yml(yml, years=[2024], duckdb={"memory_limit": "4GB"})

    cfg = load_config(yml)
    assert cfg.duckdb is not None
    assert cfg.duckdb.memory_limit == "4GB"


@pytest.mark.contract
def test_load_config_duckdb_defaults_to_none(tmp_path: Path):
    """Senza blocco duckdb: nessun override (default lab 2GB)."""
    yml = tmp_path / "dataset.yml"
    _yml(yml, years=[2024])

    cfg = load_config(yml)
    assert cfg.duckdb is None


@pytest.mark.policy
def test_load_config_parses_mart_transition_config(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml(
        yml,
        years=[2024],
        mart={
            "validate": {"transition": {"max_row_drop_pct": 12.5, "warn_removed_columns": "false"}}
        },
    )

    from dataclasses import asdict

    cfg = load_config(yml)
    assert cfg.mart.validate.transition is not None
    assert {k: v for k, v in asdict(cfg.mart.validate.transition).items() if v is not None} == {
        "max_row_drop_pct": 12.5,
        "warn_removed_columns": False,
        "fail_on_row_drop_exceeded": True,
    }


@pytest.mark.policy
def test_load_config_parses_clean_promotion_config(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml(
        yml,
        years=[2024],
        clean={
            "validate": {"promotion": {"max_row_drop_pct": 8.5, "warn_removed_columns": "false"}}
        },
    )

    from dataclasses import asdict

    cfg = load_config(yml)
    assert cfg.clean.validate.promotion is not None
    assert {k: v for k, v in asdict(cfg.clean.validate.promotion).items() if v is not None} == {
        "max_row_drop_pct": 8.5,
        "warn_removed_columns": False,
        "fail_on_row_drop_exceeded": True,
    }


# ---------------------------------------------------------------------------
# Validation / error cases
# ---------------------------------------------------------------------------


@pytest.mark.contract
def test_load_config_model_rejects_invalid_mart_transition_bool(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml(yml, mart={"validate": {"transition": {"warn_removed_columns": "maybe"}}})

    with pytest.raises(ValueError) as e:
        load_config(yml)

    assert "boolean-like" in str(e.value)


@pytest.mark.contract
def test_load_config_missing_dataset_name(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n  years: [2022]\nraw: {sources: [{type: local_file, args: {path: unused.csv}}]}\nclean: {}\nmart: {}",
    )

    with pytest.raises(ValueError) as e:
        load_config(yml)

    assert "dataset.name" in str(e.value)


@pytest.mark.contract
def test_load_config_rejects_duplicate_support_names(tmp_path: Path):
    yml = tmp_path / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}\n"
        "support:\n"
        "  - name: scuole\n"
        "    config: './support_a.yml'\n"
        "    years: [2024]\n"
        "  - name: scuole\n"
        "    config: './support_b.yml'\n"
        "    years: [2025]",
    )

    with pytest.raises(ValueError) as e:
        load_config(yml)

    assert "support[].name values must be unique" in str(e.value)


# ---------------------------------------------------------------------------
# Path resolution
# ---------------------------------------------------------------------------


@pytest.mark.policy
def test_load_config_resolves_relative_paths_from_dataset_dir(tmp_path: Path):
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    (project_dir / "sql" / "mart").mkdir(parents=True)
    (project_dir / "sql" / "cross").mkdir(parents=True)

    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw:\n"
        "  sources:\n"
        "    - type: local_file\n"
        "      args:\n"
        "        path: 'data/raw.csv'\n"
        "clean:\n"
        "  sql: 'sql/clean.sql'\n"
        "mart:\n"
        "  tables:\n"
        "    - name: demo_mart\n"
        "      sql: 'sql/mart/demo.sql'\n"
        "    - name: demo_multi_year\n"
        "      sql: 'sql/multi_year/demo_multi.sql'\n"
        "      years: [2022]\n"
        "      source_layer: clean",
    )

    cfg = load_config(yml)

    assert cfg.base_dir == project_dir.resolve()
    assert cfg.root == (project_dir / "out").resolve()
    assert cfg.root_source == "yml"
    assert cfg.raw.sources[0].args["path"] == (project_dir / "data" / "raw.csv").resolve()
    assert cfg.clean.sql == (project_dir / "sql" / "clean.sql").resolve()
    assert cfg.mart.tables[0].sql == (project_dir / "sql" / "mart" / "demo.sql").resolve()
    # multi-year mart table path resolution (assorbe ex cross_year)
    multi_year_table = cfg.mart.tables[1]
    assert multi_year_table.name == "demo_multi_year"
    assert multi_year_table.sql == (project_dir / "sql" / "multi_year" / "demo_multi.sql").resolve()
    assert multi_year_table.years == [2022]
    assert multi_year_table.source_layer == "clean"


@pytest.mark.policy
def test_load_config_resolves_support_config_paths_from_dataset_dir(tmp_path: Path):
    project_dir = tmp_path / "project"
    support_dir = tmp_path / "support"
    project_dir.mkdir()
    support_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}\n"
        "support:\n"
        "  - name: scuole\n"
        "    config: '../support/dataset.yml'\n"
        "    years: [2024]",
    )

    cfg = load_config(yml)

    assert len(cfg.support) == 1
    s = cfg.support[0]
    assert s.name == "scuole"
    assert s.config == (support_dir / "dataset.yml").resolve()
    assert s.years == [2024]


@pytest.mark.policy
def test_load_config_does_not_normalize_external_repo_path(tmp_path: Path):
    """external repo+path è un path GitHub, non locale: non normalizzare."""
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}\n"
        "support:\n"
        "  - name: gu\n"
        "    type: external\n"
        "    repo: gu-monitor\n"
        "    path: data/gu_acts.parquet\n"
        "  - name: locale\n"
        "    type: file\n"
        "    path: mapping/q.csv",
    )

    cfg = load_config(yml)
    by_name = {s.name: s for s in cfg.support}
    assert by_name["gu"].path == "data/gu_acts.parquet"
    # type:file resta normalizzato sul root candidate
    assert by_name["locale"].path == str((project_dir / "mapping/q.csv").resolve())


@pytest.mark.pure_unit
def test_normalize_paths_external_repo_path_stays_relative(tmp_path: Path):
    """_normalize_paths: external path resta relativo (repo GitHub), file no."""
    from toolkit.core.config import _normalize_paths

    base = tmp_path / "proj"
    data = {
        "support": [
            {"name": "gu", "type": "external", "repo": "gu-monitor", "path": "data/x.parquet"},
            {"name": "f", "type": "file", "path": "mapping/q.csv"},
        ]
    }
    _normalize_paths(data, base)
    assert data["support"][0]["path"] == "data/x.parquet"
    assert data["support"][1]["path"] == str((base / "mapping/q.csv").resolve())


@pytest.mark.policy
def test_load_config_does_not_transform_non_whitelisted_path_like_fields(tmp_path: Path):
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw:\n"
        "  sources:\n"
        "    - type: local_file\n"
        "      args:\n"
        "        path: 'data/raw.csv'\n"
        "        filename: 'nested/raw.csv'\n"
        "clean:\n"
        "  sql: 'sql/clean.sql'\n"
        "  note_path: 'docs/clean.md'\n"
        "mart:\n"
        "  tables:\n"
        "    - name: demo_mart\n"
        "      sql: 'sql/mart/demo.sql'\n"
        "  label_path: 'labels/mart.txt'",
    )

    cfg = load_config(yml)

    assert cfg.raw.sources[0].args["path"] == (project_dir / "data" / "raw.csv").resolve()
    assert cfg.raw.sources[0].args["filename"] == "nested/raw.csv"
    # clean.note_path e mart.label_path sono campi extra non modellati nel nuovo sistema
    # (il vecchio Pydantic li accettava per via di extra="allow")


@pytest.mark.policy
def test_load_config_preserves_year_template_in_raw_local_file_path(tmp_path: Path):
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: './out'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022, 2023]\n"
        "raw:\n"
        "  sources:\n"
        "    - type: local_file\n"
        "      args:\n"
        "        path: 'data/raw_{year}.csv'\n"
        "        filename: 'raw_{year}.csv'\n"
        "clean: {}\n"
        "mart: {}",
    )

    cfg = load_config(yml)

    assert cfg.raw.sources[0].args["path"] == (project_dir / "data" / "raw_{year}.csv").resolve()
    assert cfg.raw.sources[0].args["filename"] == "raw_{year}.csv"


# ---------------------------------------------------------------------------
# Env var / fallback resolution
# ---------------------------------------------------------------------------


@pytest.mark.policy
def test_load_config_uses_dcl_root_when_root_missing(tmp_path: Path, monkeypatch):
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml(yml)

    out_base = tmp_path / "dcl-root"
    monkeypatch.setenv("DCL_ROOT", str(out_base))

    cfg = load_config(yml)

    assert cfg.root == out_base.resolve()
    assert cfg.root_source == "env:DCL_ROOT"


@pytest.mark.policy
def test_load_config_uses_toolkit_outdir_for_managed_smoke_root(tmp_path: Path, monkeypatch):
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml(yml, root="./_smoke_out")

    out_base = tmp_path / "toolkit-out"
    monkeypatch.setenv("TOOLKIT_OUTDIR", str(out_base))

    # Note: nel nuovo config, TOOLKIT_OUTDIR non sovrascrive piu' il root configurato.
    # Il root rimane quello specificato in dataset.yml (./_smoke_out).
    cfg = load_config(yml)
    assert cfg.root == (project_dir / "_smoke_out").resolve()
    assert cfg.root_source == "yml"


@pytest.mark.policy
def test_load_config_uses_base_dir_when_root_missing_and_dcl_root_missing(
    tmp_path: Path, monkeypatch
):
    project_dir = tmp_path / "project"
    project_dir.mkdir()

    yml = project_dir / "dataset.yml"
    _yml(yml)

    monkeypatch.delenv("DCL_ROOT", raising=False)

    cfg = load_config(yml)

    assert cfg.root == project_dir.resolve()
    assert cfg.root_source == "base_dir_fallback"


# ---------------------------------------------------------------------------
# Repo root guard
# ---------------------------------------------------------------------------


REPO_LAYOUT_CASES = [
    # (dataset_rel, root_value)
    ("candidates/demo_dataset", "../../out"),
    ("candidates/demo_dataset/sources/demo_source", "../../../../out"),
    ("support_datasets/demo_support", "../../out"),
]


@pytest.mark.policy
@pytest.mark.parametrize(("dataset_rel", "root_value"), REPO_LAYOUT_CASES)
def test_load_config_resolves_repo_out_for_dataset_incubator_layouts(
    tmp_path: Path,
    dataset_rel: str,
    root_value: str,
):
    repo_root = tmp_path / "dataset-incubator"
    dataset_dir = repo_root / Path(dataset_rel)
    dataset_dir.mkdir(parents=True, exist_ok=True)
    yml = dataset_dir / "dataset.yml"
    _yml_str(
        yml,
        f'root: "{root_value}"\n'
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )

    cfg = load_config(yml, repo_root=repo_root)

    assert cfg.root == (repo_root / "out").resolve()
    assert cfg.root_source == "yml"


@pytest.mark.policy
def test_load_config_accepts_absolute_root_within_repo_when_repo_root_is_provided(tmp_path: Path):
    repo_root = tmp_path / "dataset-incubator"
    dataset_dir = repo_root / "candidates" / "demo_dataset"
    dataset_dir.mkdir(parents=True, exist_ok=True)
    allowed_root = (repo_root / "out").resolve()
    yml = dataset_dir / "dataset.yml"
    _yml_str(
        yml,
        f'root: "{allowed_root.as_posix()}"\n'
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )

    cfg = load_config(yml, repo_root=repo_root)

    assert cfg.root == allowed_root
    assert cfg.root_source == "yml"


@pytest.mark.policy
def test_load_config_rejects_root_outside_repo_when_repo_root_is_provided(tmp_path: Path):
    repo_root = tmp_path / "dataset-incubator"
    dataset_dir = repo_root / "candidates" / "demo_dataset"
    dataset_dir.mkdir(parents=True, exist_ok=True)
    outside_root = tmp_path / "outside"
    yml = dataset_dir / "dataset.yml"
    _yml_str(
        yml,
        f'root: "{outside_root.as_posix()}"\n'
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )

    with pytest.raises(ValueError) as exc:
        load_config(yml, repo_root=repo_root)

    assert "not within repo_root" in str(exc.value)
    assert str(outside_root.resolve()) in str(exc.value)
    assert str(repo_root.resolve()) in str(exc.value)


@pytest.mark.policy
def test_load_config_allows_root_outside_repo_without_repo_root_guard(tmp_path: Path):
    repo_root = tmp_path / "dataset-incubator"
    dataset_dir = repo_root / "candidates" / "demo_dataset"
    dataset_dir.mkdir(parents=True, exist_ok=True)
    yml = dataset_dir / "dataset.yml"
    _yml_str(
        yml,
        "root: '../../../outside'\n"
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )

    cfg = load_config(yml)

    assert cfg.root == (tmp_path / "outside").resolve()


# ---------------------------------------------------------------------------
# Source year
# ---------------------------------------------------------------------------


@pytest.mark.contract
def test_source_year_accepts_int_and_numeric_string():
    """`raw.sources[].year` è normalizzato a int, come lo usa raw/run.py."""
    assert RawSourceConfig.from_dict({"name": "s", "year": 2024}).year == 2024
    assert RawSourceConfig.from_dict({"name": "s", "year": "2024"}).year == 2024
    assert RawSourceConfig.from_dict({"name": "s"}).year is None


@pytest.mark.policy
@pytest.mark.parametrize("bad", ["abc", "", True, 2024.5, "2024a"])
def test_source_year_rejects_non_integer(bad):
    """Un `year` invalido non deve arrivare né al run né al preflight."""
    with pytest.raises(ValueError, match=r"\.year must be an integer"):
        RawSourceConfig.from_dict({"name": "s", "year": bad})


# ---------------------------------------------------------------------------
# Project example
# ---------------------------------------------------------------------------


@pytest.mark.contract
def test_project_example_config_parses():
    cfg = load_config(Path("project-example") / "dataset.yml")

    assert cfg.dataset == "project_example"
    assert len(cfg.raw.sources) == 1


# ---------------------------------------------------------------------------
# mart.required_tables auto-fill
# (Complex mart.tables sections don't fit _yml helper; keep inline)
# ---------------------------------------------------------------------------


@pytest.mark.contract
def test_mart_required_tables_auto_filled_from_tables(tmp_path: Path):
    """When required_tables is omitted, it defaults to all table names from tables."""
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart:\n"
        "  tables:\n"
        "    - name: table_a\n"
        "      sql: sql/mart/a.sql\n"
        "    - name: table_b\n"
        "      sql: sql/mart/b.sql",
    )

    cfg = load_config(yml)
    assert cfg.mart.tables[0].name == "table_a"
    assert cfg.mart.tables[1].name == "table_b"
    assert cfg.mart.required_tables == ["table_a", "table_b"]


@pytest.mark.contract
def test_mart_required_tables_explicit_empty_auto_fills(tmp_path: Path):
    """required_tables: [] auto-fills to all table names."""
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart:\n"
        "  tables:\n"
        "    - name: table_a\n"
        "      sql: sql/mart/a.sql\n"
        "  required_tables: []",
    )

    cfg = load_config(yml)
    assert cfg.mart.required_tables == ["table_a"]


@pytest.mark.contract
def test_mart_required_tables_explicit_subset(tmp_path: Path):
    """Explicit required_tables list is used as-is."""
    project_dir = tmp_path / "project"
    project_dir.mkdir()
    yml = project_dir / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n"
        "  name: demo\n"
        "  years: [2022]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart:\n"
        "  tables:\n"
        "    - name: table_a\n"
        "      sql: sql/mart/a.sql\n"
        "    - name: table_b\n"
        "      sql: sql/mart/b.sql\n"
        "  required_tables:\n"
        "    - table_a",
    )

    cfg = load_config(yml)
    assert cfg.mart.required_tables == ["table_a"]


@pytest.mark.contract
def test_dataset_tags_default_empty(tmp_path: Path):
    """dataset.tags defaults to [] when omitted."""
    yml = tmp_path / "dataset.yml"
    _yml(yml)
    cfg = load_config(yml)
    assert cfg.tags == []


@pytest.mark.contract
def test_dataset_tags_parsed(tmp_path: Path):
    """dataset.tags è parsato correttamente da YAML lista."""
    yml = tmp_path / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n"
        "  name: demo\n"
        "  years: [2024]\n"
        "  tags: [sanità, farmaceutica, spesa-pubblica]\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )
    cfg = load_config(yml)
    assert cfg.tags == ["sanità", "farmaceutica", "spesa-pubblica"]


@pytest.mark.contract
def test_dataset_category_default_none(tmp_path: Path):
    """dataset.category defaults to None when omitted."""
    yml = tmp_path / "dataset.yml"
    _yml(yml)
    cfg = load_config(yml)
    assert cfg.category is None


@pytest.mark.contract
def test_dataset_category_parsed(tmp_path: Path):
    """dataset.category è parsato correttamente da YAML."""
    yml = tmp_path / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n  name: demo\n  years: [2024]\n  category: sanità\nraw: {sources: [{type: local_file, args: {path: unused.csv}}]}\nclean: {}\nmart: {}",
    )
    cfg = load_config(yml)
    assert cfg.category == "sanità"


@pytest.mark.policy
def test_dataset_tags_and_category_with_source_id(tmp_path: Path):
    """tags e category convivono con source_id e time_coverage."""
    yml = tmp_path / "dataset.yml"
    _yml_str(
        yml,
        "dataset:\n"
        "  name: demo\n"
        "  years: [2024]\n"
        "  source_id: test_source\n"
        "  tags: [tag1, tag2]\n"
        "  category: test-category\n"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "clean: {}\n"
        "mart: {}",
    )
    cfg = load_config(yml)
    assert cfg.dataset == "demo"
    assert cfg.source_id == "test_source"
    assert cfg.tags == ["tag1", "tag2"]
    assert cfg.category == "test-category"


@pytest.mark.contract
def test_clean_read_default_mode_is_latest_when_undeclared(tmp_path: Path):
    """Senza clean.read.mode/include, il default deve essere latest (non explicit).

    Regressione: il refactor dataclass (#435) aveva default mode='explicit' +
    include=[] → ogni candidate senza read.mode falliva con 'No CLEAN input
    files matched clean.read.include: []'.
    """
    (tmp_path / "dataset.yml").write_text(
        "root: './out'\n"
        "schema_version: 1\n"
        "dataset:\n"
        "  name: 'demo'\n"
        "  source_id: 'src'\n"
        "  years: [2024]\n"
        "raw:\n"
        "  sources:\n"
        "    - name: 'demo_source'\n"
        "      type: 'http_file'\n"
        "      args:\n"
        "        url: 'https://example.com/x.csv'\n"
        "        filename: 'x.csv'\n"
        "clean:\n"
        "  read:\n"
        "    delim: ','\n"
        "  sql: 'sql/clean.sql'\n",
        encoding="utf-8",
    )
    cfg = load_config(tmp_path / "dataset.yml")
    read = cfg.clean.read
    assert read.mode is None  # default → _selection_params traduce in 'latest'
    assert read.include is None


@pytest.mark.contract
def test_di_candidate_real_config_loads_with_latest_default():
    """Integrazione: un candidate DI reale si carica e il default read è latest.

    Copia del config di dataset-incubator candidates/mit-incidentalita-
    mensile-2001-2018 (read con columns esplicite, NESSUN mode/include).
    Protegge il percorso che #435 rompeva: il refactor dataclass metteva
    mode='explicit' + include=[] di default → 'No CLEAN input files matched
    clean.read.include: []'. Il test sintetico in test_clean_read_default
    *_latest copre il minimo; qui verifichiamo il candidate reale con
    columns/config_only, che è il caso che ha colpito i run reali.
    """
    from pathlib import Path

    from toolkit.clean.run import _selection_params

    fixture = (
        Path(__file__).resolve().parent
        / "fixtures"
        / "di_candidate_mit_incidentalita"
        / "dataset.yml"
    )
    assert fixture.is_file(), f"fixture mancante: {fixture}"

    cfg = load_config(fixture)
    read = cfg.clean.read
    # Il candidate reale non dichiara mode/include → default latest, non explicit.
    assert read.mode is None
    assert read.include is None
    assert read.source == "config_only"
    assert read.columns is not None and len(read.columns) == 15
    assert read.header is False
    assert read.skip == 1

    # _selection_params (il punto dove #435 rompeva) traduce in 'latest'.
    params = _selection_params(
        {
            "mode": read.mode,
            "include": read.include,
            "glob": read.glob,
            "prefer_from_raw_run": read.prefer_from_raw_run,
            "allow_ambiguous": read.allow_ambiguous,
        },
        logger=None,
    )
    assert params[0] == "latest"


@pytest.mark.contract
def test_raw_source_unknown_key_rejected(tmp_path: Path):
    """Chiavi sconosciute in raw.sources[] falliscono invece di essere ignorate (#514)."""
    yml = tmp_path / "dataset.yml"
    _yml(
        yml,
        years=[2024],
        raw={
            "sources": [
                {
                    "name": "src",
                    "type": "http_file",
                    "args": {"url": "x"},
                    "extractpr": {"type": "unzip_first_csv"},
                }
            ]
        },
    )

    with pytest.raises(ValueError, match=r"raw\.sources\[0\]: unknown key\(s\) \['extractpr'\]"):
        load_config(yml)


@pytest.mark.contract
def test_raw_source_client_unknown_key_rejected(tmp_path: Path):
    """Anche le chiavi sconosciute dentro client: falliscono con il path completo."""
    yml = tmp_path / "dataset.yml"
    _yml(
        yml,
        years=[2024],
        raw={
            "sources": [
                {"name": "src", "type": "http_file", "args": {"url": "x"}, "client": {"retry": 3}}
            ]
        },
    )

    with pytest.raises(
        ValueError, match=r"raw\.sources\[0\]\.client: unknown key\(s\) \['retry'\]"
    ):
        load_config(yml)
