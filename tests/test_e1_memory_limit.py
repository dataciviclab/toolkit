"""E1 — propagazione di duckdb.memory_limit alle operazioni dataset-scoped."""

from __future__ import annotations

import json
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from tests.helpers import write_parquet
from toolkit.cli import cmd_run
from toolkit.core.duckdb_config import duckdb_config_for, duckdb_config_for_limit

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _write_project(tmp_path: Path, *, memory_limit: str | None = "3GB") -> tuple[Path, Path]:
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "input.csv").write_text("valore\n10\n20\n", encoding="utf-8")
    (tmp_path / "sql" / "clean.sql").write_text(
        "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input", encoding="utf-8"
    )
    (tmp_path / "sql" / "mart.sql").write_text(
        "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
    )
    config: dict = {
        "root": str(tmp_path / "out"),
        "dataset": {"name": "demo", "years": [2024]},
        "raw": {
            "output_policy": "overwrite",
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {"path": "data/input.csv", "filename": "input.csv"},
                }
            ],
        },
        "clean": {
            "sql": "sql/clean.sql",
            "read": {"delim": ",", "encoding": "utf-8"},
            "required_columns": ["valore"],
        },
        "mart": {"tables": [{"name": "totale", "sql": "sql/mart.sql"}]},
        "validation": {"fail_on_error": True},
    }
    if memory_limit is not None:
        config["duckdb"] = {"memory_limit": memory_limit}
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return config_path, tmp_path / "out"


def _spy_safe_connect(monkeypatch, module):
    captured: list[object] = []
    real = module.safe_connect

    def _spy(*args, **kwargs):
        captured.append(kwargs.get("config"))
        return real(*args, **kwargs)

    monkeypatch.setattr(module, "safe_connect", _spy)
    return captured


def _capture_open_connection(monkeypatch):
    import lab_connectors.duckdb.core as duck_core

    real = duck_core.open_connection
    configs: list[dict | None] = []

    def _spy(*args, **kwargs):
        configs.append(kwargs.get("config"))
        return real(*args, **kwargs)

    monkeypatch.setattr(duck_core, "open_connection", _spy)
    return configs


def test_runtime_propagates_memory_limit_everywhere(tmp_path: Path, monkeypatch) -> None:
    config_path, _root = _write_project(tmp_path, memory_limit="3GB")
    configs = _capture_open_connection(monkeypatch)

    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "passed"
    assert configs, "nessuna connessione DuckDB intercettata"
    assert all(isinstance(config, dict) for config in configs)
    assert all(config.get("memory_limit") == "3GB" for config in configs), configs


def test_runtime_without_memory_limit_keeps_default_none(tmp_path: Path, monkeypatch) -> None:
    config_path, _root = _write_project(tmp_path, memory_limit=None)
    configs = _capture_open_connection(monkeypatch)

    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    assert configs
    assert all(config is None for config in configs), configs


def test_dry_run_sql_validation_propagates_memory_limit(tmp_path: Path, monkeypatch) -> None:
    config_path, _root = _write_project(tmp_path, memory_limit="4GB")
    configs = _capture_open_connection(monkeypatch)

    results = cmd_run._run_pipeline(str(config_path), dry_run=True)
    assert results["status"] == "passed"
    assert configs
    assert all(config and config.get("memory_limit") == "4GB" for config in configs)


def test_clean_validation_mart_and_profile_optional_limits(tmp_path: Path, monkeypatch) -> None:
    parquet = tmp_path / "demo.parquet"
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS x")

    import toolkit.clean.validate as clean_validate
    import toolkit.core.layer_profile as layer_profile
    import toolkit.domain.column_values as column_values
    import toolkit.mart.validate as mart_validate

    clean_spy = _spy_safe_connect(monkeypatch, clean_validate)
    clean_validate.validate_clean(parquet, required=["x"], memory_limit="7GB")
    assert clean_spy == [{"memory_limit": "7GB"}]

    layer_spy = _spy_safe_connect(monkeypatch, layer_profile)
    layer_profile.profile_parquet(parquet, memory_limit="6GB")
    layer_profile.profile_parquet_files([parquet], memory_limit="6GB")
    assert layer_spy == [{"memory_limit": "6GB"}, {"memory_limit": "6GB"}]

    col_spy = _spy_safe_connect(monkeypatch, column_values)
    column_values.build_column_values_profile(
        parquet,
        [{"name": "x", "role": "dimension"}],
        memory_limit="5GB",
    )
    assert col_spy == [{"memory_limit": "5GB"}]

    mart_spy = _spy_safe_connect(monkeypatch, mart_validate)
    mart_validate.validate_mart(parquet.parent, required_tables=["t"], memory_limit="4GB")
    assert mart_spy == [{"memory_limit": "4GB"}]

    assert duckdb_config_for(SimpleNamespace(duckdb=SimpleNamespace(memory_limit="3GB"))) == {
        "memory_limit": "3GB"
    }
    assert duckdb_config_for(SimpleNamespace(duckdb=None)) is None
    assert duckdb_config_for_limit(" ") is None


def test_duckdb_shape_adapter_local_and_s3_config(monkeypatch) -> None:
    import toolkit.core._duckdb_gcs as adapter

    calls: list[tuple[tuple, dict]] = []

    class _Con:
        pass

    @contextmanager
    def fake_safe_connect(*args, **kwargs):
        calls.append((args, kwargs))
        yield _Con()

    monkeypatch.setattr(adapter, "safe_connect", fake_safe_connect)

    with adapter.parquet_connect(Path("local.parquet"), memory_limit="512MB"):
        pass
    with adapter.parquet_connect("https://storage.googleapis.com/b/x.parquet", memory_limit="1GB"):
        pass
    with adapter.parquet_connect("s3://bucket/x.parquet", memory_limit="2GB"):
        pass

    local_args, local_kwargs = calls[0]
    assert local_args == ()
    assert "extensions" not in local_kwargs
    assert local_kwargs["config"] == {"memory_limit": "512MB"}

    https_kwargs = calls[1][1]
    assert "extensions" not in https_kwargs
    assert https_kwargs["config"] == {"memory_limit": "1GB"}

    httpfs_kwargs = calls[2][1]
    assert httpfs_kwargs["extensions"] == ["httpfs"]
    assert httpfs_kwargs["config"]["memory_limit"] == "2GB"
    assert "s3_endpoint" in httpfs_kwargs["config"]


def test_duckdb_shape_public_functions_forward_memory_limit(tmp_path: Path, monkeypatch) -> None:
    import toolkit.core.duckdb_shape as shape

    captured: list[str | None] = []
    real_connect = shape.parquet_connect

    @contextmanager
    def spy_connect(path, *, memory_limit=None):
        captured.append(memory_limit)
        with real_connect(path, memory_limit=memory_limit) as con:
            yield con

    monkeypatch.setattr(shape, "parquet_connect", spy_connect)
    parquet = tmp_path / "p.parquet"
    write_parquet(parquet, "CREATE TABLE t AS SELECT 1 AS x")

    assert shape.parquet_schema(parquet, memory_limit="3GB")
    assert shape.parquet_row_count(parquet, memory_limit="3GB") == 1
    assert shape.parquet_row_counts([parquet], memory_limit="3GB") == [1]
    assert shape.parquet_preview(parquet, memory_limit="3GB")["row_count"] == 1
    assert captured == ["3GB", "3GB", "3GB", "3GB"]


def test_precedence_dataset_over_env_over_default(monkeypatch) -> None:
    from lab_connectors.duckdb import safe_connect

    monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "1GB")
    with safe_connect() as con:
        assert con.execute("SELECT current_setting('memory_limit')").fetchone()[0] == "953.6 MiB"
    with safe_connect(config=duckdb_config_for_limit("3GB")) as con:
        assert con.execute("SELECT current_setting('memory_limit')").fetchone()[0] == "2.7 GiB"


def test_invalid_memory_limit_is_config_error(tmp_path: Path) -> None:
    config_path, _root = _write_project(tmp_path, memory_limit="banana")
    loaded = cmd_run.load_config_with_report(str(config_path))
    assert loaded.cfg is None
    fields = [issue.get("field") for issue in loaded.report.get("errors", [])]
    assert "duckdb.memory_limit" in fields
    assert loaded.report.get("ok") is False


def test_layer_query_and_column_values_propagate_cfg_limit(tmp_path: Path, monkeypatch) -> None:
    config_path, root = _write_project(tmp_path, memory_limit="3GB")
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    cfg = cmd_run.load_config_with_report(str(config_path)).cfg
    assert cfg is not None

    import toolkit.domain.layer as layer
    import toolkit.domain.column_values as column_values
    import toolkit.registry.schema_reader as schema_reader

    # clean_preview: parquet_preview deve ricevere il limite da cfg
    import toolkit.core.duckdb_shape as shape

    captured: list[str | None] = []
    real_connect = shape.parquet_connect

    @contextmanager
    def spy_connect(path, *, memory_limit=None):
        captured.append(memory_limit)
        with real_connect(path, memory_limit=memory_limit) as con:
            yield con

    monkeypatch.setattr(shape, "parquet_connect", spy_connect)
    layer.clean_preview(str(config_path), layer="clean", year=2024)
    assert captured and all(limit == "3GB" for limit in captured)

    clean_file = root / "data" / "clean" / "demo" / "2024" / "demo_2024_clean.parquet"
    captured.clear()
    schema_reader.parquet_columns(clean_file, {}, memory_limit="3GB")
    assert captured == ["3GB"]
    col_spy = _spy_safe_connect(monkeypatch, column_values)
    column_values.build_column_values_profile(
        clean_file,
        [{"name": "valore", "role": "dimension"}],
        memory_limit="3GB",
    )
    assert col_spy == [{"memory_limit": "3GB"}]

    # raw SQL query: safe_connect di layer.py deve ricevere il limite
    import toolkit.domain.layer as layer_mod

    raw_dir = root / "data" / "raw" / "demo" / "2024"
    raw_meta = json.loads((raw_dir / "metadata.json").read_text(encoding="utf-8"))
    assert raw_meta["primary_output_file"] == "input.csv"
    spy = _spy_safe_connect(monkeypatch, layer_mod)
    layer.layer_sql(config_path=str(config_path), layer="raw", year=2024, sql="SELECT 1 AS x")
    assert spy == [{"memory_limit": "3GB"}]
