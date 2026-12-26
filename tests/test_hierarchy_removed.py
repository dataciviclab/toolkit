"""Blocco D — rimozione di mart.hierarchy."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from tests.helpers import make_config
from toolkit.cli import cmd_run
from toolkit.core.config import MartConfig, load_config, load_config_with_report
from toolkit.mart import run as mart_run

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _config_with_hierarchy(tmp_path: Path) -> Path:
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(
        yaml.safe_dump(
            {
                "root": str(tmp_path / "out"),
                "dataset": {"name": "demo", "years": [2024]},
                "raw": {"sources": [{"type": "local_file", "args": {"path": "dummy.csv"}}]},
                "clean": {"sql": "sql/clean.sql"},
                "mart": {
                    "tables": [{"name": "mart_x", "sql": "sql/mart.sql"}],
                    "hierarchy": {
                        "axis": "categorico",
                        "levels": [
                            {
                                "level": "fascia",
                                "table": "h_fascia",
                                "grain": ["anno", "fascia"],
                            }
                        ],
                    },
                },
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    return config_path


def test_config_with_hierarchy_is_rejected_with_structured_error(tmp_path: Path) -> None:
    config_path = _config_with_hierarchy(tmp_path)
    loaded = load_config_with_report(str(config_path))
    assert loaded.cfg is None
    report = loaded.report
    assert report["ok"] is False
    errors = report["errors"]
    matched = [e for e in errors if e.get("field") == "mart.hierarchy"]
    assert matched, errors
    assert matched[0]["code"] == "schema.removed_key"
    assert "rimosso" in matched[0]["message"]
    # nessun warning duplicato unknown_key sulla stessa chiave
    assert not any(
        w.get("field") == "mart.hierarchy" and w.get("code") == "schema.unknown_key"
        for w in report["warnings"]
    )

    with pytest.raises(ValueError, match="mart.hierarchy è stato rimosso"):
        load_config(str(config_path))


def test_mart_config_direct_hierarchy_rejected() -> None:
    with pytest.raises(ValueError, match="mart.hierarchy è stato rimosso"):
        MartConfig.from_dict({"tables": [], "hierarchy": {"levels": []}})


def test_hierarchy_code_removed_and_single_year_flag_uses_tables_only() -> None:
    assert not hasattr(mart_run, "_run_hierarchy_levels")
    per_year = make_config(
        mart={"tables": [{"name": "per_year", "sql": "sql/x.sql"}]},
    )
    assert per_year.has_single_year_mart is True
    multi_only = make_config(
        mart={"tables": [{"name": "multi", "sql": "sql/x.sql", "years": [2024, 2025]}]},
    )
    assert multi_only.has_single_year_mart is False


def test_mart_metadata_has_no_hierarchy_enabled(tmp_path: Path) -> None:
    config_path = tmp_path / "dataset.yml"
    (tmp_path / "data").mkdir()
    (tmp_path / "sql").mkdir()
    (tmp_path / "data" / "input.csv").write_text("valore\n10\n", encoding="utf-8")
    (tmp_path / "sql" / "clean.sql").write_text(
        "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input", encoding="utf-8"
    )
    (tmp_path / "sql" / "mart.sql").write_text(
        "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
    )
    config_path.write_text(
        yaml.safe_dump(
            {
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
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    import json

    metadata = json.loads(
        (tmp_path / "out" / "data" / "mart" / "demo" / "2024" / "metadata.json").read_text()
    )
    assert "hierarchy_enabled" not in metadata
    assert not list((tmp_path / "out" / "data").rglob("h_*.parquet"))
