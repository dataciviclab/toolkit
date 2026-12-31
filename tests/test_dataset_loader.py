"""Tests for toolkit.core.dataset_loader — contratto di lettura dataset.yml.

Protegge il contratto pubblico: load_dataset_manifest, has_mart_sql.
I test usano dataset.yml minimi per verificare ogni campo.
"""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from toolkit.core.dataset_loader import (
    has_mart_sql,
    load_dataset_manifest,
    validate_config,
)

pytestmark = pytest.mark.pure_unit


def _write_dataset(tmp_path: Path, data: dict, filename: str = "dataset.yml") -> Path:
    path = tmp_path / filename
    path.write_text(yaml.dump(data), encoding="utf-8")
    return path


class TestLoadDatasetManifest:
    """Contract: load_dataset_manifest legge i campi comuni da dataset.yml."""

    def test_minimal(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"dataset": {"name": "test", "years": [2023]}})
        result = load_dataset_manifest(tmp_path)
        assert result["name"] == "test"
        assert result["years"] == [2023]
        assert result["slug"] == "test"

    def test_slug_from_config(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"slug": "test", "dataset": {"name": "test"}})
        result = load_dataset_manifest(tmp_path)
        assert result["slug"] == "test"

    def test_missing_file(self, tmp_path: Path) -> None:
        missing = tmp_path / "nonexistent.yml"
        result = load_dataset_manifest(missing)
        assert "error" in result
        assert result["slug"] == missing.parent.name

    def test_sources(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test"},
                "raw": {"sources": [{"name": "src1"}, {"name": "src2"}]},
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert len(result["sources"]) == 2
        assert result["sources"][0]["name"] == "src1"

    def test_extra_ca_cert_urls_single(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test"},
                "raw": {
                    "sources": [
                        {"args": {"extra_ca_cert_url": "https://certs.example.com/cert.pem"}}
                    ]
                },
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert result["extra_ca_cert_urls"] == ["https://certs.example.com/cert.pem"]

    def test_extra_ca_cert_urls_multiple(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test"},
                "raw": {"sources": [{"args": {"extra_ca_cert_urls": ["a.pem", "b.pem"]}}]},
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert result["extra_ca_cert_urls"] == ["a.pem", "b.pem"]

    def test_support_root_level(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test"},
                "support": [{"name": "sup1", "config": "path/to/config.yml"}],
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert len(result["support"]) == 1
        assert result["support"][0]["name"] == "sup1"

    def test_support_in_dataset(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "support": [{"name": "sup1"}]},
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert len(result["support"]) == 1

    def test_time_coverage(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {
                    "name": "test",
                    "time_coverage": {"start_year": 2020, "end_year": 2024},
                },
            },
        )
        result = load_dataset_manifest(tmp_path)
        assert result["time_coverage"]["start_year"] == 2020
        assert result["time_coverage"]["end_year"] == 2024

    def test_source_id(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"dataset": {"source_id": "istat_sdmx"}})
        result = load_dataset_manifest(tmp_path)
        assert result["source_id"] == "istat_sdmx"

    def test_empty_years_default(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"dataset": {"name": "test"}})
        result = load_dataset_manifest(tmp_path)
        assert result["years"] == []

    def test_accepts_filepath(self, tmp_path: Path) -> None:
        filepath = _write_dataset(tmp_path, {"dataset": {"name": "test"}})
        result = load_dataset_manifest(filepath)
        assert result["name"] == "test"

    def test_dataset_key_present(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"dataset": {"name": "test"}})
        result = load_dataset_manifest(tmp_path)
        assert result["dataset"] is True

    def test_dataset_key_absent(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"slug": "no-dataset-section"})
        result = load_dataset_manifest(tmp_path)
        assert result["dataset"] is False

    def test_yaml_parse_error(self, tmp_path: Path) -> None:
        (tmp_path / "dataset.yml").write_text("invalid: [yaml: bad", encoding="utf-8")
        result = load_dataset_manifest(tmp_path)
        assert "error" in result
        assert "YAML parse error" in result["error"]


class TestHasMartSql:
    """Contract: has_mart_sql verifica esistenza di SQL mart nei formati DI."""

    def test_mart_sql_exact(self, tmp_path: Path) -> None:
        (tmp_path / "sql").mkdir(parents=True)
        (tmp_path / "sql" / "mart.sql").write_text("SELECT 1")
        assert has_mart_sql(tmp_path) is True

    def test_mart_star_sql(self, tmp_path: Path) -> None:
        (tmp_path / "sql").mkdir(parents=True)
        (tmp_path / "sql" / "mart_indicatori.sql").write_text("SELECT 1")
        assert has_mart_sql(tmp_path) is True

    def test_mart_subdir(self, tmp_path: Path) -> None:
        (tmp_path / "sql" / "mart").mkdir(parents=True)
        (tmp_path / "sql" / "mart" / "table1.sql").write_text("SELECT 1")
        assert has_mart_sql(tmp_path) is True

    def test_missing(self, tmp_path: Path) -> None:
        assert has_mart_sql(tmp_path) is False

    def test_no_sql_dir(self, tmp_path: Path) -> None:
        assert has_mart_sql(tmp_path) is False

    def test_sql_dir_no_mart_files(self, tmp_path: Path) -> None:
        (tmp_path / "sql").mkdir(parents=True)
        (tmp_path / "sql" / "clean.sql").write_text("SELECT 1")
        assert has_mart_sql(tmp_path) is False


class TestValidateConfig:
    """Contract: validate_config controlla campi obbligatori dataset.yml."""

    def test_valid(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src1"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert result["errors"] == []

    def test_missing_dataset_section(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"raw": {"sources": [{"name": "src"}]}})
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("dataset" in e["message"] for e in result["errors"])

    def test_missing_name(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"years": [2023]},
                "raw": {"sources": [{"name": "src"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("name" in e["message"] for e in result["errors"])

    def test_missing_years(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test"},
                "raw": {"sources": [{"name": "src"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("years" in e["message"] for e in result["errors"])

    def test_years_not_list(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": "2023"},
                "raw": {"sources": [{"name": "src"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("interi" in e["message"] for e in result["errors"])

    def test_no_sources_no_support(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"dataset": {"name": "test", "years": [2023]}})
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("fetchare" in e["message"] for e in result["errors"])

    def test_warns_missing_source_id(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src1"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert any("source_id" in w["message"] for w in result["warnings"])

    def test_warns_missing_tags_and_category(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023], "source_id": "openga"},
                "raw": {"sources": [{"name": "src1"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert any("tags" in w["message"] for w in result["warnings"])
        assert any("category" in w["message"] for w in result["warnings"])

    def test_no_warn_when_tags_category_present(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {
                    "name": "test",
                    "years": [2023],
                    "source_id": "openga",
                    "tags": ["giustizia"],
                    "category": "giustizia",
                },
                "raw": {"sources": [{"name": "src1"}]},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert not any(
            "tags" in w["message"] or "category" in w["message"] for w in result["warnings"]
        )

    def test_warns_missing_primary_key(self, tmp_path: Path) -> None:
        """Guardrail anti-duplicati: warning se clean.validate.primary_key manca."""
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src1"}]},
                "clean": {"sql": "sql/clean.sql", "validate": {"min_rows": 1}},
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert any("primary_key" in w["message"] for w in result["warnings"])

    def test_no_warn_when_primary_key_declared(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src1"}]},
                "clean": {
                    "sql": "sql/clean.sql",
                    "validate": {"primary_key": ["anno", "codice"], "min_rows": 1},
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert not any("primary_key" in w["message"] for w in result["warnings"])

    def test_invalid_yaml(self, tmp_path: Path) -> None:
        (tmp_path / "dataset.yml").write_text("invalid: [")
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("YAML" in e["message"] for e in result["errors"])

    def test_warns_missing_script_purpose(self, tmp_path: Path) -> None:
        """v0: script senza purpose carica ma validate config avvisa."""
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {
                    "sources": [
                        {
                            "name": "src1",
                            "type": "script",
                            "args": {"command": "echo ok", "output": "out.csv"},
                        }
                    ]
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert any("raw.sources[0].purpose mancante" in w["message"] for w in result["warnings"])

    def test_no_warn_when_script_purpose_declared(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {
                    "sources": [
                        {
                            "name": "src1",
                            "type": "script",
                            "purpose": "api_harvest",
                            "args": {"command": "echo ok", "output": "out.csv"},
                        }
                    ]
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert not any("purpose" in w["message"] for w in result["warnings"])

    def test_purpose_none_warns_missing(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {
                    "sources": [
                        {
                            "name": "src1",
                            "type": "script",
                            "purpose": None,
                            "args": {"command": "echo ok", "output": "out.csv"},
                        }
                    ]
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert any("purpose mancante" in w["message"] for w in result["warnings"])
        assert not any("purpose non valido" in e["message"] for e in result["errors"])

    @pytest.mark.parametrize("purpose", ["", 0, [], False])
    def test_purpose_present_falsy_is_error(self, tmp_path: Path, purpose) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {
                    "sources": [
                        {
                            "name": "src1",
                            "type": "script",
                            "purpose": purpose,
                            "args": {"command": "echo ok", "output": "out.csv"},
                        }
                    ]
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("purpose non valido" in e["message"] for e in result["errors"])
        assert not any("purpose mancante" in w["message"] for w in result["warnings"])

    def test_invalid_script_purpose_is_error(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {
                    "sources": [
                        {
                            "name": "src1",
                            "type": "script",
                            "purpose": "non_valido",
                            "args": {"command": "echo ok", "output": "out.csv"},
                        }
                    ]
                },
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is False
        assert any("raw.sources[0].purpose non valido" in e["message"] for e in result["errors"])


class TestValidateConfigCLI:
    """Contract CLI: toolkit validate config."""

    def test_valid_json(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src"}]},
            },
        )
        cfg = tmp_path / "dataset.yml"
        data = validate_config(str(cfg))
        assert data["ok"] is True
        assert data["slug"] == "test"

    def test_valid_human(self, tmp_path: Path) -> None:
        _write_dataset(
            tmp_path,
            {
                "dataset": {"name": "test", "years": [2023]},
                "raw": {"sources": [{"name": "src"}]},
            },
        )
        cfg = tmp_path / "dataset.yml"
        data = validate_config(str(cfg))
        assert data["ok"] is True
        assert data["slug"] == "test"

    def test_invalid_exit_code(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"slug": "no-dataset"})
        cfg = tmp_path / "dataset.yml"
        data = validate_config(str(cfg))
        assert data["ok"] is False
        assert any("Sezione 'dataset' mancante" in e["message"] for e in data["errors"])

    def test_invalid_json(self, tmp_path: Path) -> None:
        _write_dataset(tmp_path, {"slug": "no-dataset"})
        cfg = tmp_path / "dataset.yml"
        data = validate_config(str(cfg))
        assert data["ok"] is False

    def test_missing_config_file(self, tmp_path: Path) -> None:
        cfg = tmp_path / "nonexistent.yml"
        data = validate_config(str(cfg))
        assert data["ok"] is False
        assert any("non trov" in e["message"] for e in data["errors"])

    def test_mart_only_does_not_warn_missing_clean_pk(self, tmp_path: Path) -> None:
        """Un compose mart-only non ha CLEAN: il warning sulla pk clean è falso."""
        _write_dataset(
            tmp_path,
            {
                "dataset": {
                    "name": "compose_demo",
                    "years": [2023],
                    "tags": ["economia"],
                    "category": "economia",
                },
                "mart": {"tables": [{"name": "mart_ok", "sql": "sql/mart.sql"}]},
                "support": [{"name": "base", "type": "file", "path": "base.csv"}],
            },
        )
        result = validate_config(tmp_path)
        assert result["ok"] is True
        assert not any("primary_key" in warning["message"] for warning in result["warnings"])
