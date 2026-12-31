"""S4 — ConfigReport oggetto, identità dataset.name e parse unico."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from toolkit.cli import cmd_run
from toolkit.cli.app import app
from toolkit.core.config import load_config
from toolkit.core.dataset_loader import load_dataset_manifest, validate_config
from toolkit.domain.preflight import run_config_check, run_preflight

pytestmark = [pytest.mark.contract, pytest.mark.core]
runner = CliRunner()


def _valid_config() -> dict[str, Any]:
    return {
        "root": "out",
        "dataset": {
            "name": "demo",
            "years": [2024],
            "source_id": "fonte_demo",
            "tags": ["pa"],
            "category": "pa",
        },
        "raw": {
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {"path": "data/input.csv", "filename": "input.csv"},
                }
            ]
        },
        "clean": {
            "sql": "sql/clean.sql",
            "validate": {"primary_key": ["anno"]},
        },
        "mart": {"tables": [{"name": "totale", "sql": "sql/mart.sql"}]},
    }


def _write_config(
    tmp_path: Path,
    data: dict[str, Any] | None = None,
    *,
    dirname: str = "",
    filename: str = "dataset.yml",
    text: str | None = None,
) -> Path:
    base = tmp_path / dirname if dirname else tmp_path
    base.mkdir(parents=True, exist_ok=True)
    (base / "data").mkdir(exist_ok=True)
    (base / "sql").mkdir(exist_ok=True)
    (base / "data" / "input.csv").write_text("anno;valore\n2024;1\n", encoding="utf-8")
    (base / "sql" / "clean.sql").write_text("SELECT 1 AS uno", encoding="utf-8")
    (base / "sql" / "mart.sql").write_text("SELECT 1 AS uno", encoding="utf-8")
    path = base / filename
    path.write_text(
        text if text is not None else yaml.safe_dump(data or _valid_config(), sort_keys=False),
        encoding="utf-8",
    )
    return path


def _assert_report_shape(report: dict[str, Any]) -> None:
    assert {"ok", "errors", "warnings", "slug", "schema_version", "config_path"} <= set(report)
    assert isinstance(report["ok"], bool)
    assert isinstance(report["schema_version"], int) and report["schema_version"] >= 1
    for section in ("errors", "warnings"):
        assert isinstance(report[section], list)
        for issue in report[section]:
            assert set(issue) >= {"code", "message", "field"}
            assert issue["code"].split(".", 1)[0] in {"parse", "schema", "semantic", "plan"}
            assert isinstance(issue["message"], str) and issue["message"]
    if report["ok"]:
        assert report["errors"] == []
    else:
        assert report["errors"]


def test_config_report_identity_is_dataset_name_not_directory(tmp_path: Path) -> None:
    path = _write_config(tmp_path, dirname="dir-con-trattini")
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is True
    assert report["slug"] == "demo"
    assert report["config_path"] == str(path.resolve())
    assert load_config(str(path)).dataset == "demo"
    assert load_dataset_manifest(str(path))["slug"] == "demo"


def test_top_level_slug_mismatch_is_error(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["slug"] = "altro-nome"
    path = _write_config(tmp_path, cfg)
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is False
    assert any(
        issue["code"] == "schema.slug_mismatch" and issue["field"] == "slug"
        for issue in report["errors"]
    )
    with pytest.raises(ValueError):
        load_config(str(path))


def test_load_validate_and_preflight_agree_on_invalid_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    path = _write_config(tmp_path, cfg)
    monkeypatch.chdir(tmp_path)
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is False

    with pytest.raises(ValueError):
        load_config(str(path))

    loaded = SimpleNamespace(base_dir=tmp_path)
    explicit = run_config_check(loaded, str(path))
    automatic = run_config_check(loaded, None)
    assert explicit == report
    assert automatic == report
    assert validate_config(None) == report

    probe_calls: list[str] = []
    sql_calls: list[str] = []
    monkeypatch.setattr(
        "toolkit.profile.preview.preview_url",
        lambda *a, **k: probe_calls.append("preview") or (_ for _ in ()).throw(AssertionError()),
    )
    monkeypatch.setattr(
        "toolkit.domain.preflight.validate_sql_syntax",
        lambda *a, **k: sql_calls.append("sql") or {"ok": True},
    )
    result = run_preflight(str(path), sql_check=True)
    assert result["status"] == "failed"
    assert result["config_check"] == report
    assert result["sources"] == []
    assert result["sql_syntax"] == {}
    assert probe_calls == [] and sql_calls == []

    assert runner.invoke(app, ["run", "--dry-run", "-c", str(path)]).exit_code != 0
    assert runner.invoke(app, ["run", "preflight", "-c", str(path)]).exit_code != 0


def test_single_yaml_parse_per_entrypoint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    path = _write_config(tmp_path)
    real_safe_load = yaml.safe_load
    calls: list[str] = []

    def counting_safe_load(stream):
        calls.append("parse")
        return real_safe_load(stream)

    monkeypatch.setattr(yaml, "safe_load", counting_safe_load)
    validate_config(str(path))
    assert len(calls) == 1
    calls.clear()
    load_config(str(path))
    assert len(calls) == 1
    calls.clear()
    result = runner.invoke(app, ["run", "--dry-run", "--config", str(path)])
    assert result.exit_code == 0, result.output
    assert len(calls) == 1
    calls.clear()
    preflight = run_preflight(str(path), sql_only=True)
    assert preflight["status"] == "passed"
    assert len(calls) == 1


def test_config_errors_objects_cover_structure_support_and_raw_strict(tmp_path: Path) -> None:
    malformed_support = _valid_config()
    malformed_support["support"] = [
        {"name": "dup", "type": "file", "path": "a.csv"},
        {"name": "dup", "type": "file", "path": "b.csv"},
    ]
    spath = _write_config(tmp_path / "support", malformed_support)
    sreport = validate_config(str(spath))
    _assert_report_shape(sreport)
    assert sreport["ok"] is False
    assert any(issue["code"].startswith("schema.") for issue in sreport["errors"])
    with pytest.raises(ValueError):
        load_config(str(spath))

    nested = _valid_config()
    nested["clean"]["validate"] = "not-a-mapping"
    npath = _write_config(tmp_path / "nested", nested)
    nreport = validate_config(str(npath))
    _assert_report_shape(nreport)
    assert any(issue["field"] == "clean.validate" for issue in nreport["errors"])

    strict = _valid_config()
    strict["raw"]["sources"][0]["client"] = {"retry": 3}
    rpath = _write_config(tmp_path / "strict", strict)
    rreport = validate_config(str(rpath))
    _assert_report_shape(rreport)
    assert rreport["ok"] is False
    assert any(issue["code"].startswith("schema.") for issue in rreport["errors"])
    with pytest.raises(ValueError):
        load_config(str(rpath))


def test_unknown_schema_version_rejected(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["schema_version"] = 999
    path = _write_config(tmp_path, cfg)
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is False
    assert any(
        issue["field"] == "schema_version" and issue["code"].startswith("schema.")
        for issue in report["errors"]
    )
    with pytest.raises(ValueError):
        load_config(str(path))


def test_warnings_are_structured_and_visible_in_output(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["dataset"].pop("tags")
    cfg["dataset"].pop("category")
    cfg["clean"]["note_path"] = "docs/clean.md"
    path = _write_config(tmp_path, cfg)
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is True
    fields = {issue["field"] for issue in report["warnings"]}
    assert {"dataset.tags", "dataset.category", "clean.note_path"} <= fields

    result = cmd_run._run_pipeline(str(path), dry_run=True)
    assert result["status"] == "passed"
    messages = [issue["message"] for issue in result["config_check"]["warnings"]]
    assert any("dataset.tags" in m for m in messages)

    human = runner.invoke(
        app, ["run", "preflight", "-c", str(path), "--sql-only"], catch_exceptions=False
    )
    assert human.exit_code == 0, human.output
    assert "dataset.tags" in human.output
    assert "{'code'" not in human.output


def test_batch_keeps_config_warnings_in_output_and_json(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["dataset"].pop("tags")
    cfg["dataset"].pop("category")
    path = _write_config(tmp_path / "project", cfg)
    configs = tmp_path / "configs.txt"
    configs.write_text(str(path) + "\n", encoding="utf-8")

    human = runner.invoke(
        app, ["run", "--batch", str(configs), "--dry-run"], catch_exceptions=False
    )
    assert human.exit_code == 0, human.output
    assert "dataset.tags" in human.output
    assert "{'code'" not in human.output

    as_json = runner.invoke(
        app, ["run", "--batch", str(configs), "--dry-run", "--json"], catch_exceptions=False
    )
    assert as_json.exit_code == 0, as_json.output
    import json

    report = json.loads(as_json.stdout)
    assert any("dataset.tags" in message for message in report["rows"][0]["config_warnings"])


def test_python_run_wrapper_rejects_invalid_config(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    path = _write_config(tmp_path, cfg)
    with pytest.raises(ValueError):
        cmd_run.run(step="all", config=str(path))


def test_run_and_batch_surface_config_errors(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["raw"] = {}
    path = _write_config(tmp_path / "invalid", cfg)

    human = runner.invoke(app, ["run", "--dry-run", "-c", str(path)], catch_exceptions=False)
    assert human.exit_code == 1
    assert "Nessuna 'raw.sources' né sezione 'support'" in human.output

    as_json = runner.invoke(
        app, ["run", "--dry-run", "-c", str(path), "--json"], catch_exceptions=False
    )
    assert as_json.exit_code == 1
    payload = json.loads(as_json.stdout)
    assert payload["status"] == "failed"
    assert any(
        "raw.sources" in issue["message"] or "support" in issue["message"]
        for issue in payload["config_check"]["errors"]
    )
    assert payload.get("error")

    configs = tmp_path / "configs.txt"
    configs.write_text(str(path) + "\n", encoding="utf-8")
    batch_human = runner.invoke(
        app, ["run", "--batch", str(configs), "--dry-run"], catch_exceptions=False
    )
    assert batch_human.exit_code == 1
    assert "Nessuna 'raw.sources' né sezione 'support'" in batch_human.output

    batch_json = runner.invoke(
        app,
        ["run", "--batch", str(configs), "--dry-run", "--json"],
        catch_exceptions=False,
    )
    assert batch_json.exit_code == 1
    report = json.loads(batch_json.stdout)
    row = report["rows"][0]
    assert row["status"] == "FAILED"
    assert any("raw.sources" in message or "support" in message for message in row["config_errors"])
    assert row["error"]


def test_support_name_is_required_by_validator(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["support"] = [{"type": "file", "path": "lookup.parquet"}]
    path = _write_config(tmp_path, cfg)
    report = validate_config(str(path))
    _assert_report_shape(report)
    assert report["ok"] is False
    assert any(
        issue["code"] == "schema.support_field_missing" and issue["field"] == "support[0].name"
        for issue in report["errors"]
    )
    with pytest.raises(ValueError):
        load_config(str(path))

    preflight = runner.invoke(app, ["run", "preflight", "-c", str(path), "--sql-only", "--json"])
    assert preflight.exit_code == 1
    payload = json.loads(preflight.stdout)
    assert payload["config_check"]["ok"] is False
    assert any(issue["field"] == "support[0].name" for issue in payload["config_check"]["errors"])
