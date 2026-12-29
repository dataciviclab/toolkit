"""Regressioni B.3.d — unicità del contratto ConfigReport.

Ogni test copre una criticità emersa dalla review B.3.c:
- loader e validatore devono concordare sulla validità;
- il config validato è quello caricato/eseguito (un solo parse per entrypoint);
- nessun entrypoint bypassa la validazione;
- preflight si ferma su config invalido;
- warning e codici Issue restano coerenti e visibili.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from tests.contract_schemas import validate_config_report
from toolkit.cli import cmd_run
from toolkit.cli.app import app
from toolkit.core.config import load_config
from toolkit.core.dataset_loader import validate_config
from toolkit.domain.preflight import run_config_check, run_preflight

pytestmark = pytest.mark.contract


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
    filename: str = "dataset.yml",
    create_files: bool = True,
) -> Path:
    tmp_path.mkdir(parents=True, exist_ok=True)
    if create_files:
        (tmp_path / "data").mkdir(parents=True, exist_ok=True)
        (tmp_path / "data" / "input.csv").write_text("anno;valore\n2024;1\n", encoding="utf-8")
        (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
        (tmp_path / "sql" / "clean.sql").write_text(
            "SELECT 2024 AS anno, 1 AS uno", encoding="utf-8"
        )
        (tmp_path / "sql" / "mart.sql").write_text("SELECT 1 AS uno", encoding="utf-8")
    path = tmp_path / filename
    path.write_text(
        yaml.safe_dump(data if data is not None else _valid_config(), sort_keys=False),
        encoding="utf-8",
    )
    return path


def _assert_validity_agrees(path: Path) -> dict[str, Any]:
    """validate_config e load_config devono accettare/rifiutare lo stesso config."""
    report = validate_config(str(path))
    assert validate_config_report(report) == [], report
    if report["ok"]:
        cfg = load_config(str(path))
        assert cfg is not None
    else:
        with pytest.raises(ValueError):
            load_config(str(path))
    return report


def _count_yaml_parses(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    real_safe_load = yaml.safe_load
    calls: list[str] = []

    def counting_safe_load(stream):
        calls.append("parse")
        return real_safe_load(stream)

    monkeypatch.setattr(yaml, "safe_load", counting_safe_load)
    return calls


def _warning_config() -> dict[str, Any]:
    cfg = _valid_config()
    cfg["dataset"].pop("source_id")
    cfg["dataset"].pop("tags")
    cfg["dataset"].pop("category")
    cfg["clean"]["note_path"] = "docs/clean.md"
    cfg["mart"]["label_path"] = "labels/mart.txt"
    return cfg


# ── 1. Equivalenza validate_config / load_config ───────────────────────────


def test_validate_and_load_agree_on_valid_config(tmp_path: Path) -> None:
    path = _write_config(tmp_path)
    report = _assert_validity_agrees(path)
    assert report["ok"] is True


@pytest.mark.parametrize(
    "mutate",
    [
        pytest.param(
            lambda cfg: cfg["raw"].update({"sources": []}),
            id="no-inputs",
        ),
        pytest.param(
            lambda cfg: cfg["dataset"].update({"tags": [1, 2]}),
            id="invalid-tags",
        ),
    ],
)
def test_validate_and_load_agree_on_invalid_config(tmp_path: Path, mutate) -> None:
    cfg = _valid_config()
    mutate(cfg)
    path = _write_config(tmp_path, cfg)
    report = _assert_validity_agrees(path)
    assert report["ok"] is False


# ── 2. Support malformati e raw.enabled=false senza clean.sql ──────────────


@pytest.mark.parametrize(
    "support",
    [
        pytest.param(
            [
                {"name": "dup", "type": "file", "path": "data/a.csv"},
                {"name": "dup", "type": "file", "path": "data/b.csv"},
            ],
            id="duplicate-name",
        ),
        pytest.param(
            [{"name": "src", "type": "bogus", "path": "data/a.csv"}],
            id="invalid-type",
        ),
        pytest.param(
            [{"name": "src", "type": "dataset"}],
            id="missing-config",
        ),
    ],
)
def test_malformed_support_rejected_by_validator_and_loader(
    tmp_path: Path, support: list[dict[str, Any]]
) -> None:
    cfg = _valid_config()
    cfg["support"] = support
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is False
    assert any(issue["code"].startswith("schema.") for issue in report["errors"])
    assert all(issue["field"] for issue in report["errors"])


def test_raw_disabled_without_clean_sql_rejected_by_both(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["raw"] = {"enabled": False}
    cfg["clean"] = {}
    cfg["support"] = [{"name": "src", "type": "file", "path": "data/base.parquet"}]
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is False
    assert any("clean.sql" in issue["message"] for issue in report["errors"])


def test_raw_disabled_with_support_and_clean_sql_is_valid(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["raw"] = {"enabled": False}
    cfg["support"] = [{"name": "src", "type": "file", "path": "data/base.parquet"}]
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is True
    assert load_config(str(path)).raw_disabled is True


# ── 3. Coerenza dataset.years ──────────────────────────────────────────────


@pytest.mark.parametrize("years", [[], ["2024"], [True]])
def test_dataset_years_invalid_rejected_by_both(tmp_path: Path, years: list[Any]) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = years
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is False
    assert any(issue["field"] == "dataset.years" for issue in report["errors"])


# ── 4. schema_version sconosciuta ──────────────────────────────────────────


def test_unknown_schema_version_rejected_by_validator_loader_and_cli(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["schema_version"] = 999
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is False

    result = CliRunner().invoke(app, ["run", "--dry-run", "-c", str(path)])
    assert result.exit_code != 0
    assert "Execution Plan" not in result.output


# ── 5. Tipi annidati malformati ────────────────────────────────────────────


@pytest.mark.parametrize(
    ("section", "field"),
    [("clean", "clean.validate"), ("mart", "mart.validate")],
)
def test_malformed_nested_validate_produces_structured_issues(
    tmp_path: Path, section: str, field: str
) -> None:
    cfg = _valid_config()
    cfg[section]["validate"] = "not-a-mapping"
    path = _write_config(tmp_path, cfg)

    report = _assert_validity_agrees(path)
    assert report["ok"] is False
    assert any(issue["field"] == field for issue in report["errors"])


# ── 6. Wrapper legacy cmd_run.run() ────────────────────────────────────────


def test_python_run_wrapper_rejects_invalid_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _valid_config()
    cfg["schema_version"] = 999
    path = _write_config(tmp_path, cfg)
    calls: list[str] = []

    def _unexpected(*args, **kwargs):
        calls.append("run_year")
        raise AssertionError("run_year non deve essere chiamato con config invalida")

    monkeypatch.setattr(cmd_run, "run_year", _unexpected)

    with pytest.raises(ValueError):
        cmd_run.run(step="all", config=str(path))

    assert calls == []


# ── 7. Validazione support dataset ─────────────────────────────────────────


def test_pipeline_rejects_invalid_support_dataset_before_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate_dir = tmp_path / "candidate"
    support_dir = tmp_path / "support"
    candidate_dir.mkdir()
    support_dir.mkdir()

    support_cfg = _valid_config()
    support_cfg["root"] = str(support_dir / "out")
    support_cfg["dataset"]["name"] = "support_ds"
    support_cfg["schema_version"] = 999
    support_path = _write_config(support_dir, support_cfg)

    candidate_cfg = _valid_config()
    candidate_cfg["root"] = str(candidate_dir / "out")
    candidate_cfg["support"] = [
        {
            "name": "sup",
            "type": "dataset",
            "config": str(support_path),
            "years": [2024],
        }
    ]
    candidate_path = _write_config(candidate_dir, candidate_cfg)

    calls: list[str] = []

    def _unexpected(*args, **kwargs):
        calls.append("run_year")
        raise AssertionError("support invalido non deve essere eseguito")

    monkeypatch.setattr(cmd_run, "run_year", _unexpected)

    results = cmd_run._run_pipeline(str(candidate_path), dry_run=False)

    assert results["status"] == "failed"
    assert calls == []


# ── 8. Preflight si interrompe su config invalido ──────────────────────────


def test_preflight_stops_before_probe_and_sql_on_invalid_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = _valid_config()
    cfg["schema_version"] = 999
    cfg["raw"]["sources"] = [
        {
            "name": "input",
            "type": "http_file",
            "args": {"url": "https://example.org/data.csv"},
        }
    ]
    path = _write_config(tmp_path, cfg)
    probe_calls: list[str] = []
    sql_calls: list[str] = []

    def _no_probe(*args, **kwargs):
        probe_calls.append("probe")
        raise AssertionError("nessun probe consentito su config invalida")

    monkeypatch.setattr("toolkit.profile.preview.preview_url", _no_probe)
    monkeypatch.setattr("toolkit.scout.http.probe_url_headers", _no_probe)
    monkeypatch.setattr(
        "toolkit.domain.preflight.validate_sql_syntax",
        lambda *args, **kwargs: sql_calls.append("sql") or {"ok": True},
    )

    result = run_preflight(str(path), sql_check=True)

    assert result["status"] == "failed"
    assert validate_config_report(result["config_check"]) == []
    assert result["config_check"]["ok"] is False
    assert probe_calls == []
    assert sql_calls == []
    assert result["sources"] == []
    assert result["sql_syntax"] == {}


def test_preflight_malformed_nested_config_returns_report_not_exception(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["clean"]["validate"] = "not-a-mapping"
    path = _write_config(tmp_path, cfg)

    result = run_preflight(str(path))

    assert result["status"] == "failed"
    assert validate_config_report(result["config_check"]) == []
    assert result["config_check"]["ok"] is False
    assert any(issue["field"] == "clean.validate" for issue in result["config_check"]["errors"])


# ── 9. Auto-detect dataset.yml e dataset.yaml ──────────────────────────────


@pytest.mark.parametrize("filename", ["dataset.yml", "dataset.yaml"])
def test_autodetect_and_explicit_have_same_report_for_both_filenames(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, filename: str
) -> None:
    path = _write_config(tmp_path, filename=filename)
    monkeypatch.chdir(tmp_path)

    explicit_report = validate_config(str(path))
    loaded = load_config(str(path))

    assert explicit_report["ok"] is True
    assert run_config_check(loaded, None) == explicit_report
    assert run_config_check(loaded, str(path)) == explicit_report
    assert validate_config(None) == explicit_report


# ── 10. Warning preservati e visibili ──────────────────────────────────────


def test_pipeline_preserves_and_logs_warning_messages(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _write_config(tmp_path, _warning_config())

    results = cmd_run._run_pipeline(str(path), dry_run=True)
    stderr = capsys.readouterr().err

    assert results["status"] == "passed"
    assert validate_config_report(results["config_check"]) == []
    fields = {issue["field"] for issue in results["config_check"]["warnings"]}
    assert {"dataset.source_id", "dataset.tags", "dataset.category", "clean.note_path"} <= fields
    assert "mart.label_path" in fields

    assert "'dataset.tags' non impostato" in stderr
    assert "{'code'" not in stderr


def test_step_command_logs_formatted_warnings(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _write_config(tmp_path, _warning_config())
    runner = CliRunner()

    result = runner.invoke(
        app,
        ["run", "raw", "--config", str(path), "--year", "2024", "--dry-run"],
        catch_exceptions=False,
    )
    captured = capsys.readouterr()
    output = result.output + captured.err + captured.out

    assert result.exit_code == 0, output
    assert "'dataset.tags' non impostato" in output
    assert "{'code'" not in output


def test_preflight_cli_visualizza_warning(tmp_path: Path) -> None:
    path = _write_config(tmp_path, _warning_config())

    result = CliRunner().invoke(
        app, ["run", "preflight", "--config", str(path)], catch_exceptions=False
    )

    assert result.exit_code == 0, result.output
    assert "Config: OK" in result.output
    assert "'dataset.tags' non impostato" in result.output


def test_batch_run_preserves_and_shows_warning(tmp_path: Path) -> None:
    project_dir = tmp_path / "project"
    path = _write_config(project_dir, _warning_config())
    configs_file = tmp_path / "configs.txt"
    configs_file.write_text(str(path) + "\n", encoding="utf-8")
    runner = CliRunner()

    human = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run"],
        catch_exceptions=False,
    )
    assert human.exit_code == 0, human.output
    assert "'dataset.tags' non impostato" in human.output

    json_result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run", "--json"],
        catch_exceptions=False,
    )
    assert json_result.exit_code == 0, json_result.output
    import json

    report = json.loads(json_result.stdout)
    assert any(
        "'dataset.tags' non impostato" in message
        for message in report["rows"][0].get("config_warnings", [])
    )


def test_preflight_batch_preserves_warning_in_output_and_json(tmp_path: Path) -> None:
    project_dir = tmp_path / "project"
    path = _write_config(project_dir, _warning_config())
    configs_file = tmp_path / "configs.txt"
    configs_file.write_text(str(path) + "\n", encoding="utf-8")
    runner = CliRunner()

    human = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--sql-only"],
        catch_exceptions=False,
    )
    assert human.exit_code == 0, human.output
    assert "'dataset.tags' non impostato" in human.output

    json_result = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--sql-only", "--json"],
        catch_exceptions=False,
    )
    assert json_result.exit_code == 0, json_result.output
    import json

    report = json.loads(json_result.stdout)
    assert any(
        "'dataset.tags' non impostato" in message
        for message in report["rows"][0].get("config_warnings", [])
    )


# ── 11. Codici Issue coerenti con il contratto ─────────────────────────────


def test_unknown_key_and_schema_version_codes_match_contract(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["mart"]["time_coverage"] = {"start_year": 2020, "end_year": 2024}
    path = _write_config(tmp_path, cfg)

    report = validate_config(str(path))
    unknown = [issue for issue in report["warnings"] if issue["field"] == "mart.time_coverage"]
    assert len(unknown) == 1
    assert unknown[0]["code"] == "schema.unknown_key"

    cfg_version = _valid_config()
    cfg_version["schema_version"] = 999
    version_path = _write_config(tmp_path / "version", cfg_version)
    version_report = validate_config(str(version_path))
    version_issues = [
        issue for issue in version_report["errors"] if issue["field"] == "schema_version"
    ]
    assert len(version_issues) == 1
    assert version_issues[0]["code"] == "schema.unsupported_version"


# ── 12. Un solo parse per entrypoint ───────────────────────────────────────


def test_load_config_parses_and_validates_same_single_parse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_config(tmp_path)
    calls = _count_yaml_parses(monkeypatch)

    load_config(str(path))

    assert len(calls) == 1


def test_dry_run_and_preflight_parse_config_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_config(tmp_path)
    runner = CliRunner()

    calls = _count_yaml_parses(monkeypatch)
    result = runner.invoke(
        app,
        ["run", "--dry-run", "--config", str(path)],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert len(calls) == 1, f"dry-run ha parsato il config {len(calls)} volte"

    calls.clear()
    preflight = run_preflight(str(path), sql_only=True)
    assert preflight["status"] == "passed"
    assert len(calls) == 1, f"preflight ha parsato il config {len(calls)} volte"


def test_full_run_uses_single_parsed_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _write_config(tmp_path)
    calls = _count_yaml_parses(monkeypatch)

    results = cmd_run._run_pipeline(str(path), dry_run=False)

    assert results["status"] == "passed", results
    assert len(calls) == 1, f"run completo ha parsato il config {len(calls)} volte"
