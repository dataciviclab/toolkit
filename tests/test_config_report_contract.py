"""Test di contratto ConfigReport (Fase B.3.a — solo test, implementazione non ancora).

Descrivono il comportamento atteso del validatore canonico e distinguono:
- parsing / struttura / semantica / piano operativo;
- chiavi legacy (warning) vs strictness raw.sources/client (errori);
- schema_version e compatibilità delle API esistenti.

Sono test-first: falliscono finché il validatore canonico non è implementato.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from tests.contract_schemas import validate_config_report
from tests.helpers import make_config
from toolkit.cli.app import app
from toolkit.core.config import load_config
from toolkit.core.dataset_loader import load_dataset_manifest, validate_config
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
    text: str | None = None,
    create_files: bool = True,
) -> Path:
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    if create_files:
        (tmp_path / "data" / "input.csv").write_text("anno;valore\n2024;1\n", encoding="utf-8")
        (tmp_path / "sql" / "clean.sql").write_text(
            "SELECT CAST(anno AS INTEGER) AS anno, CAST(valore AS INTEGER) AS valore "
            "FROM raw_input",
            encoding="utf-8",
        )
        (tmp_path / "sql" / "mart.sql").write_text(
            "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
        )
    path = tmp_path / "dataset.yml"
    path.write_text(
        text if text is not None else yaml.safe_dump(data or _valid_config(), sort_keys=False),
        encoding="utf-8",
    )
    return path


def _assert_report_schema(report: dict[str, Any]) -> None:
    assert validate_config_report(report) == [], report


def test_b01_autodetect_e_path_esplicito_stesso_report(tmp_path: Path, monkeypatch) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    path = _write_config(tmp_path, cfg)
    loaded = make_config(base_dir=tmp_path)
    monkeypatch.chdir(tmp_path)

    explicit = run_config_check(loaded, str(path))
    automatic = run_config_check(loaded, None)

    _assert_report_schema(explicit)
    _assert_report_schema(automatic)
    assert explicit == automatic
    assert explicit["ok"] is False


def test_b02_parsing_yaml_una_sola_volta(tmp_path: Path, monkeypatch) -> None:
    path = _write_config(tmp_path)
    real_safe_load = yaml.safe_load
    calls: list[str] = []

    def counting_safe_load(stream):
        calls.append("parse")
        return real_safe_load(stream)

    monkeypatch.setattr(yaml, "safe_load", counting_safe_load)

    report = validate_config(str(path))

    _assert_report_schema(report)
    assert len(calls) == 1, f"YAML parsato {len(calls)} volte in una validazione"


def test_b03_parsing_e_struttura_hanno_namespace_distinti(tmp_path: Path) -> None:
    parse_path = tmp_path / "parse_error"
    parse_path.mkdir()
    parse_path_file = _write_config(parse_path, text="dataset: [non chiuso\n", create_files=False)
    parse_report = validate_config(str(parse_path_file))
    _assert_report_schema(parse_report)
    assert parse_report["ok"] is False
    assert any(issue["code"].startswith("parse.") for issue in parse_report["errors"])

    schema_dir = tmp_path / "schema_error"
    schema_dir.mkdir()
    cfg = _valid_config()
    del cfg["dataset"]["name"]
    schema_path = _write_config(schema_dir, cfg)
    schema_report = validate_config(str(schema_path))
    _assert_report_schema(schema_report)
    assert schema_report["ok"] is False
    assert any(issue["code"].startswith("schema.") for issue in schema_report["errors"])


def test_b03_validita_config_separata_dal_piano_eseguibile(tmp_path: Path) -> None:
    path = _write_config(tmp_path, create_files=False)
    # Il config è valido; il piano non è eseguibile perché manca clean.sql.
    report = validate_config(str(path))
    _assert_report_schema(report)
    assert report["ok"] is True
    result = CliRunner().invoke(app, ["run", "--dry-run", "-c", str(path)])
    assert result.exit_code != 0


def test_b04_issue_hanno_codice_messaggio_field(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    del cfg["dataset"]["tags"]
    path = _write_config(tmp_path, cfg)

    report = validate_config(str(path))

    _assert_report_schema(report)
    assert report["errors"] and report["warnings"]
    assert all(issue["code"] for issue in report["errors"] + report["warnings"])
    assert all(
        issue["code"].split(".", 1)[0] in {"parse", "schema", "semantic", "plan"}
        for issue in report["errors"] + report["warnings"]
    )
    assert all(issue["message"] for issue in report["errors"] + report["warnings"])
    assert all("field" in issue for issue in report["errors"] + report["warnings"])


def test_b05_config_invalido_non_passa_da_dry_run_ne_preflight(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    path = _write_config(tmp_path, cfg)
    runner = CliRunner()

    dry = runner.invoke(app, ["run", "--dry-run", "-c", str(path)])
    assert dry.exit_code != 0, dry.output

    preflight = runner.invoke(app, ["run", "preflight", "-c", str(path)])
    assert preflight.exit_code != 0, preflight.output


def test_b06_chiavi_legacy_warning_non_errore(tmp_path: Path) -> None:
    cfg = _valid_config()
    cfg["clean"]["note_path"] = "docs/clean.md"
    cfg["mart"]["label_path"] = "labels/mart.txt"
    path = _write_config(tmp_path, cfg)

    report = validate_config(str(path))

    _assert_report_schema(report)
    assert report["ok"] is True
    assert report["errors"] == []
    warning_fields = {issue["field"] for issue in report["warnings"]}
    assert "clean.note_path" in warning_fields
    assert "mart.label_path" in warning_fields


@pytest.mark.parametrize(
    ("section", "key"),
    [("source", "extractpr"), ("client", "retry")],
)
def test_b07_raw_sources_e_client_restano_strict(tmp_path: Path, section: str, key: str) -> None:
    cfg = _valid_config()
    if section == "source":
        cfg["raw"]["sources"][0][key] = "x"
    else:
        cfg["raw"]["sources"][0]["client"] = {key: 3}
    path = _write_config(tmp_path, cfg)

    with pytest.raises(ValueError):
        load_config(path)

    report = validate_config(str(path))
    _assert_report_schema(report)
    assert report["ok"] is False
    assert report["errors"]
    assert all(issue["code"].split(".", 1)[0] == "schema" for issue in report["errors"])


def test_b08_schema_version_assente_equivale_a_1_e_sconosciuta_errore(
    tmp_path: Path,
) -> None:
    absent_path = _write_config(tmp_path / "absent")
    absent_report = validate_config(str(absent_path))
    _assert_report_schema(absent_report)
    assert absent_report["schema_version"] == 1
    assert absent_report["ok"] is True

    unknown_dir = tmp_path / "unknown"
    cfg = _valid_config()
    cfg["schema_version"] = 999
    unknown_path = _write_config(unknown_dir, cfg)
    unknown_report = validate_config(str(unknown_path))
    _assert_report_schema(unknown_report)
    assert unknown_report["ok"] is False
    assert any(
        issue["field"] == "schema_version" and issue["code"].startswith("schema.")
        for issue in unknown_report["errors"]
    )


def test_b09_api_pubbliche_mantengono_firme_e_compatibilita(tmp_path: Path) -> None:
    path = _write_config(tmp_path)

    cfg = load_config(str(path))
    assert cfg.dataset == "demo"
    assert cfg.years == [2024]

    manifest = load_dataset_manifest(str(path))
    for key in ("slug", "name", "years", "sources", "support"):
        assert key in manifest
    assert manifest["name"] == "demo"

    report = validate_config(str(path))
    assert isinstance(report, dict)
    assert {"ok", "errors", "warnings", "slug"} <= set(report)
    _assert_report_schema(report)

    bad = _write_config(tmp_path / "bad", {"dataset": {"years": [2024]}})
    with pytest.raises(ValueError):
        load_config(str(bad))


def test_b10_entrypoint_condividono_stessa_valutazione(tmp_path: Path, monkeypatch) -> None:
    cfg = _valid_config()
    cfg["dataset"]["years"] = []
    path = _write_config(tmp_path, cfg)
    loaded = make_config(base_dir=tmp_path)
    monkeypatch.chdir(tmp_path)

    report = validate_config(str(path))
    _assert_report_schema(report)
    assert report["ok"] is False

    from_rc_explicit = run_config_check(loaded, str(path))
    from_rc_auto = run_config_check(loaded, None)
    from_preflight = run_preflight(str(path), sql_only=True)["config_check"]

    for other in (from_rc_explicit, from_rc_auto, from_preflight):
        _assert_report_schema(other)
        assert other["ok"] is False
        assert [(i["code"], i["field"]) for i in other["errors"]] == [
            (i["code"], i["field"]) for i in report["errors"]
        ]

    runner = CliRunner()
    cli_dry = runner.invoke(app, ["run", "--dry-run", "-c", str(path)])
    cli_preflight = runner.invoke(app, ["run", "preflight", "-c", str(path)])
    assert cli_dry.exit_code != 0
    assert cli_preflight.exit_code != 0
