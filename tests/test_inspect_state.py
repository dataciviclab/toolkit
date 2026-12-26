"""Regressioni per lo stato effettivo dei layer in ``toolkit inspect``.

Coprono i casi dell'audit: run parziali, output mancante con run SUCCESS,
config_hash obsoleto, compose raw.enabled:false, MART multi-anno flat,
default anno e ispezione read-only.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from tests.helpers import make_dataset_yml, make_standard_sql, write_parquet
from toolkit.cli.app import app
from toolkit.core.run_records import get_run_dir

runner = CliRunner()
pytestmark = [pytest.mark.contract]


def _write_parquet(path: Path, sql: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(path, sql)


def _write_run(
    run_dir: Path,
    run_id: str,
    started_at: str,
    layers: dict[str, str],
    validations: dict[str, dict] | None = None,
    *,
    status: str = "SUCCESS",
    year: int = 2022,
) -> Path:
    layers_payload = {}
    for layer in ("raw", "clean", "mart"):
        layer_status = layers.get(layer, "PENDING")
        layers_payload[layer] = {
            "status": layer_status,
            "started_at": started_at if layer_status != "PENDING" else None,
            "finished_at": started_at if layer_status != "PENDING" else None,
            "metrics": {},
        }
    payload = {
        "dataset": "demo_ds",
        "year": year,
        "run_id": run_id,
        "started_at": started_at,
        "finished_at": started_at,
        "status": status,
        "layers": layers_payload,
        "validations": validations or {"raw": {}, "clean": {}, "mart": {}},
        "error": None,
    }
    path = run_dir / f"{run_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


def _make_project(tmp_path: Path) -> tuple[Path, Path]:
    project = tmp_path / "project"
    project.mkdir()
    config_path = make_dataset_yml(
        project / "dataset.yml",
        name="demo_ds",
        root=project / "out",
        mart_tables=[("mart_example", "sql/mart/mart_example.sql")],
    )
    make_standard_sql(project)
    return project, config_path


def _write_outputs(
    project: Path, *, raw: bool = True, clean: bool = True, mart: bool = True
) -> None:
    if raw:
        raw_dir = project / "out" / "data" / "raw" / "demo_ds" / "2022"
        raw_dir.mkdir(parents=True, exist_ok=True)
        (raw_dir / "data.csv").write_text("x\n1\n", encoding="utf-8")
        (raw_dir / "metadata.json").write_text(
            json.dumps({"primary_output_file": "data.csv"}), encoding="utf-8"
        )
    if clean:
        _write_parquet(
            project / "out" / "data" / "clean" / "demo_ds" / "2022" / "demo_ds_2022_clean.parquet",
            "CREATE TABLE t AS SELECT 1 AS x",
        )
    if mart:
        _write_parquet(
            project / "out" / "data" / "mart" / "demo_ds" / "2022" / "mart_example.parquet",
            "CREATE TABLE t AS SELECT 1 AS x",
        )


def test_inspect_aggregates_latest_layer_execution_across_partial_runs(tmp_path: Path) -> None:
    project, config_path = _make_project(tmp_path)
    _write_outputs(project)
    run_dir = get_run_dir(project / "out", "demo_ds", 2022)
    ok = {"passed": True, "errors_count": 0, "warnings_count": 0}
    _write_run(
        run_dir,
        "run-full",
        "2026-01-01T10:00:00+00:00",
        {"raw": "SUCCESS", "clean": "SUCCESS", "mart": "SUCCESS"},
        {"raw": ok, "clean": ok, "mart": ok},
    )
    _write_run(
        run_dir,
        "run-mart-only",
        "2026-01-02T10:00:00+00:00",
        {"raw": "PENDING", "clean": "PENDING", "mart": "SUCCESS"},
        {"raw": {}, "clean": {}, "mart": ok},
    )

    result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    layers = payload["layers"]
    assert layers["raw"]["state"] == "present"
    assert layers["clean"]["state"] == "present"
    assert layers["mart"]["state"] == "present"
    assert layers["raw"]["run_status"]["validation_passed"] is True
    assert layers["raw"]["run_status"]["run_id"] == "run-full"
    assert layers["clean"]["run_status"]["run_id"] == "run-full"
    assert layers["mart"]["run_status"]["run_id"] == "run-mart-only"
    assert layers["raw"]["validation"]["passed"] is True
    assert layers["clean"]["validation"]["passed"] is True


def test_inspect_state_missing_when_run_success_but_output_absent(tmp_path: Path) -> None:
    project, config_path = _make_project(tmp_path)
    _write_outputs(project, raw=False)
    run_dir = get_run_dir(project / "out", "demo_ds", 2022)
    ok = {"passed": True, "errors_count": 0, "warnings_count": 0}
    _write_run(
        run_dir,
        "run-ok",
        "2026-01-01T10:00:00+00:00",
        {"raw": "SUCCESS", "clean": "SUCCESS", "mart": "SUCCESS"},
        {"raw": ok, "clean": ok, "mart": ok},
    )

    result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    raw = json.loads(result.output)["layers"]["raw"]
    assert raw["state"] == "missing"
    assert raw["state_reason"] == "output atteso assente"

    from toolkit.domain.readiness import review_readiness

    readiness = review_readiness(str(config_path), 2022)
    raw_check = next(c for c in readiness["checks"] if c["check"] == "raw_output_present")
    assert raw_check["ok"] is False
    assert "missing" in raw_check["detail"]


def test_inspect_state_failed_even_with_old_output(tmp_path: Path) -> None:
    project, config_path = _make_project(tmp_path)
    _write_outputs(project)
    run_dir = get_run_dir(project / "out", "demo_ds", 2022)
    ok = {"passed": True, "errors_count": 0, "warnings_count": 0}
    _write_run(
        run_dir,
        "run-failed",
        "2026-01-01T10:00:00+00:00",
        {"raw": "FAILED", "clean": "PENDING", "mart": "PENDING"},
        {"raw": {"passed": False, "errors_count": 1}, "clean": {}, "mart": {}},
        status="FAILED",
    )
    assert ok  # evita F841 nei lint futuri

    result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    raw = json.loads(result.output)["layers"]["raw"]
    assert raw["state"] == "failed"
    assert raw["primary_output_exists"] is True


def test_inspect_state_stale_when_config_hash_differs(tmp_path: Path) -> None:
    project, config_path = _make_project(tmp_path)
    _write_outputs(project)
    raw_meta = project / "out" / "data" / "raw" / "demo_ds" / "2022" / "metadata.json"
    raw_meta.write_text(
        json.dumps(
            {
                "primary_output_file": "data.csv",
                "operational_config_hash": "old-hash",
            }
        ),
        encoding="utf-8",
    )
    run_dir = get_run_dir(project / "out", "demo_ds", 2022)
    _write_run(
        run_dir,
        "run-old",
        "2026-01-01T10:00:00+00:00",
        {"raw": "SUCCESS", "clean": "SUCCESS", "mart": "SUCCESS"},
        {
            "raw": {"passed": True, "errors_count": 0},
            "clean": {"passed": True, "errors_count": 0},
            "mart": {"passed": True, "errors_count": 0},
        },
    )

    result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    raw = json.loads(result.output)["layers"]["raw"]
    assert raw["state"] == "stale"
    assert "operational_config_hash" in (raw["state_reason"] or "")


def test_inspect_raw_disabled_marks_raw_not_applicable_and_validate_skips_it(
    tmp_path: Path,
) -> None:
    project = tmp_path / "project"
    project.mkdir()
    config_path = project / "dataset.yml"
    (project / "sql").mkdir()
    (project / "sql" / "clean.sql").write_text("select 1 as x", encoding="utf-8")
    (project / "sql" / "mart_example.sql").write_text("select * from clean_input", encoding="utf-8")
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(project / "out").as_posix()}"',
                "dataset:",
                '  name: "demo_ds"',
                "  years: [2022]",
                "raw:",
                "  enabled: false",
                "support:",
                '  - name: "src"',
                "    type: file",
                '    path: "data/input.csv"',
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_example"',
                '      sql: "sql/mart_example.sql"',
            ]
        ),
        encoding="utf-8",
    )
    # Residuo storico RAW: non deve essere mostrato come hint del dataset compose.
    stale_raw = project / "out" / "data" / "raw" / "demo_ds" / "2022"
    stale_raw.mkdir(parents=True)
    (stale_raw / "unified.parquet").write_text("stale", encoding="utf-8")
    (stale_raw / "metadata.json").write_text(
        json.dumps({"primary_output_file": "unified.parquet"}), encoding="utf-8"
    )
    _write_parquet(
        project / "out" / "data" / "clean" / "demo_ds" / "2022" / "demo_ds_2022_clean.parquet",
        "CREATE TABLE t AS SELECT 1 AS x",
    )
    _write_parquet(
        project / "out" / "data" / "mart" / "demo_ds" / "2022" / "mart_example.parquet",
        "CREATE TABLE t AS SELECT 1 AS x",
    )

    result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022", "--json"])
    assert result.exit_code == 0, result.output
    raw = json.loads(result.output)["layers"]["raw"]
    assert raw["state"] == "not_applicable"
    assert raw["primary_output_file"] is None

    human = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2022"])
    assert human.exit_code == 0, human.output
    assert "unified.parquet" not in human.output
    assert "not_applicable" in human.output

    validated = runner.invoke(app, ["validate", "-c", str(config_path), "-y", "2022", "--json"])
    assert validated.exit_code == 0, validated.output
    payload = json.loads(validated.output)
    assert payload["layers"] == ["clean", "mart"]
    assert payload["status"] == "passed"


def test_validate_multi_year_flat_table_is_not_reported_missing(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    config_path = project / "dataset.yml"
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(project / "out").as_posix()}"',
                "dataset:",
                '  name: "demo_ds"',
                "  years: [2022]",
                "raw:",
                "  enabled: false",
                "support:",
                '  - name: "src"',
                "    type: file",
                '    path: "data/input.csv"',
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_year"',
                '      sql: "sql/mart_year.sql"',
                '    - name: "mart_multi"',
                '      sql: "sql/mart_multi.sql"',
                "      years: [2022]",
                "  required_tables: [mart_year, mart_multi]",
                "  validate:",
                "    table_rules:",
                "      mart_year:",
                "        required_columns: [k]",
                "        primary_key: [k]",
                "        min_rows: 1",
                "      mart_multi:",
                "        required_columns: [k, total]",
                "        primary_key: [k]",
                "        min_rows: 1",
            ]
        ),
        encoding="utf-8",
    )
    _write_parquet(
        project / "out" / "data" / "mart" / "demo_ds" / "2022" / "mart_year.parquet",
        "CREATE TABLE t AS SELECT 1 AS k",
    )
    _write_parquet(
        project / "out" / "data" / "mart" / "demo_ds" / "mart_multi.parquet",
        "CREATE TABLE t AS SELECT 1 AS k, 10 AS total",
    )

    result = runner.invoke(
        app,
        [
            "validate",
            "-c",
            str(config_path),
            "-y",
            "2022",
            "--layer",
            "mart",
            "--json",
        ],
    )
    assert result.exit_code == 0, result.output
    mart = json.loads(result.output)["results"]["2022"]["mart"]
    assert mart["passed"] is True
    assert set(mart["summary"]["tables"]) == {"mart_year", "mart_multi"}
    assert set(mart["summary"]["declared_tables"]) == {"mart_year", "mart_multi"}
    assert "mart_multi" in mart["summary"]["row_counts"]

    human = runner.invoke(
        app, ["validate", "-c", str(config_path), "-y", "2022", "--layer", "mart"]
    )
    assert human.exit_code == 0, human.output
    assert "non prodotte" not in human.output
    assert "3/2" not in human.output


def test_validate_multi_year_flat_table_rules_are_enforced(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    config_path = project / "dataset.yml"
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(project / "out").as_posix()}"',
                "dataset:",
                '  name: "demo_ds"',
                "  years: [2022]",
                "raw:",
                "  enabled: false",
                "support:",
                '  - name: "src"',
                "    type: file",
                '    path: "data/input.csv"',
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_multi"',
                '      sql: "sql/mart_multi.sql"',
                "      years: [2022]",
                "  required_tables: [mart_multi]",
                "  validate:",
                "    table_rules:",
                "      mart_multi:",
                "        required_columns: [k, colonna_mancante]",
                "        min_rows: 1",
            ]
        ),
        encoding="utf-8",
    )
    _write_parquet(
        project / "out" / "data" / "mart" / "demo_ds" / "mart_multi.parquet",
        "CREATE TABLE t AS SELECT 1 AS k",
    )

    result = runner.invoke(
        app,
        [
            "validate",
            "-c",
            str(config_path),
            "-y",
            "2022",
            "--layer",
            "mart",
            "--json",
        ],
    )
    assert result.exit_code == 1
    mart = json.loads(result.output)["results"]["2022"]["mart"]
    assert mart["passed"] is False
    assert any("[mart_multi]" in error and "colonna_mancante" in error for error in mart["errors"])


def test_inspect_default_year_is_latest(tmp_path: Path) -> None:
    project = tmp_path / "project"
    project.mkdir()
    config_path = make_dataset_yml(
        project / "dataset.yml",
        name="demo_ds",
        root=project / "out",
        years=[2022, 2024],
    )
    run_dir = get_run_dir(project / "out", "demo_ds", 2024)
    _write_run(
        run_dir,
        "run-2024",
        "2026-01-01T10:00:00+00:00",
        {"raw": "SUCCESS", "clean": "SUCCESS", "mart": "SUCCESS"},
        year=2024,
    )

    result = runner.invoke(app, ["inspect", "-c", str(config_path)])
    assert result.exit_code == 0, result.output
    assert "year: 2024" in result.output

    runs = runner.invoke(app, ["inspect", "runs", "-c", str(config_path), "--limit", "1"])
    assert runs.exit_code == 0, runs.output
    assert "demo_ds/2024" in runs.output
    assert "run-2024" in runs.output
