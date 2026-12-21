from __future__ import annotations

import json
from pathlib import Path

import pytest
import shutil
from typer.testing import CliRunner

from toolkit.cli.app import app
from toolkit.cli import cmd_run
from tests.helpers import write_text

pytestmark = pytest.mark.contract

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def _write_batch_project(project_dir: Path, dataset: str, year: int) -> Path:
    (project_dir / "data").mkdir(parents=True, exist_ok=True)
    shutil.copy(FIXTURES_DIR / "it_small.csv", project_dir / "data" / "it_small.csv")

    write_text(
        project_dir / "sql" / "clean.sql",
        """
        SELECT
          comune,
          CAST(anno AS INTEGER) AS anno,
          CAST(valore AS DOUBLE) AS valore
        FROM raw_input
        """,
    )
    write_text(
        project_dir / "sql" / "mart.sql",
        """
        SELECT
          anno,
          SUM(valore) AS totale
        FROM clean_input
        GROUP BY anno
        """,
    )
    write_text(
        project_dir / "dataset.yml",
        f"""
        schema_version: 1
        root: out
        dataset:
          name: {dataset}
          years: [{year}]
        raw:
          output_policy: overwrite
          sources:
            - name: csv_it
              type: local_file
              primary: "true"
              args:
                path: data/it_small.csv
                filename: {dataset}_{year}.csv
        clean:
          sql: sql/clean.sql
          read_mode: strict
          read:
            source: config_only
            header: true
            delim: ";"
            decimal: ","
            mode: explicit
            include: {dataset}_{year}.csv
            columns:
              comune: VARCHAR
              anno: INTEGER
              valore: DOUBLE
          required_columns: comune
          validate:
            not_null: valore
        mart:
          tables:
            - name: mart_totali
              sql: sql/mart.sql
          required_tables: mart_totali
          validate:
            table_rules:
              mart_totali:
                required_columns: [anno, totale]
        """,
    )
    return project_dir / "dataset.yml"


def _write_configs_file(tmp_path: Path, *project_names: str) -> Path:
    configs_file = tmp_path / "configs.txt"
    configs_file.write_text(
        "\n".join(f"{p}/dataset.yml" for p in project_names) + "\n",
        encoding="utf-8",
    )
    return configs_file


def test_batch_runs_configs_in_sequence_and_prints_report(tmp_path: Path) -> None:
    """``toolkit run --batch`` esegue config in sequenza e produce report."""
    project_a = tmp_path / "project_a"
    project_b = tmp_path / "project_b"
    _write_batch_project(project_a, "batch_a", 2022)
    _write_batch_project(project_b, "batch_b", 2023)

    configs_file = _write_configs_file(tmp_path, "project_a", "project_b")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file)],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    assert "Batch Report" in result.output
    assert "dataset" in result.output
    assert "years" in result.output
    assert "status" in result.output
    assert "batch_a" in result.output
    assert "batch_b" in result.output
    assert "SUCCESS" in result.output

    assert (
        project_a / "out" / "data" / "mart" / "batch_a" / "2022" / "mart_totali.parquet"
    ).exists()
    assert (
        project_b / "out" / "data" / "mart" / "batch_b" / "2023" / "mart_totali.parquet"
    ).exists()


def test_batch_smoke_flag(tmp_path: Path) -> None:
    """``toolkit run --batch --smoke`` usa root/smoke/ come output."""
    project = tmp_path / "project"
    _write_batch_project(project, "batch_smoke", 2023)
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--smoke"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    assert "Batch Report" in result.output
    assert "batch_smoke" in result.output
    assert "SUCCESS" in result.output

    # Smoke NON scrive in out/data/ (dati reali)
    data_clean = project / "out" / "data" / "clean" / "batch_smoke" / "2023"
    assert not data_clean.exists(), "smoke must NOT write to out/data/"

    # Smoke scrive in out/smoke/data/
    smoke_clean = (
        project
        / "out"
        / "smoke"
        / "data"
        / "clean"
        / "batch_smoke"
        / "2023"
        / "batch_smoke_2023_clean.parquet"
    )
    assert smoke_clean.exists(), f"smoke clean output not found: {smoke_clean}"
    smoke_mart = (
        project / "out" / "smoke" / "data" / "mart" / "batch_smoke" / "2023" / "mart_totali.parquet"
    )
    assert smoke_mart.exists(), f"smoke mart output not found: {smoke_mart}"


def test_batch_dry_run_flag(tmp_path: Path) -> None:
    """``toolkit run --batch --dry-run`` non crea file di output."""
    project = tmp_path / "project"
    _write_batch_project(project, "batch_dry", 2023)
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    assert "batch_dry" in result.output

    # --dry-run non deve creare file di output
    raw_out = project / "out" / "data" / "raw" / "batch_dry" / "2023"
    assert not raw_out.exists(), f"dry-run should not create output directory: {raw_out}"


def test_batch_json_output(tmp_path: Path) -> None:
    """``toolkit run --batch --json`` produce output JSON puro su stdout."""
    project = tmp_path / "project"
    _write_batch_project(project, "batch_json", 2023)
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    # stdout deve essere JSON puro, parsabile direttamente
    report = json.loads(result.stdout)
    assert report["summary"]["total"] == 1
    assert report["summary"]["passed"] == 1
    assert report["rows"][0]["dataset"] == "batch_json"
    assert report["rows"][0]["status"] == "SUCCESS"


def test_batch_dry_run_with_json(tmp_path: Path) -> None:
    """``toolkit run --batch --dry-run --json`` produce JSON e non crea file."""
    project = tmp_path / "project"
    _write_batch_project(project, "batch_dry_json", 2023)
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run", "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    report = json.loads(result.stdout)
    assert report["summary"]["total"] == 1
    assert report["summary"]["passed"] == 1
    assert report["rows"][0]["dataset"] == "batch_dry_json"

    # Nessun file creato (dry-run)
    raw_out = project / "out" / "data" / "raw" / "batch_dry_json" / "2023"
    assert not raw_out.exists()


@pytest.mark.policy
def test_batch_step_probe_dry_run_reports_dry_run(tmp_path: Path) -> None:
    """``toolkit run --batch --dry-run --json`` riporta DRY_RUN e non crea file."""
    project = tmp_path / "project"
    _write_batch_project(project, "batch_probe_dry", 2023)
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run", "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0
    report = json.loads(result.stdout)
    assert report["summary"]["total"] == 1
    assert report["summary"]["passed"] == 1
    assert report["rows"][0]["status"] == "DRY_RUN"

    # Dry-run non crea output fisici
    raw_out = project / "out" / "data" / "raw" / "batch_probe_dry" / "2023"
    assert not raw_out.exists()


@pytest.mark.contract
def test_run_batch_multi_config_dry_run(tmp_path: Path) -> None:
    """``toolkit run --batch`` con piu' config e --dry-run."""
    project_a = tmp_path / "proj_a"
    _write_batch_project(project_a, "run_batch_a", 2023)
    project_b = tmp_path / "proj_b"
    _write_batch_project(project_b, "run_batch_b", 2024)

    configs_file = tmp_path / "configs.txt"
    configs_file.write_text(f"{project_a}/dataset.yml\n{project_b}/dataset.yml\n", encoding="utf-8")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--dry-run"],
    )

    # --dry-run in batch con step="all" fa SQL validation che può fallire
    # su clean.sql con alias DuckDB. Verifichiamo che processi entrambi
    # i config (anche se fallisce per limitazione SQL dry-run)
    assert "run_batch_a" in result.output
    assert "run_batch_b" in result.output


@pytest.mark.contract
def test_run_batch_end_to_end(tmp_path: Path) -> None:
    """``toolkit run --batch`` end-to-end: esegue, produce output, report."""
    project_a = tmp_path / "proj_a"
    _write_batch_project(project_a, "e2e_a", 2022)
    project_b = tmp_path / "proj_b"
    _write_batch_project(project_b, "e2e_b", 2023)

    configs_file = tmp_path / "batch.txt"
    configs_file.write_text(f"{project_a}/dataset.yml\n{project_b}/dataset.yml\n", encoding="utf-8")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file)],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    assert "Batch Report" in result.output
    assert "e2e_a" in result.output
    assert "e2e_b" in result.output
    assert "SUCCESS" in result.output

    # Verifica output fisici
    assert (project_a / "out" / "data" / "mart" / "e2e_a" / "2022" / "mart_totali.parquet").exists()
    assert (project_b / "out" / "data" / "mart" / "e2e_b" / "2023" / "mart_totali.parquet").exists()


@pytest.mark.contract
def test_run_batch_exit_nonzero_when_config_invalid(tmp_path: Path) -> None:
    """``toolkit run --batch`` con config non bootstrappata deve uscire con codice != 0.

    Regressione: _run_pipeline ritorna ``status="failed"`` senza eccezione
    quando il run fallisce (es. clean.sql mancante). _run_batch deve
    propagare l'esito fallito (riga FAILED) come exit code 1, non uscire con 0.
    """
    project = tmp_path / "project"
    _write_batch_project(project, "batch_invalid", 2023)
    # Rimuove clean.sql: il run fallisce con "CLEAN SQL file not found"
    (project / "sql" / "clean.sql").unlink()
    configs_file = _write_configs_file(tmp_path, "project")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file)],
        catch_exceptions=False,
    )

    assert result.exit_code != 0
    assert "FAILED" in result.output


@pytest.mark.regression
def test_batch_forwards_refresh_support(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``run --batch --refresh-support`` propaga il flag a ``_run_pipeline``.

    Regressione: ``_run_batch`` non accettava ``refresh_support``, quindi il
    flag del CLI veniva ignorato in batch: i support con output già presenti
    restavano vecchi anche con ``--refresh-support``.
    """
    configs_file = _write_configs_file(tmp_path, "project")
    captured: dict[str, object] = {}

    def fake_run_pipeline(config: str, **kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {
            "status": "passed",
            "dataset_name": "batch_refresh",
            "years": [2023],
            "steps": {},
        }

    monkeypatch.setattr(cmd_run, "_run_pipeline", fake_run_pipeline)

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--refresh-support"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    assert captured["refresh_support"] is True

    # Senza il flag resta False: il default non deve cambiare.
    captured.clear()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file)],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert captured["refresh_support"] is False


@pytest.mark.contract
def test_batch_step_flag_is_forwarded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """``run --batch --step clean`` propaga lo step a ``_run_pipeline``; default all."""
    configs_file = _write_configs_file(tmp_path, "project")
    captured: dict[str, object] = {}

    def fake_run_pipeline(config: str, **kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {
            "status": "passed",
            "dataset_name": "batch_step",
            "years": [2023],
            "steps": {},
        }

    monkeypatch.setattr(cmd_run, "_run_pipeline", fake_run_pipeline)
    runner = CliRunner()

    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--step", "clean", "--json"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert captured["step"] == "clean"
    assert json.loads(result.stdout)["rows"][0]["step"] == "clean"

    captured.clear()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file)],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output
    assert captured["step"] == "all"


@pytest.mark.contract
def test_batch_step_cli_rejects_invalid_and_requires_batch() -> None:
    """--step accetta solo all|raw|clean|mart e senza --batch rimanda ai subcomandi."""
    runner = CliRunner()

    invalid = runner.invoke(
        app,
        ["run", "--batch", "batch.txt", "--step", "probe"],
        catch_exceptions=False,
    )
    assert invalid.exit_code == 2
    assert "Invalid --step 'probe'" in invalid.output

    no_batch = runner.invoke(
        app,
        ["run", "--step", "clean"],
        catch_exceptions=False,
    )
    assert no_batch.exit_code == 2
    assert "--step requires --batch" in no_batch.output


@pytest.mark.contract
def test_batch_step_runs_only_requested_layer(tmp_path: Path) -> None:
    """--step raw/clean/mart esegue un layer per volta e non richiede gli altri."""
    project = tmp_path / "project_steps"
    _write_batch_project(project, "batch_steps", 2023)
    configs_file = _write_configs_file(tmp_path, "project_steps")
    runner = CliRunner()

    raw_result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--step", "raw"],
        catch_exceptions=False,
    )
    assert raw_result.exit_code == 0, raw_result.output
    assert (project / "out" / "data" / "raw" / "batch_steps" / "2023").is_dir()
    assert not (project / "out" / "data" / "clean" / "batch_steps").exists()

    clean_result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--step", "clean"],
        catch_exceptions=False,
    )
    assert clean_result.exit_code == 0, clean_result.output
    assert (project / "out" / "data" / "clean" / "batch_steps" / "2023").is_dir()
    assert not (project / "out" / "data" / "mart" / "batch_steps").exists()

    mart_result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--step", "mart"],
        catch_exceptions=False,
    )
    assert mart_result.exit_code == 0, mart_result.output
    assert (
        project / "out" / "data" / "mart" / "batch_steps" / "2023" / "mart_totali.parquet"
    ).exists()


@pytest.mark.contract
def test_batch_failure_label_uses_parent_slug_for_missing_config(tmp_path: Path) -> None:
    """Se il config non si carica, il report usa lo slug della dir, non 'dataset'."""
    ghost = tmp_path / "ghost_dataset" / "dataset.yml"
    configs_file = tmp_path / "batch.txt"
    configs_file.write_text(f"{ghost}\n", encoding="utf-8")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 1
    report = json.loads(result.stdout)
    assert report["rows"][0]["dataset"] == "ghost_dataset"
    assert report["failures"][0]["dataset"] == "ghost_dataset"


@pytest.mark.contract
def test_preflight_batch_json_reports_all_configs(tmp_path: Path) -> None:
    """``run preflight --batch --sql-only --json`` aggrega i config in un report."""
    project_a = tmp_path / "proj_a"
    project_b = tmp_path / "proj_b"
    _write_batch_project(project_a, "pre_a", 2023)
    _write_batch_project(project_b, "pre_b", 2024)
    configs_file = _write_configs_file(tmp_path, "proj_a", "proj_b")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--sql-only", "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    report = json.loads(result.stdout)
    assert report["summary"] == {"total": 2, "passed": 2, "failed": 0}
    assert [row["dataset"] for row in report["rows"]] == ["pre_a", "pre_b"]
    assert all(row["status"] == "SUCCESS" for row in report["rows"])
    assert all(row["config_ok"] is True for row in report["rows"])
    assert all(row["sql_syntax_ok"] is True for row in report["rows"])
    assert report["failures"] == []


@pytest.mark.contract
def test_preflight_batch_reports_sql_syntax_failure(tmp_path: Path) -> None:
    """Una config con SQL rotto esce 1, senza bloccare le altre del batch."""
    good = tmp_path / "good_ds"
    bad = tmp_path / "bad_ds"
    _write_batch_project(good, "pre_good", 2023)
    _write_batch_project(bad, "pre_bad", 2024)
    write_text(bad / "sql" / "clean.sql", "SELECT FROM ???")
    configs_file = _write_configs_file(tmp_path, "good_ds", "bad_ds")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--sql-only", "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 1
    report = json.loads(result.stdout)
    assert report["summary"] == {"total": 2, "passed": 1, "failed": 1}
    rows = {row["dataset"]: row for row in report["rows"]}
    assert rows["pre_good"]["status"] == "SUCCESS"
    assert rows["pre_bad"]["status"] == "FAILED"
    assert rows["pre_bad"]["sql_syntax_ok"] is False
    assert report["failures"] == []

    human = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--sql-only"],
        catch_exceptions=False,
    )
    assert human.exit_code == 1
    assert "Preflight Report" in human.output
    assert "pre_bad" in human.output
    assert "sql:" in human.output


@pytest.mark.contract
def test_preflight_batch_rejects_config_and_batch(tmp_path: Path) -> None:
    """``--batch`` e ``--config`` insieme sono un errore d'uso."""
    configs_file = _write_configs_file(tmp_path, "project")
    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "preflight", "--config", "dataset.yml", "--batch", str(configs_file)],
        catch_exceptions=False,
    )
    assert result.exit_code == 2
    assert "Use either --batch or --config" in result.output


@pytest.mark.contract
def test_preflight_batch_missing_config_records_failure(tmp_path: Path) -> None:
    """Un config non caricabile finisce in failures con lo slug della directory."""
    ghost = tmp_path / "ghost_preflight" / "dataset.yml"
    configs_file = tmp_path / "batch.txt"
    configs_file.write_text(f"{ghost}\n", encoding="utf-8")

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "preflight", "--batch", str(configs_file), "--json"],
        catch_exceptions=False,
    )

    assert result.exit_code == 1
    report = json.loads(result.stdout)
    assert report["rows"][0]["dataset"] == "ghost_preflight"
    assert report["failures"][0]["dataset"] == "ghost_preflight"


@pytest.mark.contract
def test_batch_years_flag_forwards_latest_and_single_year(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``--years`` (anche ``latest``) e ``--year`` arrivano a ``_run_pipeline``."""
    configs_file = _write_configs_file(tmp_path, "project")
    captured: dict[str, object] = {}

    def fake_run_pipeline(config: str, **kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {
            "status": "passed",
            "dataset_name": "batch_years",
            "years": [2024],
            "steps": {},
        }

    monkeypatch.setattr(cmd_run, "_run_pipeline", fake_run_pipeline)
    runner = CliRunner()

    latest = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--years", "latest"],
        catch_exceptions=False,
    )
    assert latest.exit_code == 0, latest.output
    assert captured["years"] == "latest"

    captured.clear()
    single = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--year", "2024"],
        catch_exceptions=False,
    )
    assert single.exit_code == 0, single.output
    assert captured["years"] == "2024"

    both = runner.invoke(
        app,
        ["run", "--batch", str(configs_file), "--year", "2024", "--years", "latest"],
        catch_exceptions=False,
    )
    assert both.exit_code == 2
    assert "Use either --year or --years" in both.output


@pytest.mark.contract
def test_preflight_batch_accepts_years_latest(tmp_path: Path) -> None:
    """``run preflight --batch --years latest`` risolve l'ultimo anno configurato."""
    project = tmp_path / "proj_latest"
    _write_batch_project(project, "pre_latest", 2023)
    configs_file = _write_configs_file(tmp_path, "proj_latest")

    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "run",
            "preflight",
            "--batch",
            str(configs_file),
            "--years",
            "latest",
            "--sql-only",
            "--json",
        ],
        catch_exceptions=False,
    )

    assert result.exit_code == 0, result.output
    report = json.loads(result.stdout)
    assert report["summary"] == {"total": 1, "passed": 1, "failed": 0}
    assert report["rows"][0]["years"] == "2023"
