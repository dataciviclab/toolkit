from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest
from typer.testing import CliRunner

from toolkit.cli.app import app

pytestmark = pytest.mark.contract


def _copy_project_example(dst: Path) -> Path:
    src = Path("project-example")
    shutil.copytree(src, dst, ignore=shutil.ignore_patterns("_smoke_out"))
    return dst / "dataset.yml"


def test_cli_dry_run_resolves_sql_from_config_dir_not_cwd(tmp_path: Path, monkeypatch) -> None:
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)

    monkeypatch.chdir(tmp_path)
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
            "--dry-run",
        ],
    )

    assert result.exit_code == 0
    assert "Execution Plan" in result.output
    assert "raw" in result.output


def test_cli_commands_use_dataset_yml_dir_as_path_base(tmp_path: Path, monkeypatch) -> None:
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)

    monkeypatch.chdir(tmp_path)
    runner = CliRunner()

    run_result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
        ],
    )
    assert run_result.exit_code == 0, run_result.output

    # Validazione gia' eseguita internamente da run — il comando
    # 'validate' e' stato rimosso (coperto da run --dry-run)
    profile_result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
        ],
    )
    assert profile_result.exit_code == 0, profile_result.output

    status_result = runner.invoke(
        app,
        [
            "inspect",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )
    assert status_result.exit_code == 0, status_result.output

    root = project_dir / "_smoke_out"
    raw_dir = root / "data" / "raw" / "project_example" / "2022"
    clean_dir = root / "data" / "clean" / "project_example" / "2022"
    mart_dir = root / "data" / "mart" / "project_example" / "2022"

    assert (raw_dir / "ispra_dettaglio_comunale_2022.csv").exists()
    assert (raw_dir / "_profile" / "raw_profile.json").exists()
    assert (clean_dir / "project_example_2022_clean.parquet").exists()
    assert (mart_dir / "rd_by_regione.parquet").exists()
    assert (mart_dir / "rd_by_provincia.parquet").exists()


def test_cli_version_flag() -> None:
    """contract: toolkit --version stampa versione ed esce con 0."""
    runner = CliRunner()
    result = runner.invoke(app, ["--version"])
    assert result.exit_code == 0, result.output
    assert "toolkit " in result.output
    # Verifica che sia una versione semver valida (es. 1.9.1)
    version_part = result.output.strip().replace("toolkit ", "")
    parts = version_part.split(".")
    assert len(parts) == 3, f"versione non semver: {version_part}"
    assert all(p.isdigit() for p in parts), f"versione non semver: {version_part}"


# ---------------------------------------------------------------------------
# smoke / sample-rows / sample-bytes / root flags (contratto CLI)
# ---------------------------------------------------------------------------


def test_cli_smoke_flag_parses(tmp_path: Path) -> None:
    """contract: --smoke flag e' accettato da run mart --dry-run."""
    from tests.helpers import make_dataset_yml, make_standard_sql

    project_dir = tmp_path / "mart-only"
    make_standard_sql(project_dir)
    (project_dir / "sql" / "mart" / "mart_example.sql").write_text(
        "select 1 as value", encoding="utf-8"
    )
    config_path = make_dataset_yml(
        project_dir / "dataset.yml",
        name="compose_demo",
        clean_sql=None,
        mart_tables=[("mart_example", "sql/mart/mart_example.sql")],
    )
    runner = CliRunner()
    result = runner.invoke(
        app, ["run", "mart", "--config", str(config_path), "--dry-run", "--smoke"]
    )
    assert result.exit_code == 0, result.output
    assert "Execution Plan" in result.output


def test_cli_sample_rows_flag_parses(tmp_path: Path) -> None:
    """contract: --sample-rows flag e' accettato da run all --dry-run."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    runner = CliRunner()
    result = runner.invoke(
        app, ["run", "--config", str(config_path), "--dry-run", "--sample-rows", "500"]
    )
    assert result.exit_code == 0, result.output
    assert "Execution Plan" in result.output


def test_cli_sample_bytes_flag_parses(tmp_path: Path) -> None:
    """contract: --sample-bytes flag e' accettato da run all --dry-run."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    runner = CliRunner()
    result = runner.invoke(
        app, ["run", "--config", str(config_path), "--dry-run", "--sample-bytes", "5000"]
    )
    assert result.exit_code == 0, result.output
    assert "Execution Plan" in result.output


def test_cli_root_flag_overrides_output(tmp_path: Path) -> None:
    """contract: --root flag cambia la directory di output."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    custom_root = tmp_path / "custom_out"
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
            "--root",
            str(custom_root),
        ],
    )
    assert result.exit_code == 0, result.output
    assert (
        custom_root
        / "data"
        / "clean"
        / "project_example"
        / "2022"
        / "project_example_2022_clean.parquet"
    ).exists()
    assert (
        custom_root / "data" / "mart" / "project_example" / "2022" / "rd_by_regione.parquet"
    ).exists()


# ---------------------------------------------------------------------------
# smoke flag — output isolation + run record marker
# ---------------------------------------------------------------------------


def test_cli_run_smoke_isolates_output(tmp_path: Path) -> None:
    """contract: --smoke in 'run all' scrive in {root}/smoke/ non in {root}/data/."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    root_dir = project_dir / "_smoke_out"
    runner = CliRunner()

    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
            "--smoke",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # Smoke output DEVE essere in _smoke_out/smoke/data/
    smoke_clean = (
        root_dir
        / "smoke"
        / "data"
        / "clean"
        / "project_example"
        / "2022"
        / "project_example_2022_clean.parquet"
    )
    assert smoke_clean.exists(), f"smoke clean not found: {smoke_clean}"
    smoke_mart = (
        root_dir / "smoke" / "data" / "mart" / "project_example" / "2022" / "rd_by_regione.parquet"
    )
    assert smoke_mart.exists(), f"smoke mart not found: {smoke_mart}"

    # NO output in _smoke_out/data/ (root normale non contaminata)
    clean_out = root_dir / "data" / "clean" / "project_example" / "2022"
    assert not clean_out.exists(), "smoke must NOT write to root/data/"


def test_cli_run_sample_rows_isolates_output(tmp_path: Path) -> None:
    """contract: --sample-rows (senza --smoke) isola output in {root}/smoke/."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    root_dir = project_dir / "_smoke_out"
    runner = CliRunner()

    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
            "--sample-rows",
            "500",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # Output in _smoke_out/smoke/data/ (come --smoke)
    smoke_clean = (
        root_dir
        / "smoke"
        / "data"
        / "clean"
        / "project_example"
        / "2022"
        / "project_example_2022_clean.parquet"
    )
    assert smoke_clean.exists(), f"sampled clean not found: {smoke_clean}"
    smoke_mart = (
        root_dir / "smoke" / "data" / "mart" / "project_example" / "2022" / "rd_by_regione.parquet"
    )
    assert smoke_mart.exists(), f"sampled mart not found: {smoke_mart}"

    # NO output in _smoke_out/data/
    clean_out = root_dir / "data" / "clean" / "project_example" / "2022"
    assert not clean_out.exists(), "--sample-rows must NOT write to root/data/"


def test_cli_run_smoke_run_record_marked(tmp_path: Path) -> None:
    """contract: run record da 'run all --smoke' contiene smoke: true."""
    project_dir = tmp_path / "project-example"
    config_path = _copy_project_example(project_dir)
    root_dir = project_dir / "_smoke_out"
    runner = CliRunner()

    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(config_path),
            "--smoke",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # Trova il run record più recente in _smoke_out/smoke/data/_runs/project_example/2022/
    runs_dir = root_dir / "smoke" / "data" / "_runs" / "project_example" / "2022"
    assert runs_dir.exists(), f"runs dir not found: {runs_dir}"
    records = sorted(runs_dir.glob("*.json"), key=lambda p: p.stat().st_mtime, reverse=True)
    assert len(records) >= 1, "no run record found"

    latest = json.loads(records[0].read_text(encoding="utf-8"))
    assert latest.get("smoke") is True, (
        f"expected smoke=True in run record, got: {latest.get('smoke')}"
    )


def test_cli_run_full_smoke_isolates_support_output(tmp_path: Path) -> None:
    """contract: 'run full --smoke' isola output di candidate E support in {root}/smoke/."""
    project_dir = tmp_path / "project"
    config_path = _copy_project_example(project_dir)
    root_dir = project_dir / "_smoke_out"

    # Crea un support dataset minimale
    support_dir = tmp_path / "support_ds"
    (support_dir / "data").mkdir(parents=True)
    (support_dir / "sql").mkdir(parents=True)
    (support_dir / "sql" / "clean.sql").write_text(
        "SELECT 1 AS ok FROM raw_input\n", encoding="utf-8"
    )
    (support_dir / "data" / "dummy.csv").write_text("a;b\n1;2\n", encoding="utf-8")
    (support_dir / "sql" / "mart.sql").write_text("SELECT * FROM clean_input\n", encoding="utf-8")
    (support_dir / "dataset.yml").write_text(
        """schema_version: 1
root: out
dataset:
  name: support_ds
  years: [2022]
raw:
  sources:
    - name: csv
      type: local_file
      args:
        path: data/dummy.csv
        filename: support_ds_2022.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: support_mart
      sql: sql/mart.sql
""",
        encoding="utf-8",
    )

    # Aggiunge il support al candidate dataset.yml
    config_path.write_text(
        config_path.read_text(encoding="utf-8")
        + f"""
support:
  - name: "sup"
    config: "{support_dir / "dataset.yml"}"
    years: [2022]
""",
        encoding="utf-8",
    )

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--config", str(config_path), "--smoke", "--years", "2022"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # Candidate output in _smoke_out/smoke/data/
    smoke_clean = (
        root_dir
        / "smoke"
        / "data"
        / "clean"
        / "project_example"
        / "2022"
        / "project_example_2022_clean.parquet"
    )
    assert smoke_clean.exists(), f"candidate smoke clean not found: {smoke_clean}"
    smoke_mart = (
        root_dir / "smoke" / "data" / "mart" / "project_example" / "2022" / "rd_by_regione.parquet"
    )
    assert smoke_mart.exists(), f"candidate smoke mart not found: {smoke_mart}"

    # Niente candidate in _smoke_out/data/
    clean_out = root_dir / "data" / "clean" / "project_example" / "2022"
    assert not clean_out.exists(), "candidate smoke must NOT write to root/data/"

    # Support output in support_ds/out/smoke/data/
    sup_root = support_dir / "out"
    sup_clean = (
        sup_root
        / "smoke"
        / "data"
        / "clean"
        / "support_ds"
        / "2022"
        / "support_ds_2022_clean.parquet"
    )
    assert sup_clean.exists(), f"support smoke clean not found: {sup_clean}"

    # Niente support in support_ds/out/data/
    sup_clean_out = sup_root / "data" / "clean" / "support_ds" / "2022"
    assert not sup_clean_out.exists(), "support smoke must NOT write to support root/data/"


def test_cli_run_full_sample_rows_isolates_support_output(tmp_path: Path) -> None:
    """contract: 'run full --sample-rows' isola output di candidate E support in {root}/smoke/."""
    project_dir = tmp_path / "project"
    config_path = _copy_project_example(project_dir)
    root_dir = project_dir / "_smoke_out"

    # Crea un support dataset minimale
    support_dir = tmp_path / "support_ds"
    (support_dir / "data").mkdir(parents=True)
    (support_dir / "sql").mkdir(parents=True)
    (support_dir / "sql" / "clean.sql").write_text(
        "SELECT 1 AS ok FROM raw_input\n", encoding="utf-8"
    )
    (support_dir / "data" / "dummy.csv").write_text("a;b\n1;2\n", encoding="utf-8")
    (support_dir / "sql" / "mart.sql").write_text("SELECT * FROM clean_input\n", encoding="utf-8")
    (support_dir / "dataset.yml").write_text(
        """schema_version: 1
root: out
dataset:
  name: support_ds
  years: [2022]
raw:
  sources:
    - name: csv
      type: local_file
      args:
        path: data/dummy.csv
        filename: support_ds_2022.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: support_mart
      sql: sql/mart.sql
""",
        encoding="utf-8",
    )

    # Aggiunge il support al candidate dataset.yml
    config_path.write_text(
        config_path.read_text(encoding="utf-8")
        + f"""
support:
  - name: "sup"
    config: "{support_dir / "dataset.yml"}"
    years: [2022]
""",
        encoding="utf-8",
    )

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--config", str(config_path), "--sample-rows", "500", "--years", "2022"],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # Candidate output in _smoke_out/smoke/data/
    smoke_clean = (
        root_dir
        / "smoke"
        / "data"
        / "clean"
        / "project_example"
        / "2022"
        / "project_example_2022_clean.parquet"
    )
    assert smoke_clean.exists(), f"candidate sampled clean not found: {smoke_clean}"
    smoke_mart = (
        root_dir / "smoke" / "data" / "mart" / "project_example" / "2022" / "rd_by_regione.parquet"
    )
    assert smoke_mart.exists(), f"candidate sampled mart not found: {smoke_mart}"

    # Niente candidate in _smoke_out/data/
    clean_out = root_dir / "data" / "clean" / "project_example" / "2022"
    assert not clean_out.exists(), "candidate --sample-rows must NOT write to root/data/"

    # Support output in support_ds/out/smoke/data/
    sup_root = support_dir / "out"
    sup_clean = (
        sup_root
        / "smoke"
        / "data"
        / "clean"
        / "support_ds"
        / "2022"
        / "support_ds_2022_clean.parquet"
    )
    assert sup_clean.exists(), f"support sampled clean not found: {sup_clean}"

    # Niente support in support_ds/out/data/
    sup_clean_out = sup_root / "data" / "clean" / "support_ds" / "2022"
    assert not sup_clean_out.exists(), "support --sample-rows must NOT write to support root/data/"


def test_cli_run_full_support_in_clean_sql_with_sample_rows(tmp_path: Path) -> None:
    """contract: {support.*.mart} risolto correttamente in clean.sql con --sample-rows.

    Crea un support dataset minimo e un main dataset il cui clean.sql
    legge {support.lookup.mart}. Esegue run full --sample-rows 10 e
    verifica che il support venga risolto nel percorso smoke corretto.
    """
    # ── 1. Support dataset minimo ──
    sup = tmp_path / "support_ds"
    (sup / "data").mkdir(parents=True)
    (sup / "sql").mkdir(parents=True)
    (sup / "sql" / "clean.sql").write_text(
        "SELECT 1 AS id, 'hello' AS msg FROM raw_input\n", encoding="utf-8"
    )
    (sup / "data" / "dummy.csv").write_text("a;b\n1;hello\n2;world\n", encoding="utf-8")
    (sup / "sql" / "mart.sql").write_text("SELECT * FROM clean_input\n", encoding="utf-8")
    (sup / "dataset.yml").write_text(
        """schema_version: 1
root: out
dataset:
  name: lookup_ds
  years: [2022]
raw:
  sources:
    - name: csv
      type: local_file
      args:
        path: data/dummy.csv
        filename: lookup_2022.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: lookup_mart
      sql: sql/mart.sql
""",
        encoding="utf-8",
    )

    # ── 2. Main dataset con clean.sql che usa {support.lookup.mart} ──
    # Il main ha anche una sua fonte raw (dummy) perché la pipeline richiede raw.sources,
    # ma il clean.sql ignora raw_input e legge direttamente dal support via read_parquet.
    main = tmp_path / "main_ds"
    (main / "data").mkdir(parents=True)
    (main / "sql").mkdir(parents=True)
    (main / "sql" / "clean.sql").write_text(
        "SELECT msg FROM read_parquet('{support.lookup.mart}')\n",
        encoding="utf-8",
    )
    (main / "sql" / "mart.sql").write_text(
        "SELECT msg, 'ok' AS status FROM clean_input\n", encoding="utf-8"
    )
    (main / "data" / "dummy.csv").write_text("x\n1\n", encoding="utf-8")
    (main / "dataset.yml").write_text(
        f"""schema_version: 1
root: out
dataset:
  name: main_ds
  years: [2022]
raw:
  sources:
    - name: dummy
      type: local_file
      args:
        path: data/dummy.csv
        filename: main_2022.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: mart_main
      sql: sql/mart.sql
support:
  - name: "lookup"
    config: "{sup / "dataset.yml"}"
    years: [2022]
""",
        encoding="utf-8",
    )

    # ── 3. Esegui run full --sample-rows 10 ──
    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "run",
            "--config",
            str(main / "dataset.yml"),
            "--sample-rows",
            "10",
            "--years",
            "2022",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0, result.output

    # ── 4. Output del main in smoke/ ──
    root = main / "out"
    clean_parquet = (
        root / "smoke" / "data" / "clean" / "main_ds" / "2022" / "main_ds_2022_clean.parquet"
    )
    assert clean_parquet.exists(), f"main clean not found: {clean_parquet}"
    mart_parquet = root / "smoke" / "data" / "mart" / "main_ds" / "2022" / "mart_main.parquet"
    assert mart_parquet.exists(), f"main mart not found: {mart_parquet}"
    # Nessun output in root/data/
    assert not (root / "data" / "clean" / "main_ds" / "2022").exists()

    # ── 5. Output del support in smoke/ ──
    sup_root = sup / "out"
    sup_clean = (
        sup_root
        / "smoke"
        / "data"
        / "clean"
        / "lookup_ds"
        / "2022"
        / "lookup_ds_2022_clean.parquet"
    )
    assert sup_clean.exists(), f"support clean not found: {sup_clean}"
    sup_mart = sup_root / "smoke" / "data" / "mart" / "lookup_ds" / "2022" / "lookup_mart.parquet"
    assert sup_mart.exists(), f"support mart not found: {sup_mart}"
    # Nessun output del support in root/data/
    assert not (sup_root / "data" / "clean" / "lookup_ds" / "2022").exists()


def test_path_contract_espone_metadata_json() -> None:
    """`inspect provenance` legge il sidecar dal contratto, non a mano.

    Guardia cross-repo: il pattern `metadata_json` arriva da lab-connectors
    (PR #112). Finché non è in `main`, il test si salta con il motivo
    esplicito — appena il pattern esiste, gira e verifica il path.
    """
    from lab_connectors.gcs import get_bucket, resolve

    try:
        resolve("metadata_json", slug="farmacie", year=2026)
    except KeyError:
        pytest.skip("pattern 'metadata_json' non ancora in lab-connectors (PR #112)")

    assert resolve("metadata_json", slug="farmacie", year=2026) == "farmacie/2026/metadata.json"
    assert (
        resolve("metadata_json", prefix="rifiuti-urbani/", slug="ispra_rs_export", year=2024)
        == "rifiuti-urbani/ispra_rs_export/2024/metadata.json"
    )
    assert get_bucket("clean") == "dataciviclab-clean"
    assert get_bucket("mart") == "dataciviclab-mart"
