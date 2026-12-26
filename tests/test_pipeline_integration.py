from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest
from tests.helpers import NoopLogger

from toolkit.clean.run import run_clean
from toolkit.cli.inspect.profile_ops import run_profile as run_profile_fn
from toolkit.core.config import load_config
from toolkit.clean.validate import run_clean_validation
from toolkit.mart.run import run_mart
from toolkit.mart.validate import run_mart_validation
from toolkit.raw.run import run_raw

pytestmark = pytest.mark.policy


def test_clean_propagates_duckdb_memory_limit(
    project_example: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """memory_limit da duckdb.memory_limit arriva a safe_connect nel clean.

    Prova del fuoco per la propagazione config → safe_connect (il parsing
    è coperto altrove; qui la riga mancante in cmd_run farebbe fallire).
    """
    import toolkit.clean.sql_execute as sql_execute_mod

    captured: dict = {}
    real_safe_connect = sql_execute_mod.safe_connect

    def _spy(*args, **kwargs):
        captured["config"] = kwargs.get("config")
        return real_safe_connect(*args, **kwargs)

    monkeypatch.setattr(sql_execute_mod, "safe_connect", _spy)

    _simplify_sql_project(project_example)
    config_path = project_example / "dataset.yml"
    with config_path.open("a", encoding="utf-8") as fh:
        fh.write("\nduckdb:\n")
        fh.write('  memory_limit: "4GB"\n')

    monkeypatch.chdir(project_example)
    cfg = load_config(config_path)
    year = cfg.years[0]
    logger = NoopLogger()

    run_raw(
        cfg.dataset,
        year,
        cfg.root,
        cfg.raw,
        logger,
        base_dir=cfg.base_dir,
        output_cfg=cfg.output,
        clean_cfg=cfg.clean,
    )
    run_clean(
        cfg.dataset,
        year,
        cfg.root,
        cfg.clean,
        logger,
        base_dir=cfg.base_dir,
        output_cfg=cfg.output,
        memory_limit=cfg.duckdb.memory_limit if cfg.duckdb else None,
    )

    assert captured.get("config") == {"memory_limit": "4GB"}


def _append_output_cfg(config_path: Path, *, artifacts: str) -> None:
    with config_path.open("a", encoding="utf-8") as fh:
        fh.write("\noutput:\n")
        fh.write(f"  artifacts: {artifacts}\n")


def _simplify_sql_project(dst: Path) -> None:
    shutil.rmtree(dst / "_smoke_out", ignore_errors=True)
    (dst / "sql" / "clean.sql").write_text(
        "SELECT 1 AS ok FROM raw_input LIMIT 1\n", encoding="utf-8"
    )
    mart_dir = dst / "sql" / "mart"
    for sql_path in mart_dir.glob("*.sql"):
        sql_path.write_text("SELECT * FROM clean_input\n", encoding="utf-8")


def test_artifacts_policy_minimal_behaves_like_standard(project_example: Path, monkeypatch) -> None:
    """minimal policy no longer suppresses artifacts — same output as standard."""
    _simplify_sql_project(project_example)
    config_path = project_example / "dataset.yml"
    _append_output_cfg(config_path, artifacts="minimal")

    monkeypatch.chdir(project_example)
    cfg = load_config(config_path)
    year = cfg.years[0]
    logger = NoopLogger()

    run_raw(
        cfg.dataset,
        year,
        cfg.root,
        cfg.raw,
        logger,
        base_dir=cfg.base_dir,
        output_cfg=cfg.output,
        clean_cfg=cfg.clean,
    )
    run_profile_fn(cfg, [year], logger)
    run_clean(
        cfg.dataset, year, cfg.root, cfg.clean, logger, base_dir=cfg.base_dir, output_cfg=cfg.output
    )
    run_mart(
        cfg.dataset,
        year,
        cfg.root,
        cfg.mart,
        logger,
        base_dir=cfg.base_dir,
        clean_cfg=cfg.clean,
        output_cfg=cfg.output,
    )
    run_clean_validation(cfg, year, logger)
    run_mart_validation(cfg, year, logger)

    root = Path(cfg.root)
    raw_dir = root / "data" / "raw" / cfg.dataset / str(year)
    clean_dir = root / "data" / "clean" / cfg.dataset / str(year)
    mart_dir = root / "data" / "mart" / cfg.dataset / str(year)

    assert (raw_dir / "metadata.json").exists()
    assert (clean_dir / "metadata.json").exists()
    assert (mart_dir / "metadata.json").exists()


def test_artifacts_policy_standard_keeps_expected_artifacts(
    project_example: Path, monkeypatch
) -> None:
    _simplify_sql_project(project_example)
    config_path = project_example / "dataset.yml"
    _append_output_cfg(config_path, artifacts="standard")

    monkeypatch.chdir(project_example)
    cfg = load_config(config_path)
    year = cfg.years[0]
    logger = NoopLogger()

    run_raw(
        cfg.dataset,
        year,
        cfg.root,
        cfg.raw,
        logger,
        base_dir=cfg.base_dir,
        output_cfg=cfg.output,
        clean_cfg=cfg.clean,
    )
    run_profile_fn(cfg, [year], logger)
    run_clean(
        cfg.dataset, year, cfg.root, cfg.clean, logger, base_dir=cfg.base_dir, output_cfg=cfg.output
    )
    run_mart(
        cfg.dataset,
        year,
        cfg.root,
        cfg.mart,
        logger,
        base_dir=cfg.base_dir,
        clean_cfg=cfg.clean,
        output_cfg=cfg.output,
    )
    run_clean_validation(cfg, year, logger)
    run_mart_validation(cfg, year, logger)

    root = Path(cfg.root)
    raw_dir = root / "data" / "raw" / cfg.dataset / str(year)
    profile_dir = raw_dir / "_profile"
    clean_dir = root / "data" / "clean" / cfg.dataset / str(year)
    mart_dir = root / "data" / "mart" / cfg.dataset / str(year)

    assert (profile_dir / "raw_profile.json").exists()
    # suggested_read.yml non è più scritto da run raw — deriva da raw_profile.json al volo
    assert (clean_dir / "_run" / "clean_rendered.sql").exists()
    assert any((mart_dir / "_run").glob("*_rendered.sql"))


def test_run_mart_supports_root_posix_placeholder(tmp_path: Path) -> None:
    config_path = tmp_path / "dataset.yml"
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir(parents=True, exist_ok=True)
    root_dir = tmp_path / "out"
    dataset = "demo_ds"
    year = 2022

    clean_dir = root_dir / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    clean_path = clean_dir / f"{dataset}_{year}_clean.parquet"
    duckdb.execute(f"COPY (SELECT 1 AS value) TO '{clean_path.as_posix()}' (FORMAT PARQUET)")

    lookup_path = root_dir / "lookup" / "mart_lookup_2022.parquet"
    lookup_path.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(f"COPY (SELECT 'ok' AS marker) TO '{lookup_path.as_posix()}' (FORMAT PARQUET)")

    (sql_dir / "mart_example.sql").write_text(
        "select * from read_parquet('{root_posix}/lookup/mart_lookup_2022.parquet')",
        encoding="utf-8",
    )
    config_path.write_text(
        "\n".join(
            [
                f'root: "{root_dir.as_posix()}"',
                "dataset:",
                f'  name: "{dataset}"',
                f"  years: [{year}]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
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
    (tmp_path / "sql" / "clean.sql").write_text("select 1 as value", encoding="utf-8")

    cfg = load_config(config_path)
    logger = NoopLogger()
    result = run_mart(
        cfg.dataset,
        year,
        cfg.root,
        cfg.mart,
        logger,
        base_dir=cfg.base_dir,
        clean_cfg=cfg.clean,
        output_cfg=cfg.output,
    )

    mart_output = root_dir / "data" / "mart" / dataset / str(year) / "mart_example.parquet"
    assert mart_output.exists()
    assert duckdb.execute(
        f"SELECT marker FROM read_parquet('{mart_output.as_posix()}')"
    ).fetchone() == ("ok",)
    assert result["output_rows"] == 1


def test_run_mart_supports_support_placeholder(tmp_path: Path) -> None:
    config_path = tmp_path / "dataset.yml"
    sql_dir = tmp_path / "sql"
    sql_dir.mkdir(parents=True, exist_ok=True)
    root_dir = tmp_path / "out"
    dataset = "demo_ds"
    year = 2022

    clean_dir = root_dir / "data" / "clean" / dataset / str(year)
    clean_dir.mkdir(parents=True, exist_ok=True)
    clean_path = clean_dir / f"{dataset}_{year}_clean.parquet"
    duckdb.execute(f"COPY (SELECT 1 AS value) TO '{clean_path.as_posix()}' (FORMAT PARQUET)")

    support_root = tmp_path / "support_out"
    support_output = support_root / "data" / "mart" / "lookup_ds" / "2024" / "lookup_table.parquet"
    support_output.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(
        f"COPY (SELECT 'ok' AS marker) TO '{support_output.as_posix()}' (FORMAT PARQUET)"
    )
    # ADR-005: output attesi = clean + mart → il fixture crea anche il clean
    support_clean = (
        support_root / "data" / "clean" / "lookup_ds" / "2024" / "lookup_ds_2024_clean.parquet"
    )
    support_clean.parent.mkdir(parents=True, exist_ok=True)
    duckdb.execute(f"COPY (SELECT 'ok' AS marker) TO '{support_clean.as_posix()}' (FORMAT PARQUET)")

    support_config = tmp_path / "support_dataset.yml"
    support_config.write_text(
        "\n".join(
            [
                f'root: "{support_root.as_posix()}"',
                "dataset:",
                '  name: "lookup_ds"',
                "  years: [2024]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
                "clean: {}",
                "mart:",
                "  tables:",
                '    - name: "lookup_table"',
                '      sql: "sql/lookup.sql"',
            ]
        ),
        encoding="utf-8",
    )

    (sql_dir / "mart_example.sql").write_text(
        "select * from read_parquet('{support.lookup.mart}')",
        encoding="utf-8",
    )
    config_path.write_text(
        "\n".join(
            [
                f'root: "{root_dir.as_posix()}"',
                "dataset:",
                f'  name: "{dataset}"',
                f"  years: [{year}]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_example"',
                '      sql: "sql/mart_example.sql"',
                "support:",
                '  - name: "lookup"',
                f'    config: "{support_config.as_posix()}"',
                "    years: [2024]",
            ]
        ),
        encoding="utf-8",
    )
    (tmp_path / "sql" / "clean.sql").write_text("select 1 as value", encoding="utf-8")

    cfg = load_config(config_path)
    logger = NoopLogger()
    result = run_mart(
        cfg.dataset,
        year,
        cfg.root,
        cfg.mart,
        logger,
        base_dir=cfg.base_dir,
        clean_cfg=cfg.clean,
        output_cfg=cfg.output,
        support_cfg=cfg.support,
    )

    mart_output = root_dir / "data" / "mart" / dataset / str(year) / "mart_example.parquet"
    assert mart_output.exists()
    assert duckdb.execute(
        f"SELECT marker FROM read_parquet('{mart_output.as_posix()}')"
    ).fetchone() == ("ok",)
    assert result["output_rows"] == 1


def test_run_mart_rimuove_output_non_dichiarati(project_example: Path, monkeypatch) -> None:
    """Issue #426: il run mart elimina i parquet non piu' dichiarati."""
    _simplify_sql_project(project_example)
    config_path = project_example / "dataset.yml"

    monkeypatch.chdir(project_example)
    cfg = load_config(config_path)
    year = cfg.years[0]
    logger = NoopLogger()

    run_raw(
        cfg.dataset,
        year,
        cfg.root,
        cfg.raw,
        logger,
        base_dir=cfg.base_dir,
        output_cfg=cfg.output,
        clean_cfg=cfg.clean,
    )
    run_profile_fn(cfg, [year], logger)
    run_clean(
        cfg.dataset, year, cfg.root, cfg.clean, logger, base_dir=cfg.base_dir, output_cfg=cfg.output
    )

    mart_dir = Path(cfg.root) / "data" / "mart" / cfg.dataset / str(year)
    mart_dir.mkdir(parents=True, exist_ok=True)
    stale = mart_dir / "mart_vecchia.parquet"
    stale.write_bytes(b"stale")

    run_mart(
        cfg.dataset,
        year,
        cfg.root,
        cfg.mart,
        logger,
        base_dir=cfg.base_dir,
        clean_cfg=cfg.clean,
        output_cfg=cfg.output,
    )

    assert not stale.exists(), "il parquet non dichiarato deve essere rimosso"
    assert (mart_dir / "rd_by_regione.parquet").exists()
