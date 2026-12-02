"""Compose senza RAW — ``raw.enabled: false``.

Il compose deriva da artefatti già pubblicati (`support`): non ha una fonte
RAW propria e il CLEAN non deve creare ``raw_input``. Questi test proteggono
il contratto config, il piano di esecuzione e il fail esplicito quando un SQL
cerca comunque le view RAW.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit.clean.run import run_clean
from toolkit.cli.app import app
from toolkit.cli.cmd_run import _validate_execution_plan
from toolkit.core.config import ensure_dict, load_config
from toolkit.domain.sql_validation import validate_sql_dry_run
from tests.helpers import NoopLogger, write_parquet, write_text


def _compose_yml(
    base_dir: Path,
    *,
    raw_block: str = "raw:\n  enabled: false\n",
    clean_block: str = 'clean:\n  sql: "sql/clean.sql"\n',
    support_block: str,
    mart_name: str = "compose_demo",
) -> Path:
    body = "\n".join(
        [
            f'root: "{(base_dir / "out").as_posix()}"',
            "dataset:",
            f'  name: "{mart_name}"',
            "  years: [2026]",
            raw_block.rstrip("\n"),
            clean_block.rstrip("\n"),
            support_block.rstrip("\n"),
            "mart:",
            "  tables:",
            '    - name: "mart_people"',
            '      sql: "sql/mart_people.sql"',
        ]
    )
    path = base_dir / "dataset.yml"
    path.write_text(body + "\n", encoding="utf-8")
    return path


def _support_file(base_dir: Path) -> Path:
    src = base_dir / "src.parquet"
    write_parquet(src, "CREATE TABLE t AS SELECT 1 AS id, 'anna' AS nome")
    return src


def _sql(base_dir: Path, clean_sql: str, mart_sql: str = "SELECT * FROM clean_input") -> None:
    write_text(base_dir / "sql" / "clean.sql", clean_sql)
    write_text(base_dir / "sql" / "mart_people.sql", mart_sql)


# ── Config contract ────────────────────────────────────────────────────────


@pytest.mark.contract
def test_raw_enabled_false_parses_and_disables_raw(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    assert cfg.raw_disabled is True
    assert cfg.is_mart_only is False


@pytest.mark.policy
def test_raw_enabled_false_with_sources_is_rejected(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg_path = _compose_yml(
        tmp_path,
        raw_block=(
            "raw:\n"
            "  enabled: false\n"
            "  sources:\n"
            "    - type: local_file\n"
            "      args:\n"
            '        path: "."\n'
            '        filename: "x.csv"\n'
        ),
        support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
    )

    with pytest.raises(ValueError, match="raw.enabled=false"):
        load_config(str(cfg_path))


@pytest.mark.policy
def test_raw_enabled_false_requires_clean_sql(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg_path = _compose_yml(
        tmp_path,
        clean_block="",
        support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
    )

    with pytest.raises(ValueError, match="richiede clean.sql"):
        load_config(str(cfg_path))


# ── Piano di esecuzione ────────────────────────────────────────────────────


@pytest.mark.contract
def test_run_all_drops_raw_layer(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id, nome FROM read_parquet('{support.src.path}')")
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    assert _validate_execution_plan(cfg, "all") == ["clean", "mart"]
    assert _validate_execution_plan(cfg, "clean") == ["clean"]


@pytest.mark.policy
def test_run_raw_on_compose_is_rejected(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    with pytest.raises(ValueError, match="raw is disabled"):
        _validate_execution_plan(cfg, "raw")


# ── Runtime CLEAN ──────────────────────────────────────────────────────────


@pytest.mark.contract
def test_clean_reads_support_without_raw_dir(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id, nome FROM read_parquet('{support.src.path}')")
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    assert not (cfg.root / "data" / "raw" / cfg.dataset / "2026").exists()
    result = run_clean(
        cfg.dataset,
        2026,
        str(cfg.root),
        ensure_dict(cfg.clean),
        NoopLogger(),
        base_dir=cfg.base_dir,
        support_cfg=[{"name": "src", "type": "file", "path": str(src)}],
        raw_enabled=False,
    )

    assert result["output_rows"] == 1
    metadata = json.loads(
        (cfg.root / "data" / "clean" / cfg.dataset / "2026" / "metadata.json").read_text()
    )
    assert metadata["inputs"] == []
    assert metadata["read_source_used"] == "none"


@pytest.mark.policy
def test_clean_rejects_raw_input_reference(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id FROM raw_input")
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    with pytest.raises(ValueError, match="raw.enabled=false"):
        run_clean(
            cfg.dataset,
            2026,
            str(cfg.root),
            ensure_dict(cfg.clean),
            NoopLogger(),
            base_dir=cfg.base_dir,
            support_cfg=[{"name": "src", "type": "file", "path": str(src)}],
            raw_enabled=False,
        )


@pytest.mark.policy
def test_dry_run_rejects_raw_input_reference(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id FROM raw_input")
    cfg = load_config(
        str(
            _compose_yml(
                tmp_path,
                support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
            )
        )
    )

    with pytest.raises(ValueError, match="raw.enabled=false"):
        validate_sql_dry_run(cfg, year=2026, layers=["clean", "mart"], dry_run=True)


# ── End-to-end CLI ─────────────────────────────────────────────────────────


@pytest.mark.smoke
def test_run_all_end_to_end_without_raw(tmp_path: Path, runner) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id, nome FROM read_parquet('{support.src.path}')")
    cfg_path = _compose_yml(
        tmp_path,
        support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
    )

    result = runner.invoke(app, ["run", "--config", str(cfg_path)])

    assert result.exit_code == 0, result.output
    root = tmp_path / "out"
    assert (
        root / "data" / "clean" / "compose_demo" / "2026" / "compose_demo_2026_clean.parquet"
    ).exists()
    assert (root / "data" / "mart" / "compose_demo" / "2026" / "mart_people.parquet").exists()
    assert not (root / "data" / "raw").exists()


@pytest.mark.policy
def test_dry_run_plan_has_no_raw_step(tmp_path: Path, runner) -> None:
    src = _support_file(tmp_path)
    _sql(tmp_path, "SELECT id, nome FROM read_parquet('{support.src.path}')")
    cfg_path = _compose_yml(
        tmp_path,
        support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
    )

    result = runner.invoke(app, ["run", "--config", str(cfg_path), "--dry-run"])

    assert result.exit_code == 0, result.output
    assert "steps: clean, mart" in result.output
