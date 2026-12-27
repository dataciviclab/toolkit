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
from toolkit.mart.run import run_mart
from toolkit.cli.app import app
from toolkit.cli.cmd_run import _validate_execution_plan
from toolkit.core.config import ensure_dict, load_config
from toolkit.core.support import resolve_support_payloads, support_inputs_from_payloads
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


@pytest.mark.policy
def test_raw_disabled_rejects_residual_raw_options(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg_path = _compose_yml(
        tmp_path,
        raw_block="raw:\n  enabled: false\n  output_policy: overwrite\n",
        support_block=f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"',
    )

    with pytest.raises(ValueError, match="raw.output_policy"):
        load_config(str(cfg_path))


@pytest.mark.policy
def test_materialize_only_for_external_support(tmp_path: Path) -> None:
    src = _support_file(tmp_path)
    cfg_path = _compose_yml(
        tmp_path,
        support_block=(
            'support:\n  - name: "src"\n    type: file\n'
            f'    path: "{src.as_posix()}"\n    materialize: true'
        ),
    )

    with pytest.raises(ValueError, match="materialize è solo per type: external"):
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
    assert metadata["read_source_used"] == "none"
    # Provenienza: il support è l'input vero del compose, non il RAW assente.
    assert len(metadata["inputs"]) == 1
    support_input = metadata["inputs"][0]
    assert support_input["support"] == "src"
    assert support_input["file"].endswith(".parquet")
    assert support_input["sha256"]


@pytest.mark.contract
def test_mart_only_compose_records_support_inputs(tmp_path: Path) -> None:
    """Un compose mart-only (senza CLEAN) dichiara i support in ``inputs``.

    Prima del fix ``metadata.inputs`` era ``[]`` e ``provenance`` usciva
    ``full`` senza tracciare i support letti dallo SQL.
    """
    from toolkit.domain.provenance import FULL, build_chain

    src = _support_file(tmp_path)
    write_text(
        tmp_path / "sql" / "mart_people.sql",
        f"SELECT * FROM read_parquet('{src.as_posix()}')",
    )
    out = tmp_path / "out"
    result = run_mart(
        "compose_demo",
        2026,
        str(out),
        {
            "tables": [
                {"name": "mart_people", "sql": "sql/mart_people.sql"},
            ]
        },
        NoopLogger(),
        base_dir=tmp_path,
        clean_cfg={},
        support_cfg=[{"name": "src", "type": "file", "path": str(src)}],
    )
    assert result["output_rows"] == 1
    meta = json.loads(
        (out / "data" / "mart" / "compose_demo" / "2026" / "metadata.json").read_text()
    )
    assert meta["inputs"]
    support_input = meta["inputs"][0]
    assert support_input["support"] == "src"
    assert support_input["file"] == "src.parquet"
    assert support_input["sha256"]

    chain = build_chain(
        slug="compose_demo",
        layer="mart",
        year=2026,
        metadata=meta,
        pipeline_run=None,
    )
    assert chain.completeness != FULL
    assert any("non clean non seguiti" in item for item in chain.missing)


@pytest.mark.contract
def test_compose_invalid_support_is_not_swallowed(tmp_path: Path) -> None:
    """Un support mal configurato non deve essere inghiottito dal run compose."""
    write_text(tmp_path / "sql" / "clean.sql", "SELECT 1 AS id")
    with pytest.raises(FileNotFoundError):
        run_clean(
            "compose_demo",
            2026,
            str(tmp_path / "out"),
            {"sql": "sql/clean.sql"},
            NoopLogger(),
            base_dir=tmp_path,
            support_cfg=[
                {
                    "name": "bad",
                    "type": "dataset",
                    "config": str(tmp_path / "missing.yml"),
                }
            ],
            raw_enabled=False,
        )


@pytest.mark.contract
def test_mart_only_compose_links_support_clean_parent(tmp_path: Path) -> None:
    """Un compose mart-only con un clean di support traccia il parent e può essere full."""
    from toolkit.core.metadata import file_record
    from toolkit.domain.provenance import FULL, build_chain

    src = tmp_path / "src_2026_clean.parquet"
    write_parquet(src, "CREATE TABLE t AS SELECT 1 AS id")
    write_text(tmp_path / "dataset.yml", "dataset:\n  name: compose_demo\n  years: [2026]\n")
    write_text(
        tmp_path / "sql" / "mart_people.sql",
        f"SELECT * FROM read_parquet('{src.as_posix()}')",
    )
    out = tmp_path / "out"
    run_mart(
        "compose_demo",
        2026,
        str(out),
        {
            "tables": [
                {"name": "mart_people", "sql": "sql/mart_people.sql"},
            ]
        },
        NoopLogger(),
        base_dir=tmp_path,
        clean_cfg={},
        support_cfg=[{"name": "src", "type": "file", "path": str(src)}],
    )
    meta = json.loads(
        (out / "data" / "mart" / "compose_demo" / "2026" / "metadata.json").read_text()
    )
    output_record = file_record(src)
    parent = build_chain(
        slug="src",
        layer="clean",
        year=2026,
        metadata={
            "layer": "clean",
            "dataset": "src",
            "year": 2026,
            "config_hash": "cfg-clean",
            "inputs": [
                {
                    "file": "raw_input.csv",
                    "sha256": "a" * 64,
                    "bytes": 1,
                    "origin": "https://example.test/src.csv",
                }
            ],
            "outputs": [output_record],
        },
        pipeline_run=None,
    )
    chain = build_chain(
        slug="compose_demo",
        layer="mart",
        year=2026,
        metadata=meta,
        pipeline_run=None,
        parent=parent,
    )
    assert chain.parent is not None
    assert chain.parent.slug == "src"
    assert chain.parent_link_ok is True
    assert chain.completeness == FULL
    assert chain.missing == ()


@pytest.mark.contract
def test_support_input_records_external_origin(tmp_path: Path) -> None:
    """Un support external entra negli inputs con origin; senza sha (non scaricato)."""
    records = support_inputs_from_payloads(
        resolve_support_payloads(
            [
                {
                    "name": "ext",
                    "type": "external",
                    "uri": "https://storage.example/ext.parquet",
                }
            ],
            require_exists=False,
            smoke=False,
            root=tmp_path,
        )
    )

    assert records == [
        {
            "support": "ext",
            "file": "https://storage.example/ext.parquet",
            "origin": "https://storage.example/ext.parquet",
            "sha256": None,
            "bytes": None,
        }
    ]


@pytest.mark.contract
def test_provenance_sees_external_support_origin(tmp_path: Path) -> None:
    """La chain del clean compose non si ferma più a «source_urls assente»."""
    from toolkit.domain.provenance import build_chain

    records = support_inputs_from_payloads(
        resolve_support_payloads(
            [{"name": "ext", "type": "external", "uri": "https://storage.example/ext.parquet"}],
            require_exists=False,
            smoke=False,
            root=tmp_path,
        )
    )
    metadata = {
        "layer": "clean",
        "dataset": "compose_demo",
        "year": 2026,
        "run_id": "r1",
        "config_hash": "abc",
        "inputs": records,
        "outputs": [{"file": "compose_demo_2026_clean.parquet", "sha256": "x", "bytes": 1}],
    }

    chain = build_chain(slug="compose_demo", layer="clean", year=2026, metadata=metadata)

    assert chain.source_urls == ("https://storage.example/ext.parquet",)
    assert "source_urls" not in " ".join(chain.missing)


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
def test_raw_input_in_comment_or_literal_is_not_a_reference(tmp_path: Path) -> None:
    """Un commento o una stringa non sono un riferimento alla view RAW."""
    for index, sql in enumerate(
        [
            "SELECT 1 AS x -- non usiamo raw_input",
            "SELECT 'raw_input' AS x",
        ]
    ):
        base = tmp_path / f"case{index}"
        base.mkdir()
        src = _support_file(base)
        _sql(base, sql)
        cfg = load_config(
            str(
                _compose_yml(
                    base,
                    support_block=(
                        f'support:\n  - name: "src"\n    type: file\n    path: "{src.as_posix()}"'
                    ),
                )
            )
        )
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
