"""Mart per-anno nei support `dataset`: `{support.X.mart.<tabella>}`.

Un compose multi-anno che legge un mart per-anno (rifiuti-urbani 2018-2024)
non poteva usare `{support.X.mart.TABLE}`: il template risolveva sempre
`years[0]` del support. Ora il placeholder è l'anno del **run**, con fallback
al comportamento storico quando l'anno non c'è.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from toolkit.clean.run import run_clean
from toolkit.core.support import flatten_support_template_ctx, resolve_support_payloads
from tests.helpers import NoopLogger, write_parquet


def _payload() -> dict:
    return {
        "name": "s",
        "type": "dataset",
        "outputs": [],
        "mart": None,
        "mart_by_table": {"m": "/out/2018/m.parquet"},
        "mart_by_year": {
            "2018": {"m": "/out/2018/m.parquet"},
            "2024": {"m": "/out/2024/m.parquet"},
        },
    }


@pytest.mark.contract
def test_flatten_mart_uses_run_year() -> None:
    ctx = flatten_support_template_ctx([_payload()], year=2024)
    assert ctx["support.s.mart.m"] == "/out/2024/m.parquet"


@pytest.mark.contract
def test_flatten_mart_without_year_keeps_previous_behavior() -> None:
    ctx = flatten_support_template_ctx([_payload()])
    assert ctx["support.s.mart.m"] == "/out/2018/m.parquet"


@pytest.mark.contract
def test_flatten_mart_falls_back_when_year_missing() -> None:
    ctx = flatten_support_template_ctx([_payload()], year=2020)
    assert ctx["support.s.mart.m"] == "/out/2018/m.parquet"


def _support_config(root: Path) -> Path:
    path = root / "support" / "dataset.yml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        "\n".join(
            [
                f'root: "{(root / "out").as_posix()}"',
                "dataset:",
                '  name: "src"',
                "  years: [2022, 2023, 2024]",
                "mart:",
                "  tables:",
                '    - name: "m"',
                '      sql: "sql/m.sql"',
                '    - name: "m_flat"',
                '      sql: "sql/m_flat.sql"',
                "      years: [2022, 2023, 2024]",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    return path


def _compose(clean_sql: str, base: Path) -> dict:
    sql = base / "compose_clean.sql"
    sql.write_text(clean_sql, encoding="utf-8")
    return {"sql": str(sql)}


@pytest.mark.contract
def test_clean_reads_mart_of_run_year(tmp_path: Path) -> None:
    root = tmp_path / "out"
    support_yml = _support_config(tmp_path)
    for year in (2022, 2023, 2024):
        target = root / "data" / "mart" / "src" / str(year) / "m.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        write_parquet(target, f"CREATE TABLE t AS SELECT {year} AS anno")
    clean_cfg = _compose("SELECT * FROM read_parquet('{support.src.mart.m}')", tmp_path)

    result = run_clean(
        "compose",
        2024,
        str(root),
        clean_cfg,
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[
            {
                "name": "src",
                "type": "dataset",
                "config": str(support_yml),
                "years": [2022, 2023, 2024],
            }
        ],
        raw_enabled=False,
    )

    assert result["output_rows"] == 1
    parquet = root / "data" / "clean" / "compose" / "2024" / "compose_2024_clean.parquet"
    assert duckdb.connect().execute(
        f"SELECT anno FROM read_parquet('{parquet.as_posix()}')"
    ).fetchall() == [(2024,)]


@pytest.mark.contract
def test_clean_reads_flat_mart_regardless_of_year(tmp_path: Path) -> None:
    root = tmp_path / "out"
    support_yml = _support_config(tmp_path)
    flat = root / "data" / "mart" / "src" / "m_flat.parquet"
    flat.parent.mkdir(parents=True, exist_ok=True)
    write_parquet(
        flat,
        "CREATE TABLE t AS SELECT * FROM (VALUES (2022), (2023), (2024)) AS v(anno)",
    )
    clean_cfg = _compose("SELECT * FROM read_parquet('{support.src.mart.m_flat}')", tmp_path)

    result = run_clean(
        "compose",
        2024,
        str(root),
        clean_cfg,
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[
            {
                "name": "src",
                "type": "dataset",
                "config": str(support_yml),
                "years": [2022, 2023, 2024],
            }
        ],
        raw_enabled=False,
    )

    assert result["output_rows"] == 3


@pytest.mark.contract
def test_external_table_is_per_year() -> None:
    """Anche un external con `table` espone il mart per-anno (URI {year})."""
    payload = resolve_support_payloads(
        [
            {
                "name": "ext",
                "type": "external",
                "table": "m",
                "uri": "https://storage.example/{year}/m.parquet",
                "years": [2022, 2024],
            }
        ],
        require_exists=False,
    )[0]

    assert payload["mart_by_table"]["m"].endswith("/2022/m.parquet")
    ctx = flatten_support_template_ctx([payload], year=2024)
    assert ctx["support.ext.mart.m"] == "https://storage.example/2024/m.parquet"


@pytest.mark.contract
def test_external_single_file_table_has_year_map() -> None:
    payload = resolve_support_payloads(
        [
            {
                "name": "ext",
                "type": "external",
                "table": "m",
                "uri": "https://storage.example/m.parquet",
                "years": [2026],
            }
        ],
        require_exists=False,
    )[0]

    assert payload["mart_by_year"] == {"2026": {"m": "https://storage.example/m.parquet"}}
    ctx = flatten_support_template_ctx([payload], year=2026)
    assert ctx["support.ext.mart.m"] == "https://storage.example/m.parquet"


@pytest.mark.policy
def test_external_glob_is_not_mapped_per_year() -> None:
    """Un glob HTTP non è leggibile per-anno: nessuna mappa, meglio un errore."""
    payload = resolve_support_payloads(
        [
            {
                "name": "ext",
                "type": "external",
                "table": "m",
                "uri": "https://storage.example/*/m.parquet",
                "years": [2022, 2024],
            }
        ],
        require_exists=False,
    )[0]

    assert payload["mart_by_year"] == {}
    assert "support.ext.mart.m" not in flatten_support_template_ctx([payload], year=2024)
