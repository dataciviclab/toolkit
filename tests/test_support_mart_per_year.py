"""Mart per-anno nei support: `{support.X.mart.<tabella>}` segue l'anno del run.

Prima il placeholder risolveva sempre `years[0]` del support: un compose
multi-anno che legge un mart per-anno teneva un `raw` locale come trasporto.
Ora è l'anno del run, con fallback al comportamento storico.
"""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from toolkit.clean.run import run_clean
from toolkit.core.support import flatten_support_template_ctx, resolve_support_payloads
from tests.helpers import NoopLogger, write_parquet


def _dataset_payload() -> dict:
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
@pytest.mark.parametrize(
    ("year", "expected"),
    [
        (2024, "/out/2024/m.parquet"),
        (None, "/out/2018/m.parquet"),
        (2020, "/out/2018/m.parquet"),
    ],
)
def test_flatten_mart_anno_del_run_con_fallback(year: int | None, expected: str) -> None:
    ctx = flatten_support_template_ctx([_dataset_payload()], year=year)
    assert ctx["support.s.mart.m"] == expected


@pytest.mark.contract
@pytest.mark.parametrize(
    ("uri", "years", "year", "expected"),
    [
        ("https://x/{year}/m.parquet", [2022, 2024], 2024, "https://x/2024/m.parquet"),
        ("https://x/m.parquet", [2026], 2026, "https://x/m.parquet"),
        # Un glob HTTP non è leggibile per-anno: niente mappa, errore esplicito.
        ("https://x/*/m.parquet", [2022, 2024], 2024, None),
    ],
)
def test_external_table_per_anno_e_glob(
    uri: str, years: list[int], year: int, expected: str | None
) -> None:
    payload = resolve_support_payloads(
        [{"name": "ext", "type": "external", "table": "m", "uri": uri, "years": years}],
        require_exists=False,
    )[0]
    ctx = flatten_support_template_ctx([payload], year=year)
    assert ctx.get("support.ext.mart.m") == expected


def _probe(tmp_path: Path, table: str) -> tuple[Path, Path]:
    """Support `src` con mart per-anno (`m`) o flat (`m_flat`) + clean SQL."""
    root = tmp_path / "out"
    support = tmp_path / "support" / "dataset.yml"
    support.parent.mkdir(parents=True, exist_ok=True)
    flat = table.endswith("_flat")
    support.write_text(
        f'root: "{root.as_posix()}"\n'
        'dataset:\n  name: "src"\n  years: [2022, 2023, 2024]\n'
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        "mart:\n  tables:\n"
        f'    - name: "{table}"\n      sql: "sql/m.sql"\n'
        + ("      years: [2022, 2023, 2024]\n" if flat else ""),
        encoding="utf-8",
    )
    if flat:
        target = root / "data" / "mart" / "src" / f"{table}.parquet"
        target.parent.mkdir(parents=True)
        write_parquet(
            target,
            "CREATE TABLE t AS SELECT * FROM (VALUES (2022), (2023), (2024)) AS v(anno)",
        )
    else:
        for year in (2022, 2023, 2024):
            target = root / "data" / "mart" / "src" / str(year) / f"{table}.parquet"
            target.parent.mkdir(parents=True)
            write_parquet(target, f"CREATE TABLE t AS SELECT {year} AS anno")
    sql = tmp_path / "clean.sql"
    sql.write_text(
        f"SELECT * FROM read_parquet('{{support.src.mart.{table}}}')",
        encoding="utf-8",
    )
    return root, sql


@pytest.mark.contract
@pytest.mark.parametrize(
    ("table", "expected_years"),
    [("m", [2024]), ("m_flat", [2022, 2023, 2024])],
)
def test_clean_legge_il_mart_giusto(tmp_path: Path, table: str, expected_years: list[int]) -> None:
    root, sql = _probe(tmp_path, table)

    result = run_clean(
        "compose",
        2024,
        str(root),
        {"sql": str(sql)},
        NoopLogger(),
        base_dir=tmp_path,
        support_cfg=[
            {
                "name": "src",
                "type": "dataset",
                "config": str(tmp_path / "support" / "dataset.yml"),
                "years": [2022, 2023, 2024],
            }
        ],
        raw_enabled=False,
    )

    parquet = root / "data" / "clean" / "compose" / "2024" / "compose_2024_clean.parquet"
    years = [
        row[0]
        for row in duckdb.connect()
        .execute(f"SELECT anno FROM read_parquet('{parquet.as_posix()}') ORDER BY 1")
        .fetchall()
    ]
    assert result["output_rows"] == len(expected_years)
    assert years == expected_years
