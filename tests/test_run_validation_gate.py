from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit import runtime
from toolkit.cli import cmd_run

pytestmark = pytest.mark.contract


def _write_config(path: Path, *, fail_on_error: bool) -> None:
    sql_dir = path.parent / "sql" / "mart"
    sql_dir.mkdir(parents=True, exist_ok=True)
    (path.parent / "sql" / "clean.sql").write_text("select 1 as value", encoding="utf-8")
    (sql_dir / "mart_example.sql").write_text("select * from clean_input", encoding="utf-8")
    path.write_text(
        "\n".join(
            [
                f'root: "{(path.parent / "out").as_posix()}"',
                "dataset:",
                '  name: "test_dataset"',
                "  years: [2022]",
                "raw:",
                "  sources:",
                "    - name: dummy",
                "      type: local_file",
                "      args:",
                "        path: data/input.csv",
                "        filename: input.csv",
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_example"',
                '      sql: "sql/mart/mart_example.sql"',
                "validation:",
                f"  fail_on_error: {'true' if fail_on_error else 'false'}",
            ]
        ),
        encoding="utf-8",
    )


def _read_run_record(root: Path) -> dict[str, object]:
    runs_dir = root / "data" / "_runs" / "test_dataset" / "2022"
    records = list(runs_dir.glob("*.json"))
    assert len(records) == 1
    return json.loads(records[0].read_text(encoding="utf-8"))


def _ok_summary() -> dict[str, object]:
    return {
        "passed": True,
        "errors_count": 0,
        "warnings_count": 0,
        "checks": [],
    }


def _failed_summary() -> dict[str, object]:
    return {
        "passed": False,
        "errors_count": 1,
        "warnings_count": 0,
        "checks": [{"name": "errors", "status": "failed", "details": "errors=1"}],
    }


def test_run_stops_after_failed_validation_when_fail_on_error_true(
    tmp_path: Path, monkeypatch
) -> None:
    config_path = tmp_path / "dataset.yml"
    _write_config(config_path, fail_on_error=True)

    calls = {"mart": 0}

    monkeypatch.setattr(runtime, "run_raw", lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "run_clean", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        runtime, "run_mart", lambda *args, **kwargs: calls.__setitem__("mart", calls["mart"] + 1)
    )
    monkeypatch.setattr(runtime, "run_raw_validation", lambda *args, **kwargs: _ok_summary())
    monkeypatch.setattr(runtime, "run_clean_validation", lambda *args, **kwargs: _failed_summary())
    monkeypatch.setattr(runtime, "run_mart_validation", lambda *args, **kwargs: _ok_summary())

    with pytest.raises(cmd_run.ValidationGateError):
        cmd_run.run(step="all", config=str(config_path))

    assert calls["mart"] == 0

    record = _read_run_record(tmp_path / "out")
    assert record["status"] == "FAILED"
    assert record["validations"]["clean"]["passed"] is False


def test_run_continues_after_failed_validation_when_fail_on_error_false(
    tmp_path: Path, monkeypatch
) -> None:
    config_path = tmp_path / "dataset.yml"
    _write_config(config_path, fail_on_error=False)

    calls = {"mart": 0}

    monkeypatch.setattr(runtime, "run_raw", lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "run_clean", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        runtime, "run_mart", lambda *args, **kwargs: calls.__setitem__("mart", calls["mart"] + 1)
    )
    monkeypatch.setattr(runtime, "run_raw_validation", lambda *args, **kwargs: _ok_summary())
    monkeypatch.setattr(runtime, "run_clean_validation", lambda *args, **kwargs: _failed_summary())
    monkeypatch.setattr(runtime, "run_mart_validation", lambda *args, **kwargs: _ok_summary())

    cmd_run.run(step="all", config=str(config_path))

    assert calls["mart"] == 1

    record = _read_run_record(tmp_path / "out")
    assert record["status"] == "SUCCESS_WITH_WARNINGS"
    assert record["validations"]["clean"]["passed"] is False


def test_run_skips_layer_on_execution_failure_when_fail_on_error_false(
    tmp_path: Path, monkeypatch
) -> None:
    """Con fail_on_error: false, un layer che fallisce (source irraggiungibile)
    viene skippato, non blocca la pipeline."""
    config_path = tmp_path / "dataset.yml"
    _write_config(config_path, fail_on_error=False)

    calls = {"raw": 0, "clean": 0, "mart": 0}

    def _failing_raw(*args, **kwargs):
        calls["raw"] += 1
        raise RuntimeError("simulated source unreachable")

    monkeypatch.setattr(runtime, "run_raw", _failing_raw)
    monkeypatch.setattr(
        runtime, "run_clean", lambda *args, **kwargs: calls.__setitem__("clean", calls["clean"] + 1)
    )
    monkeypatch.setattr(
        runtime, "run_mart", lambda *args, **kwargs: calls.__setitem__("mart", calls["mart"] + 1)
    )
    monkeypatch.setattr(runtime, "run_raw_validation", lambda *args, **kwargs: _failed_summary())
    monkeypatch.setattr(runtime, "run_clean_validation", lambda *args, **kwargs: _failed_summary())
    monkeypatch.setattr(runtime, "run_mart_validation", lambda *args, **kwargs: _failed_summary())

    # Non deve lanciare eccezione — skip del layer invece di crash
    cmd_run.run(step="all", config=str(config_path))

    assert calls["raw"] == 1  # RAW è stato chiamato (e fallito)
    assert calls["clean"] == 0  # CLEAN NON viene chiamato (RAW fallito)
    assert calls["mart"] == 0  # MART NON viene chiamato (RAW fallito)

    record = _read_run_record(tmp_path / "out")
    assert record["layers"]["raw"]["status"] == "FAILED"
    assert record["status"] == "SUCCESS_WITH_WARNINGS"  # non SUCCESS falso


def test_run_skips_mart_after_clean_failure_when_fail_on_error_false(
    tmp_path: Path, monkeypatch
) -> None:
    """Con fail_on_error: false, CLEAN fallito skippa MART (nessun output stale)."""
    config_path = tmp_path / "dataset.yml"
    _write_config(config_path, fail_on_error=False)

    calls = {"raw": 0, "clean": 0, "mart": 0}

    def _failing_clean(*args, **kwargs):
        calls["clean"] += 1
        raise RuntimeError("simulated clean failure")

    monkeypatch.setattr(
        runtime, "run_raw", lambda *args, **kwargs: calls.__setitem__("raw", calls["raw"] + 1)
    )
    monkeypatch.setattr(runtime, "run_clean", _failing_clean)
    monkeypatch.setattr(
        runtime, "run_mart", lambda *args, **kwargs: calls.__setitem__("mart", calls["mart"] + 1)
    )
    monkeypatch.setattr(runtime, "run_raw_validation", lambda *args, **kwargs: _ok_summary())
    monkeypatch.setattr(runtime, "run_clean_validation", lambda *args, **kwargs: _failed_summary())
    monkeypatch.setattr(runtime, "run_mart_validation", lambda *args, **kwargs: _ok_summary())

    cmd_run.run(step="all", config=str(config_path))

    assert calls["raw"] == 1  # RAW ok
    assert calls["clean"] == 1  # CLEAN chiamato (e fallito)
    assert calls["mart"] == 0  # MART NON chiamato (CLEAN fallito)

    record = _read_run_record(tmp_path / "out")
    assert record["layers"]["clean"]["status"] == "FAILED"
    assert record["status"] == "SUCCESS_WITH_WARNINGS"


def _write_config_with_min_rows(path: Path, *, min_rows: int) -> None:
    """Config con min_rows per clean e mart, pochi dati raw."""
    sql_dir = path.parent / "sql" / "mart"
    sql_dir.mkdir(parents=True, exist_ok=True)
    (path.parent / "sql" / "clean.sql").write_text(
        "select 42 as value, 'a' as label", encoding="utf-8"
    )
    (sql_dir / "mart_example.sql").write_text(
        "select * from clean_input where label = 'a'", encoding="utf-8"
    )
    path.write_text(
        "\n".join(
            [
                f'root: "{(path.parent / "out").as_posix()}"',
                "dataset:",
                '  name: "test_dataset"',
                "  years: [2022]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
                "clean:",
                '  sql: "sql/clean.sql"',
                "  validate:",
                f"    min_rows: {min_rows}",
                "mart:",
                "  tables:",
                '    - name: "mart_example"',
                '      sql: "sql/mart/mart_example.sql"',
                "  validate:",
                "    table_rules:",
                "      mart_example:",
                f"        min_rows: {min_rows}",
                "validation:",
                "  fail_on_error: false",
            ]
        ),
        encoding="utf-8",
    )


def _render_dummy_clean_dir(clean_dir: Path, rows: int = 5) -> None:
    """Crea parquet + metadata.json + raw profile per test di validazione."""
    # Clean parquet
    clean_dir.mkdir(parents=True, exist_ok=True)
    parquet = clean_dir / "test_dataset_2022_clean.parquet"
    from lab_connectors.duckdb import safe_connect

    with safe_connect() as con:
        con.execute(
            f"COPY (SELECT 42 as value, 'a' as label FROM range({rows})) TO '{parquet}' (FORMAT PARQUET)"
        )
    # metadata.json con output_profile per validate_promotion
    (clean_dir / "metadata.json").write_text(
        json.dumps(
            {
                "dataset": "test_dataset",
                "year": 2022,
                "outputs": ["test_dataset_2022_clean.parquet"],
                "output_profile": {
                    "row_count": rows,
                    "columns": [
                        {"name": "value", "type": "INTEGER"},
                        {"name": "label", "type": "VARCHAR"},
                    ],
                },
            }
        ),
        encoding="utf-8",
    )
    # Raw dir con CSV minimo per validate_promotion
    raw_dir = clean_dir.parent.parent.parent / "raw" / "test_dataset" / "2022"
    raw_dir.mkdir(parents=True, exist_ok=True)
    (raw_dir / "test_2022.csv").write_text("value,label\n42,a\n", encoding="utf-8")
    # Profilo raw per validate_promotion
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True, exist_ok=True)
    (profile_dir / "raw_profile.json").write_text(
        json.dumps({"row_count": rows, "columns_raw": ["value", "label"]}),
        encoding="utf-8",
    )


def _make_full_config(tmp_path: Path, root: str | None = None) -> tuple[Path, object]:
    """Crea un config completo per test (dataset + raw + clean + mart).

    Ritorna (config_path, cfg_object). Il cfg_object ha attributi
    .dataset, .root, .base_dir, .clean, .mart per run_clean_validation.
    """
    config_path = tmp_path / "dataset.yml"
    _write_config_with_min_rows(config_path, min_rows=1000)

    from toolkit.cli.cmd_run import load_cfg_and_logger

    cfg, _ = load_cfg_and_logger(str(config_path))
    return config_path, cfg


@pytest.mark.regression
def test_clean_validation_skips_min_rows_in_sample_mode(tmp_path: Path) -> None:
    """run_clean_validation con sample_mode=True ignora min_rows."""
    config_path, cfg = _make_full_config(tmp_path)

    clean_dir = config_path.parent / "out" / "data" / "clean" / "test_dataset" / "2022"
    _render_dummy_clean_dir(clean_dir, rows=5)

    import logging

    logger = logging.getLogger("test")

    # sample_mode=True -> min_rows ignorato, passa
    result = cmd_run.run_clean_validation(cfg, 2022, logger, sample_mode=True)
    assert result.get("passed") is True, f"Expected passed in sample mode, got: {result}"

    # sample_mode=False -> min_rows attivo, fallisce
    result = cmd_run.run_clean_validation(cfg, 2022, logger, sample_mode=False)
    assert result.get("passed") is False, f"Expected failed in normal mode, got: {result}"


@pytest.mark.regression
def test_mart_validation_skips_min_rows_in_sample_mode(tmp_path: Path) -> None:
    """run_mart_validation con sample_mode=True ignora table_rules.*.min_rows."""
    config_path, cfg = _make_full_config(tmp_path)

    # Mart dir con parquet e metadata
    mart_dir = config_path.parent / "out" / "data" / "mart" / "test_dataset" / "2022"
    mart_dir.mkdir(parents=True, exist_ok=True)
    from lab_connectors.duckdb import safe_connect

    with safe_connect() as con:
        con.execute(
            "COPY (SELECT 42 as value, 'a' as label FROM range(5)) TO '"
            + str(mart_dir / "mart_example.parquet")
            + "' (FORMAT PARQUET)"
        )
    (mart_dir / "metadata.json").write_text(
        '{"dataset": "test_dataset", "year": 2022, "outputs": ["mart_example.parquet"]}',
        encoding="utf-8",
    )

    import logging

    logger = logging.getLogger("test")

    # sample_mode=True -> min_rows ignorato, passa
    result = cmd_run.run_mart_validation(cfg, 2022, logger, sample_mode=True)
    assert result.get("passed") is True, f"Expected passed in sample mode, got: {result}"

    # sample_mode=False -> min_rows attivo, fallisce
    result = cmd_run.run_mart_validation(cfg, 2022, logger, sample_mode=False)
    assert result.get("passed") is False, f"Expected failed in normal mode, got: {result}"


@pytest.mark.regression
def test_execute_pipeline_validates_via_context_not_direct_calls(
    tmp_path: Path, monkeypatch
) -> None:
    """_execute_pipeline si fida del RunContext — le validazioni sono chiamate solo da run_year.

    Questo test conta quante volte vengono chiamate le funzioni di validazione.
    Con la vecchia doppia validazione, ogni funzione veniva chiamata 2 volte
    (una in run_year + una nel layer sopra). Con il fix, ogni funzione è chiamata
    1 sola volta (solo dentro run_year).
    """
    config_path = tmp_path / "dataset.yml"
    _write_config_with_min_rows(config_path, min_rows=1000)

    call_counts: dict[str, int] = {"raw": 0, "clean": 0, "mart": 0}

    def _counting_raw(*args, **kwargs):
        call_counts["raw"] += 1
        return _ok_summary()

    def _counting_clean(*args, **kwargs):
        call_counts["clean"] += 1
        return _ok_summary()

    def _counting_mart(*args, **kwargs):
        call_counts["mart"] += 1
        return _ok_summary()

    monkeypatch.setattr(runtime, "run_raw_validation", _counting_raw)
    monkeypatch.setattr(runtime, "run_clean_validation", _counting_clean)
    monkeypatch.setattr(runtime, "run_mart_validation", _counting_mart)

    monkeypatch.setattr(runtime, "run_raw", lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "run_clean", lambda *args, **kwargs: None)
    monkeypatch.setattr(runtime, "run_mart", lambda *args, **kwargs: None)

    # Mock config check per evitare che fallisca su config minimale
    monkeypatch.setattr(
        "toolkit.domain.preflight.run_config_check",
        lambda *args, **kwargs: {
            "ok": True,
            "errors": [],
            "warnings": [],
            "slug": "test",
        },
    )

    # _execute_pipeline chiama run_preflight all'inizio — mockiamo per evitare
    # che validate_config fallisca su config minimale del test
    monkeypatch.setattr(
        "toolkit.domain.preflight.run_preflight_loaded",
        lambda *args, **kwargs: {
            "config_check": {"ok": True, "errors": [], "warnings": [], "slug": "test"},
            "sources": [],
            "status": "passed",
        },
    )
    import toolkit.domain.readiness as _readiness_ops

    monkeypatch.setattr(
        _readiness_ops,
        "review_readiness",
        lambda *args, **kwargs: {
            "readiness": "ready",
            "check_count": 0,
            "ok_count": 0,
            "fail_count": 0,
        },
    )

    cmd_run._execute_pipeline(
        config=str(config_path),
        smoke=False,
        sample_rows=1000,
        sample_bytes=None,
        years=None,
        root=None,
        json_output=False,
        dry_run=False,
    )

    # Ogni validazione deve essere chiamata ESATTAMENTE 1 volta,
    # dalla _execute_layer() dentro run_year().
    # 0 = non chiamata affatto (run_year skipped), 2+ = doppia validazione
    for layer in ("raw", "clean", "mart"):
        assert call_counts[layer] == 1, (
            f"{layer}: chiamata {call_counts[layer]} volte "
            f"(atteso 1 — 0 = non eseguita, 2+ = doppia validazione reintrodotta)"
        )


@pytest.mark.regression
def test_readiness_computed_after_multi_year_mart(tmp_path: Path, monkeypatch) -> None:
    """La readiness per-anno va calcolata DOPO il mart multi-year (issue #550).

    Se calcolata dentro il loop per-anno, le tabelle con ``mart.tables[].years``
    non esistono ancora e readiness segnala mart_outputs_missing.
    """
    sql_dir = tmp_path / "sql" / "mart"
    sql_dir.mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql" / "clean.sql").write_text("select 1 as value", encoding="utf-8")
    (sql_dir / "mart_multi.sql").write_text("select * from clean_input", encoding="utf-8")
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(tmp_path / "out").as_posix()}"',
                "dataset:",
                '  name: "test_dataset"',
                "  years: [2022, 2023]",
                "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}",
                "clean:",
                '  sql: "sql/clean.sql"',
                "mart:",
                "  tables:",
                '    - name: "mart_multi"',
                '      sql: "sql/mart/mart_multi.sql"',
                "      years: [2022, 2023]",
            ]
        ),
        encoding="utf-8",
    )

    events: list[str] = []

    class _Ctx:
        validations = {layer: {"passed": True} for layer in ("raw", "clean", "mart")}

    def _fake_run_year(cfg, year, **kwargs):
        events.append(f"run_year:{year}")
        return _Ctx()

    def _fake_multi_year(*args, **kwargs):
        events.append("multi_year_mart")

    monkeypatch.setattr(runtime, "run_year", _fake_run_year)
    monkeypatch.setattr(runtime, "maybe_run_multi_year_mart", _fake_multi_year)
    monkeypatch.setattr(
        "toolkit.domain.preflight.run_config_check",
        lambda *args, **kwargs: {"ok": True, "errors": [], "warnings": [], "slug": "test"},
    )
    monkeypatch.setattr(
        "toolkit.domain.preflight.run_preflight_loaded",
        lambda *args, **kwargs: {
            "config_check": {"ok": True, "errors": [], "warnings": [], "slug": "test"},
            "sources": [],
            "status": "passed",
        },
    )
    import toolkit.domain.readiness as _readiness_ops

    def _fake_readiness(config, year=None, **kwargs):
        events.append(f"readiness:{year}")
        return {"readiness": "ready", "check_count": 8, "ok_count": 8, "fail_count": 0}

    monkeypatch.setattr(_readiness_ops, "review_readiness", _fake_readiness)

    results = cmd_run._run_pipeline(
        str(config_path),
        None,
        step="all",
        smoke=False,
        sample_rows=None,
        sample_bytes=None,
        root=None,
        dry_run=False,
        refresh_support=False,
    )

    assert results["multi_year_mart"] == "ok"
    mart_idx = events.index("multi_year_mart")
    readiness_idx = [i for i, e in enumerate(events) if e.startswith("readiness:")]
    assert readiness_idx, f"readiness mai calcolata: {events}"
    assert all(i > mart_idx for i in readiness_idx), (
        f"readiness calcolata prima del mart multi-year: {events}"
    )
    for year in ("2022", "2023"):
        assert results["steps"][year]["readiness"] == "ready"
        assert results["steps"][year]["checks_ok"] == 8
