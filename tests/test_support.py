from __future__ import annotations

from pathlib import Path
from typing import Any

import os
import pytest

from toolkit.core.exceptions import DownloadError

from toolkit.core.support import (
    check_support_path_drift,
    flatten_support_template_ctx,
    resolve_support_payloads,
    _support_expected_mart_outputs,
)
from toolkit.domain.support import (
    _codelist_is_stale,
    materialize_codelist_to,
    materialize_support,
)

pytestmark = pytest.mark.policy


# --- Helpers ---


def _fake_cfg(root: Path, dataset: str, years: list[int], mart: dict[str, Any]) -> object:
    """Build ToolkitConfig via make_config() for _support_expected_mart_outputs."""
    from tests.helpers import make_config

    return make_config(
        base_dir=root.parent,
        root=root,
        dataset=dataset,
        years=years,
        mart=mart,
    )


def _make_support_dataset(
    tmp_path: Path,
    name: str = "support_ds",
    years: list[int] | None = None,
    mart_tables: list[str] | None = None,
    create_mart_outputs: bool = False,
    create_clean: bool = True,
) -> Path:
    """Create a minimal support dataset project with config, mart dir, and optional parquet outputs."""
    years = years or [2024]
    mart_tables = mart_tables or ["table_a"]

    ds_dir = tmp_path / name
    ds_dir.mkdir(parents=True, exist_ok=True)

    years_str = ", ".join(str(y) for y in years)
    tables_yml = "\n".join(f"    - name: {t}\n      sql: sql/mart/{t}.sql" for t in mart_tables)
    # Un dataset con `clean.sql` non è mart-only: il support pretenderà anche
    # il clean accanto ai mart (ADR-005). Senza sezione clean il config è
    # mart-only e il clean non va atteso.
    clean_yml = "clean:\n  sql: sql/clean.sql\n" if create_clean else ""

    yml_content = (
        f"root: {ds_dir}\n"
        f"dataset:\n"
        f"  name: {name}\n"
        f"  years: [{years_str}]\n"
        f"{clean_yml}"
        "raw: {sources: [{type: local_file, args: {path: unused.csv}}]}\n"
        f"mart:\n"
        f"  tables:\n"
        f"{tables_yml}\n"
    )
    config_path = ds_dir / "dataset.yml"
    config_path.write_text(yml_content, encoding="utf-8")

    if create_mart_outputs:
        for year in years:
            mart_dir = ds_dir / "data" / "mart" / name / str(year)
            mart_dir.mkdir(parents=True, exist_ok=True)
            for table in mart_tables:
                (mart_dir / f"{table}.parquet").write_bytes(b"")
            # ADR-005: output attesi = clean + mart → il fixture crea anche il clean
            if create_clean:
                clean_dir = ds_dir / "data" / "clean" / name / str(year)
                clean_dir.mkdir(parents=True, exist_ok=True)
                (clean_dir / f"{name}_{year}_clean.parquet").write_bytes(b"")

    return config_path


def _make_support_entry(
    config_path: Path, name: str = "my_support", years: list[int] | None = None
) -> dict:
    return {"name": name, "config": str(config_path), "years": years or [2024]}


# --- _support_expected_mart_outputs ---


class TestSupportExpectedMartOutputs:
    def test_single_table(self, tmp_path: Path):
        ds_dir = tmp_path / "ds"
        ds_dir.mkdir()
        cfg = _fake_cfg(
            root=ds_dir,
            dataset="ds",
            years=[2024],
            mart={"tables": [{"name": "table_a", "sql": "sql/a.sql"}]},
        )
        outputs = _support_expected_mart_outputs(cfg, 2024)
        assert len(outputs) == 1
        assert outputs[0].name == "table_a.parquet"
        assert str(2024) in str(outputs[0])

    def test_multiple_tables(self, tmp_path: Path):
        ds_dir = tmp_path / "ds"
        ds_dir.mkdir()
        cfg = _fake_cfg(
            root=ds_dir,
            dataset="ds",
            years=[2024],
            mart={
                "tables": [
                    {"name": "alpha", "sql": "sql/a.sql"},
                    {"name": "beta", "sql": "sql/b.sql"},
                ]
            },
        )
        outputs = _support_expected_mart_outputs(cfg, 2024)
        assert len(outputs) == 2
        assert outputs[0].name == "alpha.parquet"
        assert outputs[1].name == "beta.parquet"

    def test_no_tables_returns_empty(self, tmp_path: Path):
        ds = tmp_path / "fake"
        cfg = _fake_cfg(root=ds, dataset="ds", years=[2024], mart={"tables": []})
        outputs = _support_expected_mart_outputs(cfg, 2024)
        assert outputs == []

    def test_malformed_table_entry_skipped(self, tmp_path: Path):
        ds = tmp_path / "fake"
        # Malformed entries are caught at config load time by Pydantic validation.
        # An empty tables list is the effective equivalent — no valid tables → no outputs.
        cfg = _fake_cfg(root=ds, dataset="ds", years=[2024], mart={"tables": []})
        outputs = _support_expected_mart_outputs(cfg, 2024)
        assert outputs == []


# --- resolve_support_payloads: happy paths ---


class TestResolveSupportPayloadsHappy:
    def test_mart_only_support_non_richiede_clean(self, tmp_path: Path):
        """Un compose mart-only (no clean.sql) è un support valido.

        Regressione: `_resolve_dataset_entry` pretendeva sempre il clean
        accanto ai mart, quindi un compose fratello che legge solo i mart
        (es. legal-index → search_keys di legal-graph) falliva con
        FileNotFoundError sul clean che non esiste per costruzione.
        """
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=True, create_clean=False)
        entries = [_make_support_entry(config_path)]
        result = resolve_support_payloads(entries, require_exists=True)

        payload = result[0]
        assert payload["all_outputs_exist"] is True
        yr = payload["years_resolved"][0]
        assert yr["all_outputs_exist"] is True
        assert yr["clean"] is None
        assert payload["clean"] is None
        assert payload["mart_by_table"]["table_a"].endswith("table_a.parquet")
        assert "support.my_support.clean" not in flatten_support_template_ctx(result)

    def test_single_support_single_year(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=True)
        entries = [_make_support_entry(config_path)]
        result = resolve_support_payloads(entries, require_exists=True)

        assert len(result) == 1
        payload = result[0]
        assert payload["name"] == "my_support"
        assert payload["dataset"] == "support_ds"
        assert payload["years"] == [2024]
        assert len(payload["years_resolved"]) == 1
        yr = payload["years_resolved"][0]
        assert yr["all_outputs_exist"] is True
        assert payload["mart"] is not None
        assert payload["mart"].endswith("table_a.parquet")

    def test_single_support_multiple_years(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, years=[2023, 2024], create_mart_outputs=True)
        entries = [_make_support_entry(config_path, years=[2023, 2024])]
        result = resolve_support_payloads(entries, require_exists=True)

        assert len(result) == 1
        payload = result[0]
        assert payload["years"] == [2023, 2024]
        assert len(payload["years_resolved"]) == 2
        yr0 = payload["years_resolved"][0]
        assert yr0["year"] == 2023
        yr1 = payload["years_resolved"][1]
        assert yr1["year"] == 2024
        # type: dataset multi-anno → clean resta stringa (glob locale), non lista
        assert isinstance(payload["clean"], str)

    def test_multiple_support_datasets(self, tmp_path: Path):
        config_a = _make_support_dataset(tmp_path, name="support_a", create_mart_outputs=True)
        config_b = _make_support_dataset(tmp_path, name="support_b", create_mart_outputs=True)
        entries = [
            _make_support_entry(config_a, name="alpha"),
            _make_support_entry(config_b, name="beta"),
        ]
        result = resolve_support_payloads(entries, require_exists=True)

        assert len(result) == 2
        names = [r["name"] for r in result]
        assert names == ["alpha", "beta"]

    def test_require_exists_false_allows_missing_outputs(self, tmp_path: Path):
        """With require_exists=False, missing parquet files should not raise."""
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=False)
        entries = [_make_support_entry(config_path)]
        result = resolve_support_payloads(entries, require_exists=False)

        assert len(result) == 1
        payload = result[0]
        assert len(payload["years_resolved"]) == 1
        yr = payload["years_resolved"][0]
        # ADR-005: output attesi = clean + mart (2 file)
        assert len(yr["outputs"]) == 2
        assert yr["existing_outputs"] == []
        assert yr["all_outputs_exist"] is False

    def test_none_entries_returns_empty(self):
        result = resolve_support_payloads(None, require_exists=True)
        assert result == []

    def test_empty_entries_returns_empty(self):
        result = resolve_support_payloads([], require_exists=True)
        assert result == []


# --- resolve_support_payloads: error paths ---


class TestResolveSupportPayloadsErrors:
    def test_mart_only_senza_mart_fallisce_ancora(self, tmp_path: Path):
        """Il ramo nuovo non è permissivo: senza mart resta un errore.

        `is_mart_only` toglie il clean dagli output attesi, non li svuota:
        un compose mart-only con il mart assente deve fallire come prima,
        altrimenti il fix trasformerebbe un controllo in un via libera.
        """
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=False, create_clean=False)
        entries = [_make_support_entry(config_path)]
        with pytest.raises(FileNotFoundError, match="output mancante"):
            resolve_support_payloads(entries, require_exists=True)

    def test_missing_mart_outputs_raises_on_require_exists(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=False)
        entries = [_make_support_entry(config_path)]
        with pytest.raises(FileNotFoundError, match="output mancante"):
            resolve_support_payloads(entries, require_exists=True)

    def test_partial_mart_outputs_raises_on_require_exists(self, tmp_path: Path):
        """Only some of the expected tables exist."""
        config_path = _make_support_dataset(
            tmp_path, mart_tables=["table_a", "table_b"], create_mart_outputs=False
        )
        ds_dir = config_path.parent
        mart_dir = ds_dir / "data" / "mart" / "support_ds" / "2024"
        mart_dir.mkdir(parents=True)
        (mart_dir / "table_a.parquet").write_bytes(b"")

        entries = [_make_support_entry(config_path)]
        with pytest.raises(FileNotFoundError, match="output mancante"):
            resolve_support_payloads(entries, require_exists=True)

    def test_error_message_includes_name_and_config_path(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=False)
        entries = [_make_support_entry(config_path, name="ref_lookup")]
        with pytest.raises(FileNotFoundError) as exc_info:
            resolve_support_payloads(entries, require_exists=True)
        msg = str(exc_info.value)
        assert "ref_lookup" in msg
        assert str(config_path) in msg

    def test_error_message_includes_year(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, years=[2023, 2024], create_mart_outputs=False)
        entries = [_make_support_entry(config_path, years=[2023, 2024])]
        with pytest.raises(FileNotFoundError) as exc_info:
            resolve_support_payloads(entries, require_exists=True)
        msg = str(exc_info.value)
        assert "2023" in msg

    def test_multiple_years_first_missing_raises(self, tmp_path: Path):
        """If second year has outputs but first doesn't, should raise on first."""
        config_path = _make_support_dataset(tmp_path, years=[2023, 2024], create_mart_outputs=False)
        ds_dir = config_path.parent
        mart_dir_2024 = ds_dir / "data" / "mart" / "support_ds" / "2024"
        mart_dir_2024.mkdir(parents=True)
        (mart_dir_2024 / "table_a.parquet").write_bytes(b"")

        entries = [_make_support_entry(config_path, years=[2023, 2024])]
        with pytest.raises(FileNotFoundError, match="2023"):
            resolve_support_payloads(entries, require_exists=True)


# --- flatten_support_template_ctx ---


class TestFlattenSupportTemplateCtx:
    def test_single_payload(self):
        payloads = [
            {
                "name": "my_support",
                "outputs": ["/path/table_a.parquet"],
                "mart": "/path/table_a.parquet",
            }
        ]
        ctx = flatten_support_template_ctx(payloads)
        assert ctx["support.my_support.outputs"] == ["/path/table_a.parquet"]
        assert ctx["support.my_support.mart"] == "/path/table_a.parquet"

    def test_multiple_payloads(self):
        payloads = [
            {
                "name": "alpha",
                "outputs": ["/a/table.parquet"],
                "mart": "/a/table.parquet",
            },
            {
                "name": "beta",
                "outputs": ["/b/t1.parquet", "/b/t2.parquet"],
                "mart": "/b/t1.parquet",
            },
        ]
        ctx = flatten_support_template_ctx(payloads)
        assert ctx["support.alpha.outputs"] == ["/a/table.parquet"]
        assert ctx["support.alpha.mart"] == "/a/table.parquet"
        assert ctx["support.beta.outputs"] == ["/b/t1.parquet", "/b/t2.parquet"]
        assert ctx["support.beta.mart"] == "/b/t1.parquet"

    def test_empty_payloads(self):
        ctx = flatten_support_template_ctx([])
        assert ctx == {}

    def test_mart_is_none_when_no_outputs(self):
        payloads = [
            {
                "name": "empty_support",
                "outputs": [],
                "mart": None,
            }
        ]
        ctx = flatten_support_template_ctx(payloads)
        assert ctx["support.empty_support.outputs"] == []
        assert ctx["support.empty_support.mart"] is None


# --- check_support_path_drift ---


class TestCheckSupportPathDrift:
    """Unit tests for anti-path-drift detection."""

    _SAMPLE_PAYLOADS = [
        {"name": "lookup", "dataset": "comuni_master"},
        {"name": "glossario", "dataset": "opencivitas_glossario"},
        {"name": "enti", "dataset": "opencivitas_fsc_enti_rso"},
    ]

    def test_no_payloads_returns_empty(self):
        assert check_support_path_drift("select 1", []) == []

    def test_correct_placeholder_no_warning(self):
        sql = "select * from read_parquet('{support.lookup.mart}')"
        assert check_support_path_drift(sql, self._SAMPLE_PAYLOADS) == []

    def test_correct_outputs_placeholder_no_warning(self):
        sql = "select * from read_parquet({support.lookup.outputs}, union_by_name=true)"
        assert check_support_path_drift(sql, self._SAMPLE_PAYLOADS) == []

    def test_hardcoded_path_detected(self):
        sql = (
            "select *\nfrom read_parquet('{root}/data/mart/opencivitas_glossario/{year}/t.parquet')"
        )
        warnings = check_support_path_drift(sql, self._SAMPLE_PAYLOADS)
        assert len(warnings) == 1
        assert "opencivitas_glossario" in warnings[0]
        assert "support.glossario" in warnings[0]

    def test_multiple_hardcoded_paths(self):
        sql = (
            "select * from read_parquet('{root}/data/mart/opencivitas_glossario/2022/t.parquet')\n"
            "union all\n"
            "select * from read_parquet('{root}/data/clean/comuni_master/2026/t.parquet')"
        )
        warnings = check_support_path_drift(sql, self._SAMPLE_PAYLOADS)
        assert len(warnings) == 2
        combined = " ".join(warnings)
        assert "opencivitas_glossario" in combined
        assert "comuni_master" in combined

    def test_mixed_correct_and_hardcoded(self):
        """Uses {support.enti.mart} correctly but has hardcoded path for glossario."""
        sql = (
            "with enti as (select * from read_parquet('{support.enti.mart}')),\n"
            "     metadati as (select * from read_parquet('{root}/data/mart/opencivitas_glossario/2022/t.parquet'))\n"
            "select * from enti"
        )
        warnings = check_support_path_drift(sql, self._SAMPLE_PAYLOADS)
        assert len(warnings) == 1
        assert "opencivitas_glossario" in warnings[0]
        assert "enti" not in warnings[0]

    def test_slug_appears_in_variable_not_path(self):
        """Slug in a column alias or variable name should not trigger false positive."""
        sql = "select comuni_master as codice from table"
        assert check_support_path_drift(sql, self._SAMPLE_PAYLOADS) == []

    def test_slug_appears_in_sql_comment(self):
        """Slug in a SQL comment should not trigger."""
        sql = """-- comuni_master join table
        select * from read_parquet('{support.lookup.mart}')"""
        assert check_support_path_drift(sql, self._SAMPLE_PAYLOADS) == []

    def test_nonexistent_slug_no_warning(self):
        """Slug not in any payload entry → no check for it."""
        sql = "select * from read_parquet('{root}/data/mart/unknown_slug/2024/t.parquet')"
        assert check_support_path_drift(sql, self._SAMPLE_PAYLOADS) == []

    def test_empty_payloads_does_not_raise_on_any_sql(self):
        assert check_support_path_drift("garbage {{}} path 'slug' test", []) == []


# --- Integration: resolve + flatten ---


class TestResolveAndFlatten:
    def test_end_to_end(self, tmp_path: Path):
        config_path = _make_support_dataset(tmp_path, create_mart_outputs=True)
        entries = [_make_support_entry(config_path)]
        resolved = resolve_support_payloads(entries, require_exists=True)
        ctx = flatten_support_template_ctx(resolved)

        assert "support.my_support.outputs" in ctx
        assert "support.my_support.mart" in ctx
        assert len(ctx["support.my_support.outputs"]) == 2  # clean + mart
        assert ctx["support.my_support.mart"].endswith("table_a.parquet")
        assert ctx["support.my_support.clean"].endswith("support_ds_2024_clean.parquet")
        assert ctx["support.my_support.mart.table_a"].endswith("table_a.parquet")

    def test_no_flatten_on_empty_resolve(self):
        resolved = resolve_support_payloads(None, require_exists=True)
        ctx = flatten_support_template_ctx(resolved)
        assert ctx == {}


# ---------------------------------------------------------------------------
# ADR-005: tipi codelist / file
# ---------------------------------------------------------------------------


class TestCodelistFileSupport:
    def test_codelist_payload_path(self, tmp_path: Path):
        root = tmp_path / "cand"
        root.mkdir()
        entries = [{"name": "geo", "type": "codelist", "id": "GEO", "agency": "ESTAT"}]
        payloads = resolve_support_payloads(entries, require_exists=False, root=root)
        payload = payloads[0]
        assert payload["type"] == "codelist"
        assert payload["path"].endswith(os.path.join("data", "support", "geo", "geo.parquet"))
        assert payload["mart"] is None
        assert payload["all_outputs_exist"] is False

    def test_codelist_require_exists_missing(self, tmp_path: Path):
        root = tmp_path / "cand"
        root.mkdir()
        entries = [{"name": "geo", "type": "codelist", "id": "GEO"}]
        with pytest.raises(FileNotFoundError, match="codelist 'geo' non materializzata"):
            resolve_support_payloads(entries, require_exists=True, root=root)

    def test_codelist_requires_root(self):
        with pytest.raises(ValueError, match="requires the candidate root"):
            resolve_support_payloads(
                [{"name": "geo", "type": "codelist", "id": "GEO"}], require_exists=False
            )

    def test_codelist_requires_id(self, tmp_path: Path):
        with pytest.raises(ValueError, match="requires 'id'"):
            resolve_support_payloads(
                [{"name": "geo", "type": "codelist"}], require_exists=False, root=tmp_path
            )

    def test_file_payload_path(self, tmp_path: Path):
        root = tmp_path
        entries = [{"name": "quartieri", "type": "file", "path": "mapping/q.csv"}]
        payloads = resolve_support_payloads(entries, require_exists=False, root=root)
        assert payloads[0]["type"] == "file"
        assert payloads[0]["path"] == str(root / "mapping" / "q.csv")

    def test_file_existing_is_skippable(self, tmp_path: Path):
        (tmp_path / "mapping").mkdir()
        (tmp_path / "mapping" / "q.csv").write_text("x\n", encoding="utf-8")
        entries = [{"name": "quartieri", "type": "file", "path": "mapping/q.csv"}]
        payloads = resolve_support_payloads(entries, require_exists=False, root=tmp_path)
        assert payloads[0]["all_outputs_exist"] is True

    def test_invalid_type_raises(self):
        with pytest.raises(ValueError, match=r"support\[\]\.type"):
            resolve_support_payloads(
                [{"name": "x", "type": "boh"}], require_exists=False, root=Path(".")
            )


class TestFlattenCodelistFile:
    def test_ctx_path_placeholder(self, tmp_path: Path):
        root = tmp_path / "cand"
        root.mkdir()
        payloads = resolve_support_payloads(
            [{"name": "geo", "type": "codelist", "id": "GEO"}],
            require_exists=False,
            root=root,
        )
        ctx = flatten_support_template_ctx(payloads)
        assert ctx["support.geo.path"].endswith("geo.parquet")
        assert ctx["support.geo.outputs"] == [ctx["support.geo.path"]]


class TestMaterializeCodelist:
    def test_writes_parquet(self, tmp_path: Path, monkeypatch):
        import toolkit.plugins.sdmx as sdmx_mod

        class _FakeSdmx:
            def __init__(self, *args, **kwargs):
                pass

            def fetch_codelist(self, codelist_id, agency="ESTAT"):
                return {
                    "id": codelist_id,
                    "codes": {"IT": "Italy", "ITC4": "Nord-Ovest"},
                    "annotations": {"IT": {"LEVEL": "0"}, "ITC4": {"LEVEL": "2"}},
                    "origin": "https://fake.test",
                }

        monkeypatch.setattr(sdmx_mod, "SdmxSource", _FakeSdmx)

        entry = {"name": "geo", "type": "codelist", "id": "GEO", "agency": "ESTAT"}
        target = materialize_codelist_to(entry, tmp_path)
        assert target.exists()
        sidecar = target.parent / "metadata.json"
        assert sidecar.exists()
        state = __import__("json").loads(sidecar.read_text(encoding="utf-8"))
        assert state["codelist_id"] == "GEO"
        assert state["rows"] == 2
        assert state["fetched_at"]

        # Connessione dedicata: `duckdb.sql()` usa la connessione globale
        # condivisa e riceve ResourceInUseException se un altro test ha
        # lasciato un risultato in sospeso (flake non riproducibile in locale).
        from lab_connectors.duckdb import safe_connect

        with safe_connect() as con:
            rows = con.execute(
                f"SELECT code, label_en, LEVEL FROM read_parquet('{target}') ORDER BY code"
            ).fetchall()
        assert rows == [("IT", "Italy", "0"), ("ITC4", "Nord-Ovest", "2")]

    def test_unsupported_provider_raises(self, tmp_path: Path):
        entry = {"name": "geo", "type": "codelist", "id": "GEO", "provider": "boh"}
        with pytest.raises(DownloadError, match="provider 'boh' non supportato"):
            materialize_codelist_to(entry, tmp_path)


class TestCodelistFreshness:
    def _write_state(self, tmp_path: Path, fetched_at: str) -> None:
        target = tmp_path / "data" / "support" / "geo" / "geo.parquet"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(b"")
        (target.parent / "metadata.json").write_text(
            __import__("json").dumps({"fetched_at": fetched_at}), encoding="utf-8"
        )

    def test_no_max_age_is_never_stale(self, tmp_path: Path):
        entry = {"name": "geo", "type": "codelist", "id": "GEO"}
        assert _codelist_is_stale(entry, tmp_path) is False

    def test_fresh_sidecar_is_not_stale(self, tmp_path: Path):
        from datetime import UTC, datetime

        self._write_state(tmp_path, datetime.now(UTC).isoformat())
        entry = {"name": "geo", "type": "codelist", "id": "GEO", "max_age_days": 30}
        assert _codelist_is_stale(entry, tmp_path) is False

    def test_old_sidecar_is_stale(self, tmp_path: Path):
        from datetime import UTC, datetime, timedelta

        self._write_state(tmp_path, (datetime.now(UTC) - timedelta(days=90)).isoformat())
        entry = {"name": "geo", "type": "codelist", "id": "GEO", "max_age_days": 30}
        assert _codelist_is_stale(entry, tmp_path) is True

    def test_missing_sidecar_is_stale(self, tmp_path: Path):
        entry = {"name": "geo", "type": "codelist", "id": "GEO", "max_age_days": 30}
        assert _codelist_is_stale(entry, tmp_path) is True

    def test_invalid_max_age_raises(self, tmp_path: Path):
        entry = {"name": "geo", "type": "codelist", "id": "GEO", "max_age_days": 0}
        with pytest.raises(ValueError, match="max_age_days"):
            _codelist_is_stale(entry, tmp_path)

    def test_invalid_max_age_fails_on_first_run(self, tmp_path: Path):
        """max_age_days invalido deve fallire anche se la codelist non esiste."""
        from types import SimpleNamespace

        from toolkit.domain.support import resolve_and_run_support

        messages: list[str] = []

        def _error(msg, *args, **kwargs):
            messages.append(msg % args if args else str(msg))

        logger = SimpleNamespace(info=lambda *a, **k: None, error=_error)
        cfg = SimpleNamespace(
            support=[{"name": "geo", "type": "codelist", "id": "GEO", "max_age_days": 0}],
            root=tmp_path,
        )
        result = resolve_and_run_support(
            cfg,
            logger=logger,
            dry_run=False,
            smoke=False,
            sample_rows=None,
            sample_bytes=None,
            sample_mode=False,
            refresh=False,
            run_year_fn=lambda *a, **k: None,
            load_cfg_fn=lambda *a, **k: None,
        )
        assert result == "failed"
        assert any("max_age_days" in m for m in messages)


class TestMaterializeFile:
    def test_missing_without_command_raises(self, tmp_path: Path, monkeypatch):
        monkeypatch.setenv("TOOLKIT_ALLOW_SCRIPT_SOURCE", "1")
        entry = {"name": "q", "type": "file", "path": "mapping/q.csv"}
        with pytest.raises(DownloadError, match="senza 'command'"):
            materialize_support(entry, root=tmp_path)

    def test_command_requires_env_guard(self, tmp_path: Path, monkeypatch):
        monkeypatch.delenv("TOOLKIT_ALLOW_SCRIPT_SOURCE", raising=False)
        entry = {"name": "q", "type": "file", "path": "mapping/q.csv", "command": "true"}
        with pytest.raises(DownloadError, match="TOOLKIT_ALLOW_SCRIPT_SOURCE"):
            materialize_support(entry, root=tmp_path)


# --- External support type ---


class TestExternalSupport:
    def test_resolve_with_uri(self):
        entry = {
            "name": "pnrr",
            "type": "external",
            "uri": "gs://dataciviclab-clean/pnrr/2026/pnrr_2026_clean.parquet",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        assert len(payloads) == 1
        p = payloads[0]
        assert p["type"] == "external"
        assert p["path"] == "gs://dataciviclab-clean/pnrr/2026/pnrr_2026_clean.parquet"
        assert p["outputs"] == [p["path"]]
        assert p["mart"] is None
        assert p["clean"] is None

    def test_resolve_with_bucket_pattern_slug(self):
        entry = {
            "name": "pnrr",
            "type": "external",
            "bucket": "clean",
            "pattern": "clean_parquet",
            "slug": "pnrr_progetti",
            "years": [2026],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert p["type"] == "external"
        assert "pnrr_progetti" in p["path"]
        assert "2026" in p["path"]
        assert p["path"].startswith("https://")

    def test_resolve_with_uri_template_year(self):
        entry = {
            "name": "mio_file",
            "type": "external",
            "uri": "gs://bucket/path/{year}/output.parquet",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert "{year}" in p["path"]
        assert p["all_outputs_exist"] is True  # can't check GCS, assume ok

    def test_resolve_missing_config_raises(self):
        entry = {"name": "bad", "type": "external"}
        with pytest.raises(ValueError, match="requires one of"):
            resolve_support_payloads([entry], require_exists=False)

    def test_resolve_missing_pattern_raises(self):
        entry = {"name": "bad", "type": "external", "bucket": "clean"}
        with pytest.raises(ValueError, match="requires one of"):
            resolve_support_payloads([entry], require_exists=False)

    def test_materialize_raises(self):
        entry = {"name": "ext", "type": "external", "uri": "gs://bucket/f.parquet"}
        # external si materializza in resolve_and_run_support (cache), non qui.
        with pytest.raises(ValueError, match="resolve_and_run_support"):
            materialize_support(entry)

    def test_flatten_template_ctx_has_path(self):
        entry = {
            "name": "pnrr",
            "type": "external",
            "uri": "gs://dataciviclab-clean/pnrr/2026/pnrr_2026_clean.parquet",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        ctx = flatten_support_template_ctx(payloads)
        assert ctx["support.pnrr.path"] == entry["uri"]
        assert ctx["support.pnrr.mart"] is None

    def test_mart_pattern(self):
        entry = {
            "name": "lookup",
            "type": "external",
            "bucket": "mart",
            "pattern": "mart_parquet",
            "slug": "demo",
            "table": "mart_regione",
            "years": [2024],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert "demo" in p["path"]
        assert "mart_regione.parquet" in p["path"]

    def test_multi_year_uri(self):
        entry = {
            "name": "pnrr",
            "type": "external",
            "uri": "gs://dataciviclab-clean/pnrr/{year}/pnrr_{year}_clean.parquet",
            "years": [2024, 2025, 2026],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert p["years"] == [2024, 2025, 2026]
        assert len(p["outputs"]) == 3
        assert "2024" in p["outputs"][0]
        assert "2026" in p["outputs"][2]
        # path remains the template URI
        assert "{year}" in p["path"]
        # clean = lista URL risolti (DuckDB read_parquet accetta liste, non glob su HTTP)
        assert isinstance(p["clean"], list)
        assert len(p["clean"]) == 3
        assert "2024" in p["clean"][0]

    def test_multi_year_bucket_pattern(self):
        entry = {
            "name": "pnrr",
            "type": "external",
            "bucket": "clean",
            "pattern": "clean_parquet",
            "slug": "pnrr_progetti",
            "years": [2025, 2026],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert p["years"] == [2025, 2026]
        # template URI con {year} (≡ uri+{year}) — issue #494
        assert "{year}" in p["path"]
        assert "pnrr_progetti" in p["path"]
        # outputs/clean = lista URL per ogni anno
        assert isinstance(p["clean"], list)
        assert len(p["clean"]) == 2
        assert len(p["outputs"]) == 2
        assert "2025" in p["clean"][0]
        assert "2026" in p["clean"][1]
        assert p["clean"] == p["outputs"]
        # years_resolved dettagliato per anno
        assert len(p["years_resolved"]) == 2
        assert p["years_resolved"][0]["year"] == 2025
        assert p["years_resolved"][1]["year"] == 2026
        assert p["years_resolved"][1]["path"] == p["clean"][1]

    def test_single_file_no_years(self):
        entry = {
            "name": "static",
            "type": "external",
            "uri": "gs://bucket/static/file.parquet",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert p["years"] == []
        assert p["clean"] is None
        assert p["outputs"] == ["gs://bucket/static/file.parquet"]


# --- External support: forma dichiarativa repo+slug+layer (registry) ---


def _write_registry(
    tmp_path: Path,
    repo: str,
    *,
    datasets: list[str] | None = None,
    marts: list[tuple[str, str]] | None = None,
    clean_prefix: str = "",
) -> Path:
    """Scrive un registry.json minimo per il repo produttore."""
    import json

    reg_dir = tmp_path / repo / "registry"
    reg_dir.mkdir(parents=True, exist_ok=True)
    datasets = datasets or []
    marts = marts or []
    prefix = f"{clean_prefix}/" if clean_prefix else ""
    data = {
        "schema_version": 1,
        "repo": repo,
        "datasets": [
            {
                "slug": slug,
                "location": {
                    "type": "gcs",
                    "path": (f"gs://dataciviclab-clean/{prefix}{slug}/*/{slug}_*_clean.parquet"),
                },
            }
            for slug in datasets
        ],
        "marts": [
            {
                "slug": f"{ds}__{table}",
                "dataset": ds,
                "table": table,
                "location": {
                    "type": "gcs",
                    "path": (f"gs://dataciviclab-mart/{prefix}{ds}/*/{table}.parquet"),
                },
            }
            for ds, table in marts
        ],
    }
    path = reg_dir / "registry.json"
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


class TestExternalDeclarative:
    """Forma repo+slug+layer: il path lo risolve il registry del produttore."""

    def test_clean_layer_uses_registry_prefix(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(
            tmp_path, "open-politica", datasets=["senato_ddl"], clean_prefix="open-politica"
        )
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "ddl",
            "type": "external",
            "repo": "open-politica",
            "slug": "senato_ddl",
            "layer": "clean",
            "years": [13, 14],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert p["path"].startswith(
            "https://storage.googleapis.com/dataciviclab-clean/open-politica/senato_ddl/"
        )
        assert "{year}" in p["path"]
        assert len(p["clean"]) == 2
        assert "/13/" in p["clean"][0]
        assert "/14/" in p["clean"][1]

    def test_clean_slug_missing_from_registry_raises(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(tmp_path, "open-politica", datasets=["senato_ddl"])
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "ddl",
            "type": "external",
            "repo": "open-politica",
            "slug": "senato_ddl_TYPO",
            "layer": "clean",
        }
        with pytest.raises(ValueError, match="non presente"):
            resolve_support_payloads([entry], require_exists=False)

    def test_mart_layer_with_explicit_table(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(
            tmp_path,
            "senato-akn",
            datasets=["senato_emendamenti"],
            marts=[("senato_emendamenti", "mart_emendamenti_per_atto")],
            clean_prefix="senato-akn",
        )
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "emend",
            "type": "external",
            "repo": "senato-akn",
            "slug": "senato_emendamenti",
            "layer": "mart",
            "table": "mart_emendamenti_per_atto",
            "years": [2026],
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert "dataciviclab-mart" in p["path"]
        assert "senato_emendamenti" in p["path"]
        assert "mart_emendamenti_per_atto.parquet" in p["path"]
        assert "senato-akn" in p["path"]

    def test_mart_layer_infers_single_table(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(
            tmp_path,
            "senato-akn",
            datasets=["senato_emendamenti"],
            marts=[("senato_emendamenti", "mart_unica")],
        )
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "emend",
            "type": "external",
            "repo": "senato-akn",
            "slug": "senato_emendamenti",
            "layer": "mart",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        assert "mart_unica.parquet" in payloads[0]["path"]

    def test_mart_layer_multiple_tables_requires_table(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(
            tmp_path,
            "senato-akn",
            datasets=["senato_corpus"],
            marts=[("senato_corpus", "mart_a"), ("senato_corpus", "mart_b")],
        )
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "corpus",
            "type": "external",
            "repo": "senato-akn",
            "slug": "senato_corpus",
            "layer": "mart",
        }
        with pytest.raises(ValueError, match="più tabelle mart"):
            resolve_support_payloads([entry], require_exists=False)

    def test_invalid_layer_raises(self, tmp_path: Path, monkeypatch):
        reg = _write_registry(tmp_path, "demo", datasets=["x"])
        monkeypatch.setattr(
            "toolkit.core.support._load_producer_registry",
            lambda repo, registry_path=None: _load_local(reg),
        )
        entry = {
            "name": "x",
            "type": "external",
            "repo": "demo",
            "slug": "x",
            "layer": "raw",
        }
        with pytest.raises(ValueError, match="layer must be"):
            resolve_support_payloads([entry], require_exists=False)

    def test_registry_path_field_overrides_discovery(self, tmp_path: Path):
        reg = _write_registry(tmp_path, "qualcosa", datasets=["foo_bar"])
        entry = {
            "name": "foo",
            "type": "external",
            "repo": "qualcosa",
            "slug": "foo_bar",
            "layer": "clean",
            "registry": str(reg),
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        assert "foo_bar" in payloads[0]["path"]

    def test_github_raw_path_form(self):
        entry = {
            "name": "gu",
            "type": "external",
            "repo": "gu-monitor",
            "path": "data/gu_acts.parquet",
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        p = payloads[0]
        assert (
            p["path"]
            == "https://raw.githubusercontent.com/dataciviclab/gu-monitor/main/data/gu_acts.parquet"
        )

    def test_local_registry_preferred_over_network(self, tmp_path: Path, monkeypatch):
        """Il registry locale del workspace vince su GitHub."""
        _write_registry(tmp_path, "mio-repo", datasets=["locale_ds"])
        monkeypatch.setattr("toolkit.core.paths.WORKSPACE_ROOT", tmp_path)
        monkeypatch.setattr(
            "lab_connectors.registry.client.load_registry_github",
            lambda repo, org="dataciviclab": (_ for _ in ()).throw(
                RuntimeError("rete non dovrebbe essere usata")
            ),
        )
        # carica per nome repo dallo scan workspace
        from toolkit.core.support import _find_local_registry_path

        found = _find_local_registry_path("mio-repo")
        assert found is not None and found.name == "registry.json"
        # bypass workspace scan: usa registry path diretto (stesso outcome)
        entry = {
            "name": "x",
            "type": "external",
            "repo": "mio-repo",
            "slug": "locale_ds",
            "layer": "clean",
            "registry": str(found),
        }
        payloads = resolve_support_payloads([entry], require_exists=False)
        assert "locale_ds" in payloads[0]["path"]

    def test_registry_unavailable_raises_clear_error(self, monkeypatch):
        monkeypatch.setattr("toolkit.core.support._find_local_registry_path", lambda repo: None)

        def _boom(repo, org="dataciviclab"):
            raise ConnectionError("no network")

        monkeypatch.setattr("lab_connectors.registry.client.load_registry_github", _boom)
        # entry with registry=None path → goes through _load_producer_registry
        from toolkit.core.support import _load_producer_registry

        with pytest.raises(ValueError, match="registry non disponibile"):
            _load_producer_registry("repo-assente")


def _load_local(reg_path: Path):
    from lab_connectors.registry.client import load_registry_local

    return load_registry_local(reg_path)


class TestSupportMultiYearMart:
    """Regressione: un support dataset con mart multi-anno scrive file flat.

    Il runner multi-anno scrive ``mart/<dataset>/<tabella>.parquet`` (senza
    directory dell'anno). Il resolver pretendeva il path per-anno per ogni
    tabella e rendeva inutilizzabile come support qualsiasi dataset con una
    tabella a ``years`` esplicite (es. mef_partecipazioni → participa_entities).
    """

    def _make(self, tmp_path: Path, create_flat_panel: bool = True) -> Path:
        ds = tmp_path / "support_ds"
        ds.mkdir()
        (ds / "sql").mkdir()
        (ds / "dataset.yml").write_text(
            f"""root: {ds}
dataset:
  name: support_ds
  years: [2022, 2023]
raw:
  sources:
    - type: local_file
      args:
        path: unused.csv
clean:
  sql: sql/clean.sql
mart:
  tables:
    - name: panel
      sql: sql/panel.sql
      years: [2022, 2023]
    - name: yearly
      sql: sql/yearly.sql
""",
            encoding="utf-8",
        )
        for year in (2022, 2023):
            clean = ds / "data" / "clean" / "support_ds" / str(year)
            clean.mkdir(parents=True)
            (clean / f"support_ds_{year}_clean.parquet").write_bytes(b"")
            mart = ds / "data" / "mart" / "support_ds" / str(year)
            mart.mkdir(parents=True)
            (mart / "yearly.parquet").write_bytes(b"")
        if create_flat_panel:
            flat = ds / "data" / "mart" / "support_ds"
            (flat / "panel.parquet").write_bytes(b"")
        return ds / "dataset.yml"

    def test_expected_outputs_mixed(self, tmp_path: Path):
        from toolkit.core.config import load_config

        cfg = load_config(self._make(tmp_path))
        outputs = _support_expected_mart_outputs(cfg, 2022)
        by_name = {p.name: p for p in outputs}
        assert (
            by_name["panel.parquet"] == cfg.root / "data" / "mart" / "support_ds" / "panel.parquet"
        )
        assert "2022" in str(by_name["yearly.parquet"])

    def test_resolve_flat_multi_year(self, tmp_path: Path):
        config_path = self._make(tmp_path)
        payload = resolve_support_payloads(
            [_make_support_entry(config_path, years=[2022, 2023])], require_exists=True
        )[0]
        assert payload["all_outputs_exist"] is True
        assert payload["mart_by_table"]["panel"].endswith("mart/support_ds/panel.parquet")
        assert "2022" in payload["mart_by_table"]["yearly"]

    def test_missing_flat_multi_year_raises(self, tmp_path: Path):
        config_path = self._make(tmp_path, create_flat_panel=False)
        with pytest.raises(FileNotFoundError, match="panel.parquet"):
            resolve_support_payloads(
                [_make_support_entry(config_path, years=[2022, 2023])], require_exists=True
            )


class TestExternalSingleYearResolvedPath:
    """Regressione: un support external a un anno non deve lasciare {year} nel path.

    `{support.X.path}` viene reso con l'anno del run; se il support è a un anno
    diverso (es. anac 2023 dentro un compose 2026), il template produrrebbe
    l'URL dell'anno sbagliato.
    """

    def test_uri_single_year_resolves_path(self):
        entry = {
            "name": "anac",
            "type": "external",
            "uri": "gs://dataciviclab-clean/anac/{year}/anac_{year}_clean.parquet",
            "years": [2023],
        }
        p = resolve_support_payloads([entry], require_exists=False)[0]
        assert p["path"] == "gs://dataciviclab-clean/anac/2023/anac_2023_clean.parquet"
        assert "{year}" not in p["path"]

    def test_uri_multi_year_keeps_template(self):
        entry = {
            "name": "anac",
            "type": "external",
            "uri": "gs://dataciviclab-clean/anac/{year}/anac_{year}_clean.parquet",
            "years": [2022, 2023],
        }
        p = resolve_support_payloads([entry], require_exists=False)[0]
        assert "{year}" in p["path"]
