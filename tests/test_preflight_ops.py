"""Test per preflight_ops: run_preflight con fonti mockate.

Nessuna chiamata HTTP reale — tutto mockato.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest

from toolkit.domain.preflight import run_config_check, run_preflight


@pytest.fixture
def _mock_http(monkeypatch: pytest.MonkeyPatch) -> None:
    """Mocka preview_url e probe_url_headers per evitare HTTP reali."""

    class _FakePreviewResult:
        url = "https://example.org/data.csv"
        status = "success"
        reachable = True
        http_status = 200
        file_size = 1024
        resource_format = "CSV"
        encoding_suggested = "utf-8"
        delim_suggested = ","
        decimal_suggested = "."
        skip_suggested = 0
        columns = ["comune", "anno", "valore"]
        col_types = {"comune": "VARCHAR", "anno": "BIGINT", "valore": "DOUBLE"}
        preview_row_count = 10
        sample_rows_count = 10
        rows_scanned = 10
        row_count_estimate = 10
        sampled = False
        missingness_top = []
        warnings = []
        rejected_rows = 3
        reject_reasons = {"Invalid unicode": 3}
        strict_readable = False
        read_cfg = {"delim": ",", "header": True}
        read_mode = "fallback"
        read_source = "auto"
        robust_read_suggested = False
        mapping_suggestions = {}
        granularity = "comune"
        year_min = 2020
        year_max = 2025

    monkeypatch.setattr(
        "toolkit.profile.preview.preview_url",
        lambda *args, **kwargs: _FakePreviewResult(),
    )

    monkeypatch.setattr(
        "toolkit.scout.http.probe_url_headers",
        lambda *args, **kwargs: {
            "requested_url": args[0],
            "final_url": args[0],
            "status_code": 200,
            "content_type": "text/html",
            "content_disposition": None,
            "content_length": 5000,
            "method": "head",
        },
    )


def _write_test_config(path: Path) -> Path:
    """Scrive dataset.yml con 3 source type diversi e 2 anni."""
    config_dir = path / "test_config"
    config_dir.mkdir(exist_ok=True)
    config_path = config_dir / "dataset.yml"
    config_path.write_text(
        "\n".join(
            [
                f'root: "{(config_dir / "out").as_posix()}"',
                "dataset:",
                '  name: "test_preflight"',
                "  source_id: test_local",
                "  years: [2022, 2023]",
                "raw:",
                "  sources:",
                "    - name: csv_source",
                "      type: http_file",
                "      primary: true",
                "      client:",
                "        timeout: 30",
                "        retries: 3",
                '        user_agent: "test-ua"',
                "        headers:",
                '          X-Test: "1"',
                "      args:",
                '        url: "https://example.org/data_{year}.csv"',
                "    - name: ckan_portal",
                "      type: ckan",
                "      args:",
                '        portal_url: "https://ckan.example.org"',
                "    - name: local_data",
                "      type: local_file",
                "      args:",
                '        path: "data/local.csv"',
                "clean:",
                '  sql: "sql/clean.sql"',
                "  read_mode: strict",
                "  read_source: config_only",
                "  read:",
                "    source: config_only",
                "    quote: '\"'",
                "    escape: '\"'",
                "mart:",
                "  tables:",
                '    - name: "mart_test"',
                '      sql: "sql/mart.sql"',
                "validation:",
                "  fail_on_error: false",
            ]
        ),
        encoding="utf-8",
    )
    return config_path


class TestPreflightOps:
    """Test per run_preflight con fonti mockate."""

    @pytest.mark.policy
    def test_preflight_returns_structured_report(self, tmp_path: Path, _mock_http) -> None:
        """Il report contiene config_check, sources, status."""
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        assert result["config_check"]["ok"] is True
        assert result["dataset"] == "test_preflight"
        assert result["years"] == [2022, 2023]
        assert result["status"] == "passed"

    @pytest.mark.policy
    def test_sql_only_skips_network_and_sources(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """--sql-only: nessuna richiesta HTTP, sources vuoto, sintassi SQL ok."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text("select comune from raw_input", encoding="utf-8")
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")

        def _boom(*args, **kwargs):
            raise AssertionError("sql_only non deve fare richieste HTTP")

        monkeypatch.setattr("toolkit.profile.preview.preview_url", _boom)
        monkeypatch.setattr("toolkit.scout.http.probe_url_headers", _boom)

        result = run_preflight(str(config_path), sql_check=True, sql_only=True)

        assert result["sources"] == []
        assert result["years"] == [2022, 2023]
        assert result["sql_syntax"]["ok"] is True
        assert result["sql_validation"] == []
        assert result["status"] == "passed"

    @pytest.mark.policy
    def test_sql_only_implies_sql_check(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """--sql-only senza --sql-check controlla comunque la sintassi."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text("select comune from raw_input", encoding="utf-8")
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")
        monkeypatch.setattr(
            "toolkit.profile.preview.preview_url",
            lambda *a, **k: (_ for _ in ()).throw(AssertionError("rete")),
        )

        result = run_preflight(str(config_path), sql_only=True)

        assert result["sources"] == []
        assert result["sql_syntax"]["ok"] is True
        assert result["status"] == "passed"

    @pytest.mark.policy
    def test_sql_check_reports_syntax_without_raw(self, tmp_path: Path, _mock_http) -> None:
        """Con --sql-check il parse-only gira anche senza RAW e senza schema."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text("select comune from raw_input", encoding="utf-8")
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")

        result = run_preflight(str(config_path), sql_check=True)

        assert result["sql_syntax"]["ok"] is True
        labels = {item["label"] for item in result["sql_syntax"]["checked"]}
        assert labels == {"clean", "mart:mart_test"}
        assert result["status"] == "passed"

    @pytest.mark.policy
    def test_sql_check_syntax_error_fails_status(self, tmp_path: Path, _mock_http) -> None:
        """Un errore di sintassi blocca il preflight (nessun falso positivo: no schema)."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text("select from raw_input where (", encoding="utf-8")
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")

        result = run_preflight(str(config_path), sql_check=True)

        assert result["sql_syntax"]["ok"] is False
        assert result["status"] == "failed"

    @pytest.mark.policy
    def test_sql_check_is_opt_in(self, tmp_path: Path, _mock_http) -> None:
        """Senza --sql-check il comportamento resta quello di prima."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text("select from raw_input where (", encoding="utf-8")

        result = run_preflight(str(config_path))

        assert result["status"] == "passed"
        assert result["sql_syntax"] == {}
        assert result["sql_validation"] == []

    @pytest.mark.policy
    def test_sql_check_binding_is_advisory_with_preview_schema(
        self, tmp_path: Path, _mock_http
    ) -> None:
        """Binding contro lo schema del preview: riportato, ma non blocca."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text(
            "select colonna_inesistente from raw_input", encoding="utf-8"
        )
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")

        result = run_preflight(str(config_path), sql_check=True)

        assert result["sql_syntax"]["ok"] is True
        assert result["status"] == "passed"  # advisory, non bloccante
        assert len(result["sql_validation"]) == 2  # un anno
        item = result["sql_validation"][0]
        assert item["ok"] is False
        assert "colonna_inesistente" in (item["error"] or "")

    @pytest.mark.policy
    def test_sql_check_binding_ok_with_preview_schema(self, tmp_path: Path, _mock_http) -> None:
        """Il preview fornisce i tipi: avg/aggregazioni bindano."""
        config_path = _write_test_config(tmp_path)
        sql_dir = config_path.parent / "sql"
        sql_dir.mkdir()
        (sql_dir / "clean.sql").write_text(
            "select comune, sum(valore) as tot from raw_input group by comune", encoding="utf-8"
        )
        (sql_dir / "mart.sql").write_text("select * from clean_input", encoding="utf-8")

        result = run_preflight(str(config_path), sql_check=True)

        assert result["sql_validation"], "schema del preview atteso"
        assert all(item["ok"] for item in result["sql_validation"])
        assert result["status"] == "passed"

    @pytest.mark.policy
    def test_preflight_reports_http_file_source(self, tmp_path: Path, _mock_http) -> None:
        """http_file CSV: reachable, colonne, nessun campo quality legacy."""
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        csv_sources = [s for s in result["sources"] if s["type"] == "http_file"]
        assert len(csv_sources) == 2  # una per anno

        src = csv_sources[0]
        assert src["reachable"] is True
        assert src["status"] == "success"
        assert src["resource_format"] == "CSV"
        assert src["encoding"] == "utf-8"
        assert src["delim"] == ","
        assert src["columns"] == ["comune", "anno", "valore"]
        assert src["rows_scanned"] == 10
        assert src["warnings"] == []
        assert src["rejected_rows"] == 3
        assert src["reject_reasons"] == {"Invalid unicode": 3}
        assert src["strict_readable"] is False
        assert "quality_score" not in src
        assert "quality_verdict" not in src

    @pytest.mark.policy
    def test_preflight_deduplicates_same_url_across_years(self, tmp_path: Path, _mock_http) -> None:
        """CKAN senza {year} nell'URL deve essere probe-ato una sola volta."""
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        ckan_sources = [s for s in result["sources"] if s["type"] == "ckan"]
        assert len(ckan_sources) == 2  # due anni

        # Primo anno: probe reale
        assert ckan_sources[0]["status"] == "reachable"

        # Secondo anno: stesso URL → cached
        assert ckan_sources[1]["status"] == "cached"

    @pytest.mark.policy
    def test_preflight_skips_local_file(self, tmp_path: Path, _mock_http) -> None:
        """local_file: saltato senza probe."""
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        local_sources = [s for s in result["sources"] if s["type"] == "local_file"]
        assert len(local_sources) == 2  # una per anno
        for src in local_sources:
            assert src["reachable"] is True
            assert src["status"] == "skipped"

    @pytest.mark.policy
    def test_preflight_http_file_with_placeholder_in_url(self, tmp_path: Path, _mock_http) -> None:
        """URL con {year} produce URL diversi per anno — nessuna deduplica."""
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        csv_sources = [s for s in result["sources"] if s["type"] == "http_file"]
        urls = {s["year"]: s["url"] for s in csv_sources}

        # {year} deve essere risolto
        assert urls[2022] == "https://example.org/data_2022.csv"
        assert urls[2023] == "https://example.org/data_2023.csv"

        # URL diversi → entrambi status success (non cached)
        assert all(s["status"] == "success" for s in csv_sources)

    @pytest.mark.policy
    def test_preflight_applies_url_suffix_by_year(self, tmp_path: Path, _mock_http) -> None:
        """#548: il probe usa l'URL col suffisso annuale, come il run reale."""
        config_dir = tmp_path / "suffix_config"
        config_dir.mkdir()
        config_path = config_dir / "dataset.yml"
        config_path.write_text(
            "\n".join(
                [
                    f'root: "{(config_dir / "out").as_posix()}"',
                    "dataset:",
                    '  name: "preflight_suffix"',
                    "  source_id: test_local",
                    "  years: [2024]",
                    "raw:",
                    "  sources:",
                    "    - name: aifa_csv",
                    "      type: http_file",
                    "      primary: true",
                    "      args:",
                    '        url: "https://example.org/dati{year}"',
                    "        url_suffix_by_year:",
                    '          2024: "_04.12.2025.csv"',
                    "clean:",
                    '  sql: "sql/clean.sql"',
                ]
            ),
            encoding="utf-8",
        )

        result = run_preflight(str(config_path))

        http_sources = [s for s in result["sources"] if s["type"] == "http_file"]
        assert len(http_sources) == 1
        assert http_sources[0]["url"] == "https://example.org/dati2024_04.12.2025.csv"

    @pytest.mark.policy
    def test_preflight_only_probes_sources_of_selected_year(
        self, tmp_path: Path, _mock_http
    ) -> None:
        """#589: una fonte con `year` esplicito vale solo per quell'anno."""
        config_dir = tmp_path / "by_year"
        config_dir.mkdir()
        config_path = config_dir / "dataset.yml"
        config_path.write_text(
            "\n".join(
                [
                    f'root: "{(config_dir / "out").as_posix()}"',
                    "dataset:",
                    '  name: "by_year"',
                    "  source_id: test_local",
                    "  years: [2024, 2025]",
                    "raw:",
                    "  sources:",
                    "    - name: s_2024",
                    "      type: http_file",
                    "      year: 2024",
                    "      args:",
                    '        url: "https://example.org/2024.csv"',
                    "    - name: s_2025",
                    "      type: http_file",
                    "      year: 2025",
                    "      args:",
                    '        url: "https://example.org/2025.csv"',
                    "    - name: s_tutti",
                    "      type: http_file",
                    "      args:",
                    '        url: "https://example.org/tutti_{year}.csv"',
                    "clean:",
                    '  sql: "sql/clean.sql"',
                ]
            ),
            encoding="utf-8",
        )

        result = run_preflight(str(config_path), years_arg="2024")

        assert [s["name"] for s in result["sources"]] == ["s_2024", "s_tutti"]
        assert {s["year"] for s in result["sources"]} == {2024}
        assert all("2025" not in (s["url"] or "") for s in result["sources"])

    @pytest.mark.policy
    def test_preflight_passes_source_client_to_preview(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, _mock_http
    ) -> None:
        """Il client della fonte (UA/timeout) arriva a preview_url."""
        captured: dict = {}
        fake = SimpleNamespace(
            status="success",
            reachable=True,
            http_status=200,
            file_size=1024,
            resource_format="CSV",
            encoding_suggested="utf-8",
            delim_suggested=",",
            columns=["comune", "anno", "valore"],
        )

        def fake_preview(url, **kwargs):
            captured.update(kwargs)
            return fake

        monkeypatch.setattr("toolkit.profile.preview.preview_url", fake_preview)
        config_path = _write_test_config(tmp_path)
        result = run_preflight(str(config_path))

        assert result["status"] == "passed"
        client = captured["client"]
        assert client is not None
        assert client.user_agent == "test-ua"
        assert captured["read_mode"] == "strict"
        assert captured["read_source"] == "config_only"
        assert captured["read_cfg"]["quote"] == '"'
        assert captured["read_cfg"]["escape"] == '"'
        client.close()

    @pytest.mark.policy
    def test_preflight_passes_headers_to_preview(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, _mock_http
    ) -> None:
        """`client.headers` arriva a preview_url, non resta nel dict del client."""
        captured: dict = {}
        fake = SimpleNamespace(
            status="success",
            reachable=True,
            http_status=200,
            file_size=1024,
            resource_format="CSV",
            encoding_suggested="utf-8",
            delim_suggested=",",
            columns=["comune", "anno", "valore"],
        )

        def fake_preview(url, **kwargs):
            captured.update(kwargs)
            return fake

        monkeypatch.setattr("toolkit.profile.preview.preview_url", fake_preview)
        config_path = _write_test_config(tmp_path)
        run_preflight(str(config_path))

        assert captured["headers"] == {"X-Test": "1"}
        captured["client"].close()

    @pytest.mark.policy
    def test_preflight_fails_when_profile_fails(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Una fonte raggiungibile ma non profilabile rende il preflight fallito."""
        fake = SimpleNamespace(
            status="profile_failed",
            reachable=True,
            http_status=200,
            resource_format="CSV",
            encoding_suggested="latin-1",
            delim_suggested=",",
            columns=[],
            col_types={},
            read_cfg={},
            read_mode="fallback",
            read_source="auto",
            rows_scanned=None,
            missingness_top=[],
            warnings=["profile_failed: cannot parse"],
        )
        monkeypatch.setattr("toolkit.profile.preview.preview_url", lambda *args, **kwargs: fake)
        config_path = _write_test_config(tmp_path)

        result = run_preflight(str(config_path))

        assert result["status"] == "failed"


# ── run_config_check ─────────────────────────────────────────────────────


def _write_minimal_config(path: Path, *, extra: str = "") -> Path:
    """Scrive un dataset.yml minimale valido."""
    path.parent.mkdir(parents=True, exist_ok=True)
    content = (
        f'root: "{path.parent / "out"}"\n'
        "dataset:\n"
        '  name: "test_ds"\n'
        "  years: [2024]\n"
        "raw:\n"
        "  sources:\n"
        '    - name: "src"\n'
        '      type: "http_file"\n'
        "      args:\n"
        '        url: "https://example.org/data.csv"\n'
        f"{extra}\n"
    )
    path.write_text(content, encoding="utf-8")
    return path


class TestRunConfigCheck:
    """Test per run_config_check: validazione locale zero-network."""

    @pytest.mark.policy
    def test_ok(self, tmp_path: Path) -> None:
        """Config valido → ok: True."""
        config_path = _write_minimal_config(tmp_path / "dataset.yml")
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is True
        assert result["errors"] == []

    @pytest.mark.policy
    def test_missing_name(self, tmp_path: Path) -> None:
        """dataset.name vuoto → errore."""
        config_path = tmp_path / "dataset.yml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            "root: /tmp/out\ndataset:\n  name: ''\n  years: [2024]\nraw: {}\n",
            encoding="utf-8",
        )
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is False
        assert any("name" in e["message"] for e in result["errors"])

    @pytest.mark.policy
    def test_empty_years(self, tmp_path: Path) -> None:
        """dataset.years vuoto → errore."""
        config_path = tmp_path / "dataset.yml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            "root: /tmp/out\ndataset:\n  name: 'x'\n  years: []\nraw: {}\n",
            encoding="utf-8",
        )
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is False
        assert any("years" in e["message"] for e in result["errors"])

    @pytest.mark.policy
    def test_years_as_strings(self, tmp_path: Path) -> None:
        """years come stringhe → errore (M2)."""
        config_path = tmp_path / "dataset.yml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            "root: /tmp/out\ndataset:\n  name: 'x'\n  years: ['2024']\nraw: {}\n",
            encoding="utf-8",
        )
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is False
        assert any("interi" in e["message"] for e in result["errors"])

    @pytest.mark.policy
    def test_no_sources_no_support(self, tmp_path: Path) -> None:
        """Niente raw.sources ne' support → errore."""
        config_path = tmp_path / "dataset.yml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        config_path.write_text(
            "root: /tmp/out\ndataset:\n  name: 'x'\n  years: [2024]\nraw: {}\n",
            encoding="utf-8",
        )
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is False
        assert any("sources" in e["message"] or "support" in e["message"] for e in result["errors"])

    @pytest.mark.policy
    def test_source_id_warning(self, tmp_path: Path) -> None:
        """Sources presenti ma source_id mancante → warning."""
        config_path = _write_minimal_config(tmp_path / "dataset.yml")
        from toolkit.core.config import load_config

        cfg = load_config(str(config_path))
        result = run_config_check(cfg, str(config_path))
        assert result["ok"] is True
        assert any("source_id" in w["message"] for w in result["warnings"])
