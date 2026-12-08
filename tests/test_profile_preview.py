"""Tests per preview_url: probe + download sniff profile infer."""

from __future__ import annotations

import pytest

from toolkit.profile.preview import (
    PreviewResult,
    extract_year_values_from_sample,
    preview_url,
)


def _mock_probe(monkeypatch, result: dict | None = None, error: bool = False):
    """Mock probe_url_headers per non fare HTTP reale."""
    default = {
        "requested_url": "https://example.test/data.csv",
        "final_url": "https://example.test/data.csv",
        "status_code": 200,
        "content_type": "text/csv",
        "content_disposition": None,
        "method": "head",
        "content_length": None,
    }

    import toolkit.profile.preview as mod

    if error:

        def _fail(url, **kw):
            raise RuntimeError("timeout")

        monkeypatch.setattr(mod, "probe_url_headers", _fail)
    else:
        mock_result = {**default, **(result or {})}
        monkeypatch.setattr(
            mod,
            "probe_url_headers",
            lambda url, **kw: mock_result,
        )


def _mock_fetch(
    monkeypatch,
    content: bytes = b"",
    error: bool = False,
    status_code: int = 200,
    *,
    content_length: int | None = None,
    method: str = "range",
    final_url: str | None = None,
):
    """Mock fetch_content per non fare HTTP reale."""
    import toolkit.profile.preview as mod

    if error:

        def _fail(url, **kw):
            raise RuntimeError("fetch failed")

        monkeypatch.setattr(mod, "fetch_content", _fail)
    else:
        monkeypatch.setattr(
            mod,
            "fetch_content",
            lambda url, **kw: {
                "content": content,
                "content_type": "text/csv",
                "status_code": status_code,
                "final_url": url if final_url is None else final_url,
                "method": method,
                "content_length": content_length,
            },
        )


class TestPreviewUrl:
    @pytest.mark.smoke
    def test_csv_preview_produces_columns(self, monkeypatch):
        """Preview CSV: deve restituire colonne e tipi."""
        csv_content = b"col1,col2,col3\n1,2,3\n4,5,6\n7,8,9\n"
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, csv_content)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.reachable is True
        assert result.resource_format == "CSV"
        assert result.columns == ["col1", "col2", "col3"]
        assert isinstance(result.col_types, dict)
        assert set(result.col_types.keys()) == {"col1", "col2", "col3"}
        assert result.preview_row_count == 3
        assert result.sample_rows_count == 3
        assert result.rows_scanned == 3
        assert result.row_count_estimate == 3
        assert result.sampled is False
        assert result.missingness_top == []
        assert result.warnings == []
        assert result.read_cfg["delim"] == ","
        assert result.read_cfg["header"] is True
        assert result.read_mode == "fallback"
        assert result.read_source == "auto"

    @pytest.mark.contract
    def test_preview_uses_read_cfg_overrides(self, monkeypatch):
        """Con read_cfg del dataset la preview usa la stessa config del clean."""
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, b'#a,b\n"1","2"\n')

        result = preview_url(
            "https://example.test/data.csv",
            read_cfg={"quote": '"', "escape": '"'},
            read_source="auto",
            read_mode="fallback",
        )

        assert result.status == "success"
        assert result.read_cfg["quote"] == '"'
        assert result.read_cfg["escape"] == '"'
        assert result.read_mode == "fallback"
        assert result.read_source == "auto"

    @pytest.mark.contract
    def test_preview_row_count_is_sample_not_scanned(self, monkeypatch):
        """`preview_row_count` resta il sample (max 50); `rows_scanned` è il chunk."""
        header = "comune,anno\n"
        rows = "".join(f"Comune{i},{2000 + i % 20}\n" for i in range(60))
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, (header + rows).encode())

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.rows_scanned == 60
        assert result.sample_rows_count == 50
        assert result.preview_row_count == 50
        assert result.row_count_estimate == 60

    @pytest.mark.contract
    def test_preview_trims_incomplete_last_record(self, monkeypatch):
        """Il chunk tagliato a metà record viene profilato solo fino all'ultimo newline."""
        content = b'a,b\n"1","2"\n"3","unterminated'
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, content)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.columns == ["a", "b"]
        assert result.rows_scanned == 1

    @pytest.mark.contract
    def test_preview_year_range_from_date_column(self, monkeypatch):
        """Una colonna DATE produce year_min/year_max, non None."""
        content = b"data,valore\n2019-01-01,1\n2024-12-31,2\n"
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, content)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.year_min == 2019
        assert result.year_max == 2024

    @pytest.mark.contract
    def test_preview_exposes_missingness(self, monkeypatch):
        """La missingness calcolata dal profilo arriva nel PreviewResult."""
        header = "comune,anno,valore\n"
        rows = "".join(f"Bologna,2020,{'' if i % 3 == 0 else i}\n" for i in range(30))
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, (header + rows).encode())

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.missingness_top
        assert result.missingness_top[0]["column"] == "valore"
        assert result.missingness_top[0]["missing_pct"] > 0

    @pytest.mark.contract
    def test_preview_exposes_rejected_rows(self, monkeypatch):
        """Le righe scartate da ignore_errors arrivano nel risultato."""
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, b"a,b\n1,2\n")

        def _profile(*args, **kwargs):
            return {
                "columns_raw": ["a", "b"],
                "duckdb_types": ["BIGINT", "BIGINT"],
                "sample_rows": [{"a": 1, "b": 2}],
                "missingness_top": [],
                "row_count": 1,
                "mapping_suggestions": {},
                "warnings": [],
                "robust_read_suggested": True,
                "rejected_rows": 4,
                "reject_reasons": {"Invalid unicode": 4},
                "ignore_errors_strict_readable": False,
            }

        import toolkit.profile.preview as mod

        monkeypatch.setattr(mod, "profile_with_read_cfg", _profile)

        result = preview_url("https://example.test/data.csv")

        assert result.rejected_rows == 4
        assert result.reject_reasons == {"Invalid unicode": 4}
        assert result.strict_readable is False

    @pytest.mark.contract
    def test_preview_exposes_profile_warnings(self, monkeypatch):
        """Un CSV con righe più larghe dell'header espone il warning del profilo."""
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, b"a,b\n1,2,3\n4,5,6\n")

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert any("header_data_cols_mismatch" in warning for warning in result.warnings)

    @pytest.mark.contract
    def test_preview_prefers_content_range_over_head(self, monkeypatch):
        """Su 206 la dimensione reale vince su una Content-Length HEAD sbagliata."""
        content = b"a,b\n" + b"1,2\n" * 10
        _mock_probe(monkeypatch, {"content_length": "20"})
        _mock_fetch(
            monkeypatch,
            content,
            status_code=206,
            content_length=len(content) * 10,
        )

        result = preview_url("https://example.test/data.csv")

        assert result.file_size == len(content) * 10
        assert result.sampled is True
        assert result.row_count_estimate == 100

    @pytest.mark.contract
    def test_preview_retries_profile_with_quote(self, monkeypatch):
        """Un header con `#` che fallisce al primo read viene riprovato con quote/escape."""
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, b'#a,b\n"1","2"\n')

        calls: list[dict] = []

        def _profile(*args, **kwargs):
            cfg = args[2]
            calls.append(dict(cfg))
            if len(calls) == 1:
                return {
                    "columns_raw": [],
                    "duckdb_types": [],
                    "sample_rows": [],
                    "missingness_top": [],
                    "row_count": None,
                    "mapping_suggestions": {},
                    "warnings": ["profile_failed: InvalidInputError: bad header"],
                    "robust_read_suggested": False,
                }
            return {
                "columns_raw": ["#a", "b"],
                "duckdb_types": ["VARCHAR", "VARCHAR"],
                "sample_rows": [{"#a": "1", "b": "2"}],
                "missingness_top": [],
                "row_count": 1,
                "mapping_suggestions": {},
                "warnings": [],
                "robust_read_suggested": True,
            }

        import toolkit.profile.preview as mod

        monkeypatch.setattr(mod, "profile_with_read_cfg", _profile)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.columns == ["#a", "b"]
        assert calls[1]["quote"] == '"'
        assert calls[1]["escape"] == '"'
        assert any("profile_retry_quote" in warning for warning in result.warnings)

    @pytest.mark.contract
    def test_preview_marks_profile_failure_as_error(self, monkeypatch):
        """Un profilo vuoto non è `success`: il warning `profile_failed` diventa status."""
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, b"a,b\n1,2\n")

        def _failed_profile(*args, **kwargs):
            return {
                "columns_raw": [],
                "duckdb_types": [],
                "sample_rows": [],
                "missingness_top": [],
                "row_count": None,
                "mapping_suggestions": {},
                "warnings": ["profile_failed: ParserError: bad identifier"],
                "robust_read_suggested": False,
            }

        import toolkit.profile.preview as mod

        monkeypatch.setattr(mod, "profile_with_read_cfg", _failed_profile)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "profile_failed"
        assert result.columns == []
        assert result.warnings == ["profile_failed: ParserError: bad identifier"]

    @pytest.mark.contract
    def test_preview_exposes_http_validators(self, monkeypatch):
        """ETag, Last-Modified e final_url della risposta arrivano nel risultato."""
        _mock_probe(
            monkeypatch,
            {
                "final_url": "https://example.test/final.csv",
                "etag": '"abc"',
                "last_modified": "Wed, 01 Jan 2025 00:00:00 GMT",
            },
        )
        _mock_fetch(
            monkeypatch,
            b"a,b\n1,2\n",
            final_url="https://example.test/redirected.csv",
        )

        result = preview_url("https://example.test/data.csv")

        assert result.final_url == "https://example.test/redirected.csv"
        assert result.etag == '"abc"'
        assert result.last_modified == "Wed, 01 Jan 2025 00:00:00 GMT"

    @pytest.mark.contract
    def test_preview_falls_back_to_probe_final_url(self, monkeypatch):
        """Se il fetch non espone final_url, resta quello della probe."""
        _mock_probe(monkeypatch, {"final_url": "https://example.test/from-probe.csv"})
        _mock_fetch(monkeypatch, b"a,b\n1,2\n", final_url="")

        result = preview_url("https://example.test/data.csv")

        assert result.final_url == "https://example.test/from-probe.csv"

    @pytest.mark.contract
    def test_preview_estimates_rows_on_sampled_chunk(self, monkeypatch):
        """Con Content-Length > chunk, `sampled` è True e stima le righe totali."""
        content = b"a,b\n" + b"1,2\n" * 10
        _mock_probe(monkeypatch, {"content_length": str(len(content) * 10)})
        _mock_fetch(monkeypatch, content)

        result = preview_url("https://example.test/data.csv")

        assert result.sampled is True
        assert result.rows_scanned == 10
        assert result.row_count_estimate == 100

    @pytest.mark.smoke
    def test_probe_failure_returns_error_status(self, monkeypatch):
        """HEAD fallimento → status=probe_failed."""
        _mock_probe(monkeypatch, error=True)

        result = preview_url("https://example.test/timeout.csv")
        assert result.status == "probe_failed"
        assert result.reachable is False

    @pytest.mark.contract
    @pytest.mark.parametrize("get_status", [200, 206])
    def test_head_404_but_get_success_marks_reachable(self, monkeypatch, get_status):
        """HEAD 404 ma Range GET 200/206 → fonte raggiungibile."""
        _mock_probe(monkeypatch, {"status_code": 404, "content_type": "text/csv"})
        _mock_fetch(monkeypatch, b"col1,col2\n1,2\n", status_code=get_status)

        result = preview_url("https://example.test/data.csv")

        assert result.status == "success"
        assert result.reachable is True
        assert result.http_status == get_status

    @pytest.mark.contract
    def test_probe_416_with_format_csv_fetches_and_profiles(self, monkeypatch):
        """Range 416 + `?format=csv` (ISTAT): il formato viene dalla query.

        Il 416 dichiara `Content-Type: text/plain`, quindi il classifier non
        può usare il MIME. Con `format=csv` il preview deve passare al fetch
        (che gestisce il 416 con GET pieno) e profilare.
        """
        _mock_probe(monkeypatch, {"status_code": 416, "content_type": "text/plain"})
        _mock_fetch(
            monkeypatch,
            b"TIME_PERIOD,OBS_VALUE\n2024,1.5\n",
            status_code=200,
        )

        result = preview_url("https://example.test/SDMXWS/rest/data/72_1028/ALL/?format=csv")

        assert result.status == "success"
        assert result.reachable is True
        assert result.http_status == 200
        assert result.resource_format == "CSV"
        assert result.columns == ["TIME_PERIOD", "OBS_VALUE"]

    @pytest.mark.smoke
    def test_unsupported_format_returns_error(self, monkeypatch):
        """Formato non supportato → status=unsupported_format."""
        _mock_probe(monkeypatch, {"content_type": "application/pdf"})

        result = preview_url("https://example.test/report.pdf")
        assert result.status == "unsupported_format"

    @pytest.mark.smoke
    def test_csv_with_known_params_skips_sniff(self, monkeypatch):
        """known_encoding + known_delim → sniff saltato."""
        csv_content = b"a;b;c\n1;2;3\n"
        _mock_probe(monkeypatch, {"content_type": "text/csv"})
        _mock_fetch(monkeypatch, csv_content)

        result = preview_url(
            "https://example.test/data.csv",
            known_encoding="utf-8",
            known_delim=";",
        )

        assert result.columns == ["a", "b", "c"]
        assert result.encoding_suggested == "utf-8"
        assert result.delim_suggested == ";"
        assert result.skip_suggested == 0

    @pytest.mark.contract
    def test_preview_infers_granularity(self, monkeypatch):
        """Preview deve inferire granularità da nomi colonna."""
        csv_content = b"Comune,Popolazione,Anno\nRoma,1000000,2023\nMilano,500000,2023\n"
        _mock_probe(monkeypatch, {"content_type": "text/csv"})

        def _fake_fetch(url, **kw):
            return {
                "content": csv_content,
                "content_type": "text/csv",
                "status_code": 200,
                "final_url": url,
                "method": "range",
            }

        import toolkit.profile.preview as mod

        monkeypatch.setattr(mod, "fetch_content", _fake_fetch)

        result = preview_url("https://example.test/comuni.csv")
        assert result.status == "success"
        assert result.granularity is not None
        assert result.granularity != "non_determinato"

    @pytest.mark.regression
    def test_no_internal_fields_in_result(self, monkeypatch):
        """PreviewResult non deve contenere campi interni."""
        csv_content = b"a,b,c\n1,2,3\n"
        _mock_probe(monkeypatch)
        _mock_fetch(monkeypatch, csv_content)

        result = preview_url("https://example.test/data.csv")
        assert isinstance(result, PreviewResult)
        # Verifica che non ci siano attributi non definiti nel dataclass
        assert not hasattr(result, "_sample_rows")


class TestExtractYearValues:
    @pytest.mark.contract
    def test_multiple_years_in_column(self):
        sample = [
            {"Anno": 2020, "Regione": "Lombardia", "Valore": 100},
            {"Anno": 2021, "Regione": "Lombardia", "Valore": 110},
            {"Anno": 2022, "Regione": "Lombardia", "Valore": 120},
        ]
        columns = ["Anno", "Regione", "Valore"]
        result = extract_year_values_from_sample(sample, columns)
        assert result == [2020, 2021, 2022]

    @pytest.mark.contract
    def test_no_year_values(self):
        sample = [{"nome": "Mario", "eta": 30}]
        assert extract_year_values_from_sample(sample, ["nome", "eta"]) == []

    @pytest.mark.contract
    def test_nan_values_in_sample(self):
        sample = [
            {"Anno": float("nan"), "Regione": "Lombardia", "Valore": 100},
            {"Anno": 2021.0, "Regione": "Lombardia", "Valore": 110},
        ]
        columns = ["Anno", "Regione", "Valore"]
        result = extract_year_values_from_sample(sample, columns)
        assert result == [2021]

    @pytest.mark.regression
    def test_empty_sample(self):
        assert extract_year_values_from_sample([], ["A"]) == []

    @pytest.mark.contract
    def test_single_year_with_hint_column(self):
        """Un solo anno in colonna hint deve matchare."""
        sample = [
            {"anno": 2020, "valore": 100},
        ]
        result = extract_year_values_from_sample(sample, ["anno", "valore"])
        assert result == [2020]

    @pytest.mark.regression
    def test_inf_values_do_not_overflow(self):
        """float('inf') da parsing numeri italiani non deve lanciare OverflowError.

        Regressione: CSV con importi grandi (es. rendiconto gestionale INPS)
        producevano inf nello sniff e int(inf) esplodeva in preflight/run.
        """
        sample = [
            {"Anno": float("inf"), "Valore": 100},
            {"Anno": float("-inf"), "Valore": 110},
            {"Anno": float("nan"), "Valore": 120},
            {"Anno": 2023.0, "Valore": 130},
            {"Anno": 2024.0, "Valore": 140},
        ]
        columns = ["Anno", "Valore"]
        result = extract_year_values_from_sample(sample, columns)
        assert result == [2023, 2024]

    @pytest.mark.regression
    def test_huge_float_values_do_not_overflow(self):
        """Float oltre il range int non devono rompere l'estrazione anni."""
        sample = [
            {"Anno": 1e300, "Valore": 100},
            {"Anno": float(2**63), "Valore": 110},
            {"Anno": 2020.0, "Valore": 120},
            {"Anno": 2021.0, "Valore": 130},
        ]
        columns = ["Anno", "Valore"]
        result = extract_year_values_from_sample(sample, columns)
        assert result == [2020, 2021]


class TestPreviewResultDataclass:
    @pytest.mark.contract
    def test_default_values(self):
        """PreviewResult con default deve avere stato probe_failed."""
        r = PreviewResult(url="https://test.test/", status="probe_failed")
        assert r.url == "https://test.test/"
        assert r.status == "probe_failed"
        assert r.reachable is False
        assert r.columns is None
        assert r.granularity == "non_determinato"
        assert r.skip_suggested == 0

    @pytest.mark.contract
    def test_success_has_columns(self):
        """Success deve poter avere colonne."""
        r = PreviewResult(
            url="https://test.test/data.csv",
            status="success",
            reachable=True,
            columns=["a", "b"],
            col_types={"a": "BIGINT", "b": "VARCHAR"},
        )
        assert len(r.columns) == 2
        assert r.col_types["a"] == "BIGINT"


pytestmark = pytest.mark.contract
