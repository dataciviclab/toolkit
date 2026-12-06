from __future__ import annotations

import logging
from pathlib import Path

from lab_connectors.duckdb import safe_connect
import pytest
import yaml

from toolkit.core import duckdb_read
from toolkit.core.input_file import RawInputFile
from toolkit.clean.read_config import load_suggested_read, resolve_clean_read_cfg

pd = pytest.importorskip("pandas")


@pytest.mark.policy
def test_read_raw_to_relation_fallback_invokes_robust_after_strict_failure(
    monkeypatch, tmp_path: Path
):
    input_file = tmp_path / "dirty.csv"
    input_file.write_text("a;b\n1;2;3\n", encoding="utf-8")

    calls: list[dict[str, object]] = []

    def _fake_execute_csv_read(con, input_files, read_cfg):
        calls.append(dict(read_cfg))
        if len(calls) == 1:
            raise RuntimeError("strict boom")
        con.execute("CREATE OR REPLACE VIEW raw_input AS SELECT 1 AS x")
        return {
            "ignore_errors": read_cfg.get("ignore_errors"),
            "strict_mode": read_cfg.get("strict_mode"),
        }

    monkeypatch.setattr(duckdb_read, "_execute_csv_read", _fake_execute_csv_read)

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ";", "encoding": "utf-8"},
            "fallback",
            logger,
        )

        assert len(calls) == 2
        assert info.source == "robust"
        assert info.params_used["ignore_errors"] is True
        assert calls[0].get("ignore_errors") is None
        assert calls[1]["ignore_errors"] is True
        assert calls[1]["null_padding"] is True
        # Con null_padding il robust forza strict_mode=True: la combinazione
        # con false misparsa i campi quotati con virgolette interne + newline.
        assert calls[1]["strict_mode"] is True
        assert calls[1]["sample_size"] == -1


@pytest.mark.policy
def test_read_raw_to_relation_strict_returns_strict_info(tmp_path: Path):
    input_file = tmp_path / "ok.csv"
    input_file.write_text("a;b\n1;2\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.strict")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ";", "encoding": "utf-8", "header": True},
            "strict",
            logger,
        )

        assert info.source == "strict"
        assert info.params_used["delim"] == ";"
        assert info.params_used["encoding"] == "utf-8"
        assert info.params_used["header"] is True


@pytest.mark.policy
def test_read_raw_to_relation_rejects_auto_on_non_csv(tmp_path: Path):
    """encoding: auto è solo per CSV/TSV/TXT: errore esplicito, non DuckDB."""
    csv_file = tmp_path / "a.csv"
    csv_file.write_text("a,b\n1,2\n", encoding="utf-8")
    xls_file = tmp_path / "b.xls"
    xls_file.write_bytes(b"not really xls")

    with safe_connect() as con:
        with pytest.raises(ValueError, match="encoding: auto supporta solo"):
            duckdb_read.read_raw_to_relation(
                con,
                [csv_file, xls_file],
                {"encoding": "auto", "header": True},
                "strict",
                logging.getLogger("tests.clean.duckdb_read.auto_mixed"),
            )


@pytest.mark.policy
def test_read_raw_to_relation_passes_parallel_flag(tmp_path: Path):
    input_file = tmp_path / "ok.csv"
    input_file.write_text("a;b\n1;2\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.parallel")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ";", "encoding": "utf-8", "header": True, "parallel": False},
            "strict",
            logger,
        )

        assert info.source == "strict"
        assert info.params_used["parallel"] is False


@pytest.mark.policy
def test_read_raw_to_relation_keeps_explicit_columns_unchanged(tmp_path: Path):
    input_file = tmp_path / "ok.csv"
    input_file.write_text("a;b\n1;2\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.columns")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "delim": ";",
                "encoding": "utf-8",
                "header": True,
                "columns": {"a": "VARCHAR", "b": "VARCHAR"},
            },
            "strict",
            logger,
        )

        assert info.source == "strict"
        assert info.params_used["columns"] == {"a": "VARCHAR", "b": "VARCHAR"}


@pytest.mark.policy
def test_read_raw_to_relation_strict_error_message_uses_current_config_keys(tmp_path: Path):
    input_file = tmp_path / "bad.csv"
    input_file.write_text("a;b\n1;2;3\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.strict_error")
        original_execute = duckdb_read._execute_csv_read

        def _fail_execute_csv_read(_con, _input_files, _read_cfg):
            raise RuntimeError("strict boom")

        duckdb_read._execute_csv_read = _fail_execute_csv_read

        try:
            with pytest.raises(ValueError, match="clean.read.columns.*clean.read.source"):
                duckdb_read.read_raw_to_relation(
                    con,
                    [input_file],
                    {"delim": ";", "encoding": "utf-8", "header": True},
                    "strict",
                    logger,
                )
        finally:
            duckdb_read._execute_csv_read = original_execute


@pytest.mark.policy
def test_read_raw_to_relation_handles_no_header_fixed_schema_without_extra_column(tmp_path: Path):
    input_file = tmp_path / "fixed.csv"
    input_file.write_text("A,2024,1,123,45.6\nB,2024,2,456,78.9\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.fixed_schema")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "delim": ",",
                "encoding": "utf-8",
                "header": False,
                "auto_detect": False,
                "columns": {
                    "col0": "VARCHAR",
                    "col1": "VARCHAR",
                    "col2": "VARCHAR",
                    "col3": "VARCHAR",
                    "col4": "VARCHAR",
                },
            },
            "fallback",
            logger,
        )

        rows = con.execute(
            "SELECT col0, col1, col2, col3, col4 FROM raw_input ORDER BY col0"
        ).fetchall()
        assert info.source == "strict"
        assert rows == [("A", "2024", "1", "123", "45.6"), ("B", "2024", "2", "456", "78.9")]


@pytest.mark.policy
def test_read_raw_to_relation_normalizes_short_rows_to_fixed_schema(tmp_path: Path):
    input_file = tmp_path / "ragged.csv"
    input_file.write_text("A;B;C\n1;2\n3;4;5\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.normalize_rows")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "delim": ";",
                "encoding": "utf-8",
                "header": False,
                "columns": {
                    "col0": "VARCHAR",
                    "col1": "VARCHAR",
                    "col2": "VARCHAR",
                },
                "normalize_rows_to_columns": True,
            },
            "strict",
            logger,
        )

        rows = con.execute("SELECT col0, col1, col2 FROM raw_input ORDER BY col0").fetchall()
        assert info.source == "strict"
        assert info.params_used["normalize_rows_to_columns"] is True
        assert rows == [("1", "2", None), ("3", "4", "5"), ("A", "B", "C")]


@pytest.mark.policy
def test_read_raw_to_relation_normalize_rows_skips_header_when_configured(tmp_path: Path):
    input_file = tmp_path / "ragged_header.csv"
    input_file.write_text("h0;h1;h2\n1;2\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.normalize_rows_header")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "delim": ";",
                "encoding": "utf-8",
                "header": True,
                "columns": {
                    "col0": "VARCHAR",
                    "col1": "VARCHAR",
                    "col2": "VARCHAR",
                },
                "normalize_rows_to_columns": True,
            },
            "strict",
            logger,
        )

        rows = con.execute("SELECT col0, col1, col2 FROM raw_input").fetchall()
        assert info.params_used["header"] is True
        assert rows == [("1", "2", None)]


@pytest.mark.policy
def test_read_raw_to_relation_reads_xlsx_first_sheet(tmp_path: Path):
    input_file = tmp_path / "ok.xlsx"
    pd.DataFrame(
        [
            {"Anno": 2022, "Regione": "Lazio", "Domanda": 123.4},
            {"Anno": 2022, "Regione": "Umbria", "Domanda": 56.7},
        ]
    ).to_excel(input_file, index=False)

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.xlsx")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"header": True},
            "fallback",
            logger,
        )

        rows = con.execute(
            'SELECT "Anno", "Regione", "Domanda" FROM raw_input ORDER BY "Regione"'
        ).fetchall()
        assert info.source == "excel"
        assert info.params_used["sheet_name"] == 0
        assert rows == [(2022, "Lazio", 123.4), (2022, "Umbria", 56.7)]


@pytest.mark.policy
def test_read_raw_to_relation_reads_ods_with_odf_engine(tmp_path: Path):
    """ODS (OpenDocument) read via pandas engine odf — ACI Auto-Trend e simili."""
    import pandas as pd

    pytest.importorskip("odf", reason="odfpy richiesto per scrittura/lettura ODS")
    input_file = tmp_path / "ok.ods"
    pd.DataFrame(
        [
            {"ANNO": 2022, "MESE": "GENNAIO", "UFFICIO": "ROMA", "QUANTITA": "1.600"},
            {"ANNO": 2022, "MESE": "FEBBRAIO", "UFFICIO": "TORINO", "QUANTITA": "987"},
        ]
    ).to_excel(input_file, index=False, engine="odf")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.ods")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"header": True},
            "fallback",
            logger,
        )

        rows = con.execute(
            'SELECT "ANNO", "MESE", "UFFICIO", "QUANTITA" FROM raw_input ORDER BY "MESE"'
        ).fetchall()
        assert info.source == "ods"
        assert rows == [
            (2022, "FEBBRAIO", "TORINO", "987"),
            (2022, "GENNAIO", "ROMA", "1.600"),
        ]


@pytest.mark.policy
def test_read_excel_compact_columns_rename_xlsx(tmp_path: Path):
    """policy: colonne compatto clean_name:TYPE rinominano nel path Excel/ODS.

    open-aci Auto-Trend usa columns in formato compatto su CSV e ODS:
    senza rename, raw_input terrebbe i nomi grezzi e clean.sql fallirebbe.
    """
    input_file = tmp_path / "compact.xlsx"
    pd.DataFrame(
        [
            {"ANNO": 2022, "UFFICIO PRA DI COMPETENZA": "ROMA", "QUANTITA'": "1.600"},
            {"ANNO": 2022, "UFFICIO PRA DI COMPETENZA": "TORINO", "QUANTITA'": "987"},
        ]
    ).to_excel(input_file, index=False)

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.xlsx_compact_cols")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "header": True,
                "columns": {
                    "ANNO": "anno:INTEGER",
                    "UFFICIO PRA DI COMPETENZA": "ufficio_pra:VARCHAR",
                    "QUANTITA'": "quantita:VARCHAR",
                },
            },
            "fallback",
            logger,
        )

        cols = [r[0] for r in con.execute("DESCRIBE raw_input").fetchall()]
        assert cols == ["anno", "ufficio_pra", "quantita"]
        rows = con.execute(
            "SELECT anno, ufficio_pra, quantita FROM raw_input ORDER BY ufficio_pra"
        ).fetchall()
        assert info.source == "excel"
        assert rows == [(2022, "ROMA", "1.600"), (2022, "TORINO", "987")]


@pytest.mark.policy
def test_read_excel_compact_columns_rename_ods(tmp_path: Path):
    """policy: stesso rename compatto su .ods (consumer open-aci Auto-Trend ODS)."""
    pytest.importorskip("odf", reason="odfpy richiesto per scrittura/lettura ODS")
    input_file = tmp_path / "compact.ods"
    pd.DataFrame(
        [
            {"ANNO": 2022, "UFFICIO PRA DI COMPETENZA": "ROMA", "QUANTITA'": "1.600"},
            {"ANNO": 2022, "UFFICIO PRA DI COMPETENZA": "TORINO", "QUANTITA'": "987"},
        ]
    ).to_excel(input_file, index=False, engine="odf")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.ods_compact_cols")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "header": True,
                "columns": {
                    "ANNO": "anno:INTEGER",
                    "UFFICIO PRA DI COMPETENZA": "ufficio_pra:VARCHAR",
                    "QUANTITA'": "quantita:VARCHAR",
                },
            },
            "fallback",
            logger,
        )

        cols = [r[0] for r in con.execute("DESCRIBE raw_input").fetchall()]
        assert cols == ["anno", "ufficio_pra", "quantita"]
        rows = con.execute(
            "SELECT anno, ufficio_pra, quantita FROM raw_input ORDER BY ufficio_pra"
        ).fetchall()
        assert info.source == "ods"
        assert rows == [(2022, "ROMA", "1.600"), (2022, "TORINO", "987")]


@pytest.mark.policy
def test_read_excel_mixed_numeric_string_column_registers_as_varchar(tmp_path: Path):
    """policy: colonne object miste (numeri + stringhe) si registrano come VARCHAR.

    Regression: l'export xlsx Terna Download Center termina con una riga footer
    "Applied filters: ..." nella prima colonna numerica. DuckDB deduceva INT32
    dai valori dominanti e falliva sul cast della stringa al register — anche
    quando il clean.sql filtrava gia' la riga con TRY_CAST.
    """
    input_file = tmp_path / "footer.xlsx"
    pd.DataFrame(
        [
            {"Anno": 2022, "Regione": "PIEMONTE", "Valore": 1.5},
            {"Anno": 2022, "Regione": "LAZIO", "Valore": 2.5},
            {"Anno": "Applied filters:  Year is 2022;", "Regione": None, "Valore": None},
        ]
    ).to_excel(input_file, index=False, engine="openpyxl")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.xlsx_mixed_footer")

        info = duckdb_read.read_raw_to_relation(
            con, [input_file], {"header": True}, "fallback", logger
        )

        assert info.source == "excel"
        rows = con.execute(
            'SELECT "Anno", "Regione", "Valore" FROM raw_input ORDER BY "Valore" NULLS LAST'
        ).fetchall()
        assert rows == [
            ("2022", "PIEMONTE", 1.5),
            ("2022", "LAZIO", 2.5),
            ("Applied filters:  Year is 2022;", None, None),
        ]
        types = {r[0]: r[1] for r in con.execute("DESCRIBE raw_input").fetchall()}
        assert types["Anno"] == "VARCHAR"
        assert types["Valore"] == "DOUBLE"


@pytest.mark.policy
def test_normalize_mixed_excel_columns_is_pure(tmp_path: Path):
    """policy: _normalize_mixed_excel_columns non muta il DataFrame di input."""
    from toolkit.core.read_excel import _normalize_mixed_excel_columns

    original = pd.DataFrame(
        [
            {"Anno": 2022, "Valore": 1.5},
            {"Anno": "Applied filters", "Valore": None},
        ]
    )
    snapshot = original.copy(deep=True)

    result = _normalize_mixed_excel_columns(original)

    pd.testing.assert_frame_equal(original, snapshot)
    assert result is not original
    assert list(result["Anno"]) == ["2022", "Applied filters"]


@pytest.mark.policy
def test_read_excel_source_label_uses_all_batch_suffixes(tmp_path: Path):
    """policy: source_label considera tutti i suffix del batch, non solo il primo."""
    pytest.importorskip("odf", reason="odfpy richiesto per scrittura/lettura ODS")
    xlsx = tmp_path / "a.xlsx"
    ods = tmp_path / "b.ods"
    pd.DataFrame([{"Anno": 2022, "Val": 1}]).to_excel(xlsx, index=False)
    pd.DataFrame([{"Anno": 2022, "Val": 2}]).to_excel(ods, index=False, engine="odf")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.batch_label")
        info = duckdb_read.read_raw_to_relation(
            con,
            [xlsx, ods],
            {"header": True},
            "fallback",
            logger,
        )
        assert info.source == "excel+ods"


@pytest.mark.policy
def test_read_raw_to_relation_reads_xlsx_with_explicit_sheet_and_columns(tmp_path: Path):
    input_file = tmp_path / "sheeted.xlsx"
    with pd.ExcelWriter(input_file, engine="openpyxl") as writer:
        pd.DataFrame({"skipme": ["ignore"]}).to_excel(writer, sheet_name="Other", index=False)
        pd.DataFrame([["A", 1], ["B", 2]]).to_excel(
            writer,
            sheet_name="Export",
            header=False,
            index=False,
        )

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.xlsx_sheet")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "header": False,
                "sheet_name": "Export",
                "columns": {"col0": "VARCHAR", "col1": "VARCHAR"},
            },
            "fallback",
            logger,
        )

        rows = con.execute("SELECT col0, col1 FROM raw_input ORDER BY col0").fetchall()
        assert info.source == "excel"
        assert info.params_used["sheet_name"] == "Export"
        assert info.params_used["columns"] == {"col0": "VARCHAR", "col1": "VARCHAR"}
        assert rows == [("A", 1), ("B", 2)]


@pytest.mark.policy
def test_read_raw_to_relation_reads_xls_with_xlrd_engine(tmp_path: Path):
    """Test that .xls files use the xlrd engine."""
    import xlwt

    input_file = tmp_path / "ok.xls"
    wb = xlwt.Workbook()
    ws = wb.add_sheet("Sheet1")
    ws.write(0, 0, "Anno")
    ws.write(0, 1, "Regione")
    ws.write(0, 2, "Domanda")
    ws.write(1, 0, 2022)
    ws.write(1, 1, "Lazio")
    ws.write(1, 2, 123.4)
    ws.write(2, 0, 2022)
    ws.write(2, 1, "Umbria")
    ws.write(2, 2, 56.7)
    wb.save(input_file)

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.xls")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"header": True},
            "fallback",
            logger,
        )

        rows = con.execute(
            'SELECT "Anno", "Regione", "Domanda" FROM raw_input ORDER BY "Regione"'
        ).fetchall()
        assert info.source == "excel"
        assert info.params_used["sheet_name"] == 0
        assert rows == [(2022, "Lazio", 123.4), (2022, "Umbria", 56.7)]


@pytest.mark.policy
def test_resolve_clean_read_cfg_uses_suggested_hints_in_auto_mode(tmp_path: Path):
    raw_dir = tmp_path / "raw" / "demo" / "2024"
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True)
    (profile_dir / "suggested_read.yml").write_text(
        yaml.safe_dump(
            {
                "clean": {
                    "read": {
                        "delim": ";",
                        "decimal": ",",
                        "encoding": "utf-8",
                    }
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    selection_cfg, relation_cfg, params_source = resolve_clean_read_cfg(
        raw_dir,
        {"read": {"source": "auto"}},
        logging.getLogger("tests.clean.duckdb_read.auto"),
    )

    assert selection_cfg == {}
    assert relation_cfg["delim"] == ";"
    assert relation_cfg["decimal"] == ","
    assert relation_cfg["encoding"] == "utf-8"
    assert params_source == ["defaults", "suggested"]


@pytest.mark.policy
def test_resolve_clean_read_cfg_config_overrides_win_over_suggested(tmp_path: Path):
    raw_dir = tmp_path / "raw" / "demo" / "2024"
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True)
    (profile_dir / "suggested_read.yml").write_text(
        yaml.safe_dump(
            {"clean": {"read": {"delim": ";", "decimal": ","}}},
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    _, relation_cfg, params_source = resolve_clean_read_cfg(
        raw_dir,
        {"read": {"source": "auto", "delim": "|", "decimal": "."}},
        logging.getLogger("tests.clean.duckdb_read.override"),
    )

    assert relation_cfg["delim"] == "|"
    assert relation_cfg["decimal"] == "."
    assert params_source == ["defaults", "suggested", "config_overrides"]


@pytest.mark.policy
def test_resolve_clean_read_cfg_config_only_ignores_suggested(tmp_path: Path):
    raw_dir = tmp_path / "raw" / "demo" / "2024"
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True)
    (profile_dir / "suggested_read.yml").write_text(
        yaml.safe_dump(
            {"clean": {"read": {"delim": ";", "encoding": "utf-8"}}},
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    _, relation_cfg, params_source = resolve_clean_read_cfg(
        raw_dir,
        {"read": {"source": "config_only"}},
        logging.getLogger("tests.clean.duckdb_read.config_only"),
    )

    assert relation_cfg == {"columns": None}
    assert params_source == ["defaults"]


@pytest.mark.policy
def test_filter_suggested_read_excludes_robustness_keys(tmp_path: Path):
    raw_dir = tmp_path / "raw" / "demo" / "2024"
    profile_dir = raw_dir / "_profile"
    profile_dir.mkdir(parents=True)
    (profile_dir / "suggested_read.yml").write_text(
        yaml.safe_dump(
            {
                "clean": {
                    "read": {
                        "delim": ";",
                        "encoding": "utf-8",
                        "ignore_errors": True,
                        "null_padding": True,
                        "strict_mode": False,
                        "sample_size": -1,
                    }
                }
            },
            sort_keys=False,
        ),
        encoding="utf-8",
    )

    _, relation_cfg, _ = resolve_clean_read_cfg(
        raw_dir,
        {"read": {"source": "auto"}},
        logging.getLogger("tests.clean.duckdb_read.filter"),
    )

    assert relation_cfg["delim"] == ";"
    assert relation_cfg["encoding"] == "utf-8"
    assert "ignore_errors" not in relation_cfg
    assert "null_padding" not in relation_cfg
    assert "strict_mode" not in relation_cfg
    assert "sample_size" not in relation_cfg


@pytest.mark.policy
def test_read_raw_to_relation_with_thousands_separator(tmp_path: Path):
    """DuckDB read_csv respects decimal=',' + thousands='.'.

    CSV con separatore migliaia "." e decimale ",".
    1.234,56 deve essere letto come 1234.56 (non 1.234).
    """
    input_file = tmp_path / "thousands.csv"
    input_file.write_text("id;val\n1;1.234,56\n2;7.890,12\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.thousands")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ";", "encoding": "utf-8", "header": True, "decimal": ",", "thousands": "."},
            "strict",
            logger,
        )

        assert info.params_used["decimal"] == ","
        assert info.params_used["thousands"] == "."
        rows = con.execute("SELECT id, val FROM raw_input ORDER BY id").fetchall()
        assert rows == [(1, 1234.56), (2, 7890.12)], f"got {rows}"


@pytest.mark.contract
def test_read_raw_to_relation_injects_column_from_multiple_sources(tmp_path: Path):
    """inject_column aggiunge colonna fissa per ogni source prima dell'unione."""
    file_a = tmp_path / "reg_a.csv"
    file_a.write_text("id,nome,valore\n1,Sanità,1500\n2,Istruzione,2200\n", encoding="utf-8")
    file_b = tmp_path / "reg_b.csv"
    file_b.write_text("id,nome,valore\n1,Sanità,900\n3,Trasporti,700\n", encoding="utf-8")

    from toolkit.core.input_file import RawInputFile

    inputs = [
        RawInputFile(path=file_a, inject_column={"cod_regione": "13"}),
        RawInputFile(path=file_b, inject_column={"cod_regione": "14"}),
    ]

    logger = logging.getLogger("tests.clean.duckdb_read.inject")
    with safe_connect() as con:
        info = duckdb_read.read_raw_to_relation(
            con, inputs, {"delim": ",", "encoding": "utf-8"}, "fallback", logger
        )
        rows = con.execute(
            "SELECT cod_regione, nome FROM raw_input ORDER BY cod_regione, nome"
        ).fetchall()
        assert rows == [
            ("13", "Istruzione"),
            ("13", "Sanità"),
            ("14", "Sanità"),
            ("14", "Trasporti"),
        ], f"Unexpected rows: {rows}"
        assert "inject_column" in info.params_used
        assert info.params_used["inject_column"]["cod_regione"]["reg_a.csv"] == "13"
        assert info.params_used["inject_column"]["cod_regione"]["reg_b.csv"] == "14"


@pytest.mark.contract
def test_read_raw_to_relation_inject_column_without_columns_cfg(tmp_path: Path):
    """inject_column funziona anche senza clean.read.columns configurato."""
    file_a = tmp_path / "data_a.csv"
    file_a.write_text("x,y\n1,2\n3,4\n", encoding="utf-8")
    file_b = tmp_path / "data_b.csv"
    file_b.write_text("x,y\n5,6\n", encoding="utf-8")

    from toolkit.core.input_file import RawInputFile

    inputs = [
        RawInputFile(path=file_a, inject_column={"fonte": "A"}),
        RawInputFile(path=file_b, inject_column={"fonte": "B"}),
    ]

    logger = logging.getLogger("tests.clean.duckdb_read.inject")
    with safe_connect() as con:
        duckdb_read.read_raw_to_relation(
            con, inputs, {"delim": ",", "encoding": "utf-8"}, "fallback", logger
        )
        rows = con.execute("SELECT fonte, x, y FROM raw_input ORDER BY fonte, x").fetchall()
        assert rows == [
            ("A", 1, 2),
            ("A", 3, 4),
            ("B", 5, 6),
        ], f"Unexpected rows: {rows}"


@pytest.mark.policy
def test_read_raw_to_relation_plain_path_no_inject_still_works(tmp_path: Path):
    """Senza inject_column, list[Path] funziona ancora (backward compat)."""
    input_file = tmp_path / "simple.csv"
    input_file.write_text("a,b\n1,2\n3,4\n", encoding="utf-8")

    logger = logging.getLogger("tests.clean.duckdb_read.backward")
    with safe_connect() as con:
        info = duckdb_read.read_raw_to_relation(
            con, [input_file], {"delim": ",", "encoding": "utf-8"}, "fallback", logger
        )
        rows = con.execute("SELECT * FROM raw_input ORDER BY a").fetchall()
        assert rows == [(1, 2), (3, 4)]
        assert "inject_column" not in info.params_used


@pytest.mark.policy
def test_dateformat_parses_non_iso_date_format(tmp_path: Path):
    """dateformat permette di parsare formati data non ISO.

    ``01.02.2023`` con separatore punto non è riconosciuto da DuckDB
    senza dateformat esplicito. Con ``dateformat=%d.%m.%Y`` deve diventare
    1 febbraio 2023.
    """
    import datetime

    input_file = tmp_path / "date_dot.csv"
    input_file.write_text("data;valore\n01.02.2023;100\n15.08.2024;200\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.dateformat_dot")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ";", "encoding": "utf-8", "header": True, "dateformat": "%d.%m.%Y"},
            "strict",
            logger,
        )

        assert info.params_used["dateformat"] == "%d.%m.%Y"

        rows = con.execute("SELECT data, valore FROM raw_input ORDER BY valore").fetchall()
        assert len(rows) == 2

        data_100 = rows[0][0]
        data_200 = rows[1][0]

        if isinstance(data_100, datetime.date):
            assert data_100 == datetime.date(2023, 2, 1), (
                f"01.02.2023 con dateformat=%d.%m.%Y dovrebbe essere 1-febbraio, ottenuto {data_100}"
            )
            assert data_200 == datetime.date(2024, 8, 15), (
                f"15.08.2024 con dateformat=%d.%m.%Y dovrebbe essere 15-agosto, ottenuto {data_200}"
            )
        else:
            data_100_str = str(data_100)
            data_200_str = str(data_200)
            assert "2023-02-01" in data_100_str or data_100_str == "2023-02-01", (
                f"01.02.2023 con dateformat=%d.%m.%Y dovrebbe diventare 2023-02-01, ottenuto {data_100}"
            )
            assert "2024-08-15" in data_200_str or data_200_str == "2024-08-15", (
                f"15.08.2024 con dateformat=%d.%m.%Y dovrebbe diventare 2024-08-15, ottenuto {data_200}"
            )


@pytest.mark.policy
def test_dateformat_disambiguates_dmy_vs_mdy(tmp_path: Path):
    """dateformat controlla l'interpretazione di date ambigue.

    ``02/01/2023`` è ambiguo tra dd/mm (2 gennaio) e mm/dd (1 febbraio).
    Con ``dateformat=%d/%m/%Y`` deve essere 2 gennaio 2023.
    """
    import datetime

    input_file = tmp_path / "date_ambiguous.csv"
    input_file.write_text("data\n02/01/2023\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.dateformat_ambiguous")

        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ",", "encoding": "utf-8", "header": True, "dateformat": "%d/%m/%Y"},
            "strict",
            logger,
        )

        assert info.params_used["dateformat"] == "%d/%m/%Y"

        rows = con.execute("SELECT data FROM raw_input").fetchall()
        assert len(rows) == 1

        data = rows[0][0]
        if isinstance(data, datetime.date):
            assert data == datetime.date(2023, 1, 2), (
                f"02/01/2023 con dateformat=%d/%m/%Y dovrebbe essere 2-gennaio, ottenuto {data}"
            )
        else:
            data_str = str(data)
            assert data_str in ("2023-01-02", "02/01/2023"), (
                f"02/01/2023 con dateformat=%d/%m/%Y dovrebbe normalizzarsi "
                f"a 2-gennaio, ottenuto {data}"
            )


@pytest.mark.pure_unit
def test_build_raw_input_map_with_inject():
    """build_raw_input_map costruisce la mappa filename→inject_column da dict config."""
    from toolkit.core.input_file import build_raw_input_map

    sources = [
        {"name": "src_a", "args": {"filename": "data_a.csv"}, "inject_column": {"regione": "13"}},
        {
            "name": "src_b",
            "args": {"filename": "data_b.csv"},
            "inject_column": {"regione": "14", "fonte": "B"},
        },
        {"name": "src_c", "args": {"filename": "data_c.csv"}},  # senza inject
    ]
    result = build_raw_input_map(sources, 2026)
    assert result == {
        "data_a.csv": {"regione": "13"},
        "data_b.csv": {"regione": "14", "fonte": "B"},
        "data_c.csv": None,
    }


@pytest.mark.pure_unit
def test_build_raw_input_map_empty():
    """build_raw_input_map con lista vuota o None restituisce {}."""
    from toolkit.core.input_file import build_raw_input_map

    assert build_raw_input_map(None, 2026) == {}
    assert build_raw_input_map([], 2026) == {}


@pytest.mark.pure_unit
def test_build_raw_input_map_year_placeholder():
    """build_raw_input_map risolve {year} nel filename."""
    from toolkit.core.input_file import build_raw_input_map

    sources = [
        {"name": "src", "args": {"filename": "data_{year}.csv"}, "inject_column": {"regione": "01"}}
    ]
    result = build_raw_input_map(sources, 2026)
    assert "data_2026.csv" in result
    assert "data_{year}.csv" not in result


@pytest.mark.pure_unit
def test_enrich_input_files():
    """enrich_input_files abbina path a inject_column tramite filename."""
    from toolkit.core.input_file import enrich_input_files
    from pathlib import Path

    sources = [
        {"name": "src_a", "args": {"filename": "alfa.csv"}, "inject_column": {"fonte": "A"}},
        {"name": "src_b", "args": {"filename": "beta.csv"}, "inject_column": {"fonte": "B"}},
        {"name": "src_c", "args": {"filename": "gamma.csv"}},
    ]
    paths = [
        Path("/data/alfa.csv"),
        Path("/data/beta.csv"),
        Path("/data/gamma.csv"),
        Path("/data/delta.csv"),
    ]
    enriched = enrich_input_files(paths, sources, 2026)

    assert len(enriched) == 4
    assert enriched[0].inject_column == {"fonte": "A"}
    assert enriched[1].inject_column == {"fonte": "B"}
    assert enriched[2].inject_column is None  # src_c senza inject
    assert enriched[3].inject_column is None  # delta.csv non in sources
    assert enriched[0].path.name == "alfa.csv"


@pytest.mark.contract
def test_parquet_inject_column_escapes_apostrophe(tmp_path: Path):
    """inject_column su parquet: valori con apostrofo non rompono la query."""
    with safe_connect() as con:
        file_a = tmp_path / "reg_a.parquet"
        con.execute(
            "COPY (SELECT 1 AS id, 10 AS val UNION ALL SELECT 2, 20) TO ? (FORMAT PARQUET)",
            [str(file_a)],
        )
        file_b = tmp_path / "reg_b.parquet"
        con.execute(
            "COPY (SELECT 3 AS id, 30 AS val) TO ? (FORMAT PARQUET)",
            [str(file_b)],
        )

    from toolkit.core.input_file import RawInputFile

    inputs = [
        RawInputFile(path=file_a, inject_column={"nome": "L'Aquila", "regione": "Abruzzo"}),
        RawInputFile(
            path=file_b, inject_column={"nome": "Valle d'Aosta", "regione": "Valle d'Aosta"}
        ),
    ]

    logger = logging.getLogger("tests.clean.duckdb_read.inject_parquet")
    with safe_connect() as con:
        info = duckdb_read.read_raw_to_relation(con, inputs, None, "fallback", logger)
        rows = con.execute("SELECT nome, regione, id FROM raw_input ORDER BY nome, id").fetchall()
        assert rows == [
            ("L'Aquila", "Abruzzo", 1),
            ("L'Aquila", "Abruzzo", 2),
            ("Valle d'Aosta", "Valle d'Aosta", 3),
        ], f"Unexpected rows: {rows}"
        assert "inject_column" in info.params_used


@pytest.mark.contract
def test_parquet_multi_file_different_schema_unions_by_name(tmp_path: Path):
    """Due parquet con schemi diversi nella stessa view raw: unione per nome.

    Regressione: il ramo multi-file usava ``read_parquet([...])`` senza
    ``union_by_name``, che su schemi diversi fallisce con "schema mismatch in
    glob". Serve ai dataset che uniscono due export della stessa fonte con
    colonne diverse (es. serie storica + anno corrente). Senza il fix la view
    non si crea affatto.
    """
    with safe_connect() as con:
        corrente = tmp_path / "corrente.parquet"
        con.execute(
            "COPY (SELECT 1 AS id, '2026-01-01' AS reftime, 'NO2' AS agente, 10.0 AS value) "
            "TO ? (FORMAT PARQUET)",
            [str(corrente)],
        )
        storico = tmp_path / "storico.parquet"
        con.execute(
            "COPY (SELECT 'NO2' AS agente, '2019-01-01' AS data_inizio, 20.0 AS valore, 'ug/m3' AS um) "
            "TO ? (FORMAT PARQUET)",
            [str(storico)],
        )

    from toolkit.core.input_file import RawInputFile

    inputs = [RawInputFile(path=corrente), RawInputFile(path=storico)]

    logger = logging.getLogger("tests.clean.duckdb_read.parquet_multi_schema")
    with safe_connect() as con:
        duckdb_read.read_raw_to_relation(con, inputs, None, "fallback", logger)
        columns = {row[0] for row in con.execute("DESCRIBE SELECT * FROM raw_input").fetchall()}
        assert {"id", "reftime", "agente", "value", "data_inizio", "valore", "um"} <= columns, (
            f"Colonne mancanti nella union: {columns}"
        )
        rows = con.execute(
            "SELECT agente, value, valore, um FROM raw_input ORDER BY agente, value"
        ).fetchall()
        assert rows == [("NO2", 10.0, None, None), ("NO2", None, 20.0, "ug/m3")], (
            f"Unexpected rows: {rows}"
        )


@pytest.mark.regression
def test_load_suggested_read_raw_profile_wins_over_suggested_yml(tmp_path: Path):
    """Con entrambi raw_profile.json (con decimal) e suggested_read.yml (senza decimal)
    presenti, raw_profile.json deve vincere: decimal deve essere presente."""
    profile_dir = tmp_path / "_profile"
    profile_dir.mkdir(parents=True)

    # suggested_read.yml — versione POVERA, senza decimal
    (profile_dir / "suggested_read.yml").write_text(
        yaml.dump({"clean": {"read": {"delim": ";", "encoding": "utf-8"}}}),
        encoding="utf-8",
    )

    # raw_profile.json — versione RICCA, con decimal
    (profile_dir / "raw_profile.json").write_text(
        __import__("json").dumps(
            {
                "delim_suggested": ";",
                "encoding_suggested": "utf-8",
                "decimal_suggested": ",",
                "skip_suggested": 0,
                "robust_read_suggested": False,
                "date_raw_values": {},
            }
        ),
        encoding="utf-8",
    )

    result = load_suggested_read(tmp_path)

    assert result is not None, "load_suggested_read deve restituire un dict"
    assert result.get("decimal") == ",", (
        f"Decimal deve venire da raw_profile.json, got: {result.get('decimal')}"
    )
    assert result.get("delim") == ";"
    assert result.get("encoding") == "utf-8"


@pytest.mark.policy
def test_read_raw_to_relation_warns_when_all_varchar_and_columns_together(
    tmp_path: Path, caplog
) -> None:
    """all_varchar + columns: DuckDB usa solo `columns`, il toolkit avvisa.

    Le due opzioni sono alternative: `columns` definisce lo schema e
    `all_varchar` viene ignorato silenziosamente da DuckDB. Meglio dirlo.
    """
    input_file = tmp_path / "both.csv"
    input_file.write_text("a;b\n1;2\n", encoding="utf-8")

    logger = logging.getLogger("tests.clean.duckdb_read.all_varchar_columns")
    with safe_connect() as con, caplog.at_level(logging.WARNING, logger=logger.name):
        duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {
                "delim": ";",
                "encoding": "utf-8",
                "header": True,
                "all_varchar": True,
                "columns": {"a": "VARCHAR", "b": "VARCHAR"},
            },
            "strict",
            logger,
        )

    messages = [r.getMessage() for r in caplog.records]
    assert any("all_varchar" in m and "columns" in m for m in messages), messages


@pytest.mark.regression
def test_read_raw_to_relation_robust_handles_quoted_newlines(tmp_path: Path):
    """Un CSV con testo multiriga deve leggersi in read_mode=robust.

    DuckDB rifiuta il parallel scanner insieme a null_padding quando il file
    ha quoted newlines: robust_preset deve disattivare il parallelismo.
    Regressione pipeline open-politica (camera_sindisp leg 14).
    """
    input_file = tmp_path / "quoted.csv"
    input_file.write_text(
        'id,text\n1,"line one\nline two"\n2,short\n',
        encoding="utf-8",
    )

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.quoted_newlines")
        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"delim": ",", "encoding": "utf-8", "header": True},
            "robust",
            logger,
        )
        rows = con.execute("SELECT * FROM raw_input ORDER BY id").fetchall()

    assert info.source == "robust"
    assert info.params_used["parallel"] is False
    assert info.params_used["strict_mode"] is True
    assert rows[0] == (1, "line one\nline two")
    assert rows[1] == (2, "short")


@pytest.mark.contract
def test_read_with_normalized_columns_and_inject_column(tmp_path: Path):
    """Schema dichiarato + colonna iniettata: le due opzioni ora convivono.

    Riproduce il caso OpenBDAP: tre fonti con colonne diverse, una sola
    disponibile per un certo anno. Con lo schema dichiarato le colonne assenti
    diventano NULL; ``inject_column`` deve continuare a marcare la fonte.
    """
    dlb = tmp_path / "dlb.csv"
    dlb.write_text("a,quota\n1,10\n", encoding="utf-8")
    rnd = tmp_path / "rnd.csv"
    rnd.write_text("a,stanziamento\n2,20\n", encoding="utf-8")

    inputs = [
        RawInputFile(path=dlb, inject_column={"fase_codice": "DLB"}),
        RawInputFile(path=rnd, inject_column={"fase_codice": "RND"}),
    ]
    read_cfg = {
        "columns": {"a": "VARCHAR", "quota": "VARCHAR", "stanziamento": "VARCHAR"},
        "normalize_rows_to_columns": True,
        "align_by_header": True,
        "header": True,
        "delim": ",",
        "encoding": "utf-8",
    }

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.normalized_inject")
        info = duckdb_read.read_raw_to_relation(con, inputs, read_cfg, "fallback", logger)
        rows = con.execute(
            "SELECT fase_codice, a, quota, stanziamento FROM raw_input ORDER BY a"
        ).fetchall()

    assert rows == [("DLB", "1", "10", None), ("RND", "2", None, "20")]
    assert info.params_used["inject_column"]["fase_codice"]["dlb.csv"] == "DLB"


@pytest.mark.contract
def test_ignore_errors_reports_rejected_rows(tmp_path: Path):
    """B4: ignore_errors scarta righe in silenzio → il read deve riportarle.

    CSV con 5 righe dati, 2 malformate (una corta, una lunga): la lettura
    tollerante ne legge 3 e deve esporre ``rejected_rows`` = 2 con i motivi.
    """
    input_file = tmp_path / "dirty.csv"
    input_file.write_text(
        "a,b,c\n1,2,3\n4,5\n6,7,8\n9,10,11,12\n13,14,15\n",
        encoding="utf-8",
    )

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.rejects")
        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"header": True, "ignore_errors": True},
            "fallback",
            logger,
        )
        kept = con.execute("SELECT count(*) FROM raw_input").fetchone()[0]

    assert kept == 3
    assert info.params_used["rejected_rows"] == 2
    assert info.params_used["reject_reasons"] == {"MISSING COLUMNS": 1, "TOO MANY COLUMNS": 1}


@pytest.mark.contract
def test_clean_read_without_ignore_errors_has_no_reject_report(tmp_path: Path):
    """Senza ignore_errors non c'e' nulla da riportare (nessun reject)."""
    input_file = tmp_path / "clean.csv"
    input_file.write_text("a,b,c\n1,2,3\n4,5,6\n", encoding="utf-8")

    with safe_connect() as con:
        logger = logging.getLogger("tests.clean.duckdb_read.no_rejects")
        info = duckdb_read.read_raw_to_relation(
            con,
            [input_file],
            {"header": True},
            "fallback",
            logger,
        )

    assert "rejected_rows" not in info.params_used
