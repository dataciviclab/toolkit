"""Selezione dei fogli Excel: esatto, glob case-insensitive, lista con concat."""

from __future__ import annotations

from pathlib import Path

import pytest

from toolkit.core.read_excel import SHEET_NAME_COLUMN, _load_excel_frame

pd = pytest.importorskip("pandas")
pytest.importorskip("openpyxl")

pytestmark = pytest.mark.contract


def _workbook(tmp_path: Path, sheets: dict[str, dict[str, list]]) -> Path:
    path = tmp_path / "test.xlsx"
    with pd.ExcelWriter(path) as writer:
        for name, columns in sheets.items():
            pd.DataFrame(columns).to_excel(writer, sheet_name=name, index=False)
    return path


def test_sheet_name_esatto_case_insensitive(tmp_path: Path) -> None:
    """`data` trova `Data` (i portali alternano maiuscole tra file)."""
    path = _workbook(
        tmp_path,
        {"Data": {"a": [1, 2]}, "Altro": {"b": [9]}},
    )

    df, params = _load_excel_frame(path, {"sheet_name": "data"})

    assert list(df.columns) == ["a"]
    assert len(df) == 2
    assert params["sheets"] == ["Data"]
    assert params["concat_sheets"] is False


def test_sheet_name_glob_match_unico(tmp_path: Path) -> None:
    path = _workbook(
        tmp_path,
        {"1 - tutti i codici": {"a": [1]}, "Guida": {"b": [2]}},
    )

    df, params = _load_excel_frame(path, {"sheet_name": "*tutti i codici*"})

    assert list(df.columns) == ["a"]
    assert params["sheets"] == ["1 - tutti i codici"]


def test_sheet_name_glob_ambiguo_e_errore(tmp_path: Path) -> None:
    path = _workbook(
        tmp_path,
        {"dati 2023": {"a": [1]}, "dati 2024": {"a": [2]}},
    )

    with pytest.raises(ValueError, match="match unico"):
        _load_excel_frame(path, {"sheet_name": "dati 20*"})


def test_sheet_name_inesistente_elenca_i_fogli(tmp_path: Path) -> None:
    path = _workbook(tmp_path, {"Data": {"a": [1]}})

    with pytest.raises(ValueError, match="nessun foglio corrisponde.*Data"):
        _load_excel_frame(path, {"sheet_name": "Boh"})


def test_lista_concatena_e_espone_sheet_name(tmp_path: Path) -> None:
    """Quattro fogli omogenei → una tabella con la provenienza per riga."""
    path = _workbook(
        tmp_path,
        {
            "Tribunali": {"anno": [2023], "x": [1]},
            "Corti d'Appello": {"anno": [2024], "x": [2]},
        },
    )

    df, params = _load_excel_frame(path, {"sheet_name": ["Tribunali", "Corti d'Appello"]})

    assert params["concat_sheets"] is True
    assert params["sheets"] == ["Tribunali", "Corti d'Appello"]
    assert list(df[SHEET_NAME_COLUMN]) == ["Tribunali", "Corti d'Appello"]
    assert list(df["anno"]) == [2023, 2024]


def test_lista_con_glob_concatena_tutti_i_match(tmp_path: Path) -> None:
    path = _workbook(
        tmp_path,
        {"dati 2023": {"a": [1]}, "dati 2024": {"a": [2]}, "note": {"a": [9]}},
    )

    df, params = _load_excel_frame(path, {"sheet_name": ["dati *"]})

    assert params["sheets"] == ["dati 2023", "dati 2024"]
    assert list(df["a"]) == [1, 2]


def test_lista_con_schema_diverso_unione_colonne(tmp_path: Path) -> None:
    path = _workbook(
        tmp_path,
        {"uno": {"a": [1]}, "due": {"b": [2]}},
    )

    df, _params = _load_excel_frame(path, {"sheet_name": ["uno", "due"]})

    assert set(df.columns) == {"a", "b", SHEET_NAME_COLUMN}
    assert df["a"].isna().sum() == 1
    assert df["b"].isna().sum() == 1


def test_indice_foglio(tmp_path: Path) -> None:
    path = _workbook(tmp_path, {"primo": {"a": [1]}, "secondo": {"b": [2]}})

    df, params = _load_excel_frame(path, {"sheet_name": 1})

    assert list(df.columns) == ["b"]
    assert params["sheets"] == ["secondo"]


def test_lista_vuota_e_errore(tmp_path: Path) -> None:
    path = _workbook(tmp_path, {"Data": {"a": [1]}})

    with pytest.raises(ValueError, match="lista di fogli è vuota"):
        _load_excel_frame(path, {"sheet_name": []})


def test_columns_rinominati_su_ogni_foglio(tmp_path: Path) -> None:
    path = _workbook(
        tmp_path,
        {"uno": {"A": [1]}, "due": {"A": [2]}},
    )

    df, _params = _load_excel_frame(
        path,
        {"sheet_name": ["uno", "due"], "columns": {"a": "VARCHAR"}},
    )

    assert "a" in df.columns
    assert list(df["a"]) == [1, 2]


def test_source_file_e_inject_column_su_excel(tmp_path: Path) -> None:
    """Excel espone `__source_file` e `inject_column` come il path CSV."""
    import logging

    import duckdb

    from toolkit.core.input_file import RawInputFile
    from toolkit.core.read_excel import _execute_excel_read

    sicid = tmp_path / "sicid.xlsx"
    siecic = tmp_path / "siecic.xlsx"
    pd.DataFrame({"Sede": ["Roma"]}).to_excel(sicid, index=False)
    pd.DataFrame({"Tribunale": ["Milano"]}).to_excel(siecic, index=False)

    files = [
        RawInputFile(path=sicid, inject_column={"registro": "SICID"}),
        RawInputFile(path=siecic, inject_column={"registro": "SIECIC"}),
    ]
    con = duckdb.connect()
    info = _execute_excel_read(
        con,
        files,
        {"header": True, "source_file": True},
        logger=logging.getLogger("tests.read_excel.source_inject"),
    )

    rows = con.execute(
        'SELECT registro, "__source_file" FROM raw_input ORDER BY registro'
    ).fetchall()
    assert rows == [("SICID", "sicid.xlsx"), ("SIECIC", "siecic.xlsx")]
    assert info["params_used"]["source_file"] is True
    assert info["params_used"]["inject_column"] == {
        "registro": {"sicid.xlsx": "SICID", "siecic.xlsx": "SIECIC"}
    }


def test_keep_default_na_false_preserva_celle_na(tmp_path: Path) -> None:
    """`NA` è un codice valido (Napoli): pandas lo tratterebbe come NULL."""
    path = tmp_path / "province.xlsx"
    pd.DataFrame({"sigla": ["NA", "RM"], "x": [1, 2]}).to_excel(path, index=False)

    default, _ = _load_excel_frame(path, {})
    assert default["sigla"].isna().sum() == 1

    preservato, params = _load_excel_frame(path, {"keep_default_na": False})
    assert list(preservato["sigla"]) == ["NA", "RM"]
    assert params["keep_default_na"] is False
