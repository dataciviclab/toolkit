"""Tests for the standard DuckDB macros in ``macros.sql``.

Le macro sono caricate automaticamente dal layer CLEAN. Questi test
verificano il comportamento di ogni macro direttamente via DuckDB,
usando lo stesso meccanismo di caricamento del runtime.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lab_connectors.duckdb import safe_connect

_MACROS_PATH = Path(__file__).parent.parent / "toolkit" / "sql" / "macros.sql"
_MACROS_SQL = _MACROS_PATH.read_text(encoding="utf-8")

pytestmark = pytest.mark.pure_unit


# ===========================================================================
# Package data: le macro devono essere distribuibili via wheel
# ===========================================================================


class TestPackageData:
    """Contratto: macros.sql e' incluso nel package toolkit (package data).

    Fallisce se il wheel non include ``toolkit/sql/macros.sql``.
    """

    def test_macros_file_exists_at_source(self) -> None:
        """Il file esiste nel sorgente (sviluppo / editable install)."""
        assert _MACROS_PATH.exists(), (
            f"macros.sql non trovato in {_MACROS_PATH}. "
            "Serve: pip install -e . per editable install"
        )

    def test_macros_file_accessible_via_importlib(self) -> None:
        """Verifica che macros.sql sia accessibile come resource package.

        Questo e' il path che usa il runtime se il toolkit e' installato.
        """
        try:
            from importlib.resources import files as resources_files
        except ImportError:
            resources_files = None  # Python <3.9 compat

        if resources_files is not None:
            try:
                pkg_files = resources_files("toolkit")
                macros = pkg_files / "sql" / "macros.sql"
                assert macros.exists(), (
                    "importlib.resources non trova macros.sql in toolkit/sql/. "
                    "Verifica [tool.setuptools.package_data] in pyproject.toml: "
                    "toolkit = ['sql/*.sql']"
                )
            except (ModuleNotFoundError, TypeError):
                pass  # toolkit non installato come package (es. test sviluppo)


# ===========================================================================
# normalize_italian_number
# ===========================================================================


class TestNormalizeItalianNumber:
    """Contratto: converte numero formato italiano (1.234,56 → 1234.56)."""

    def test_simple_integer(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('1234')").fetchone()
        assert result[0] == 1234.0

    def test_thousands_and_comma(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('1.234,56')").fetchone()
        assert result[0] == 1234.56

    def test_comma_decimal_only(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('1234,56')").fetchone()
        assert result[0] == 1234.56

    def test_large_thousands(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('12.345.678')").fetchone()
        assert result[0] == 12345678.0

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number(NULL)").fetchone()
        assert result[0] is None

    def test_non_numeric_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('abc')").fetchone()
        assert result[0] is None

    def test_empty_string_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_number('')").fetchone()
        assert result[0] is None


# ===========================================================================
# normalize_italian_integer
# ===========================================================================


class TestNormalizeItalianInteger:
    """Contratto: come normalize_italian_number ma restituisce INTEGER.

    DuckDB CAST(DOUBLE AS INTEGER) arrotonda (non tronca).
    """

    def test_simple_integer(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_integer('1234')").fetchone()
        assert result[0] == 1234

    def test_with_thousands(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_integer('1.234')").fetchone()
        assert result[0] == 1234

    def test_comma_rounds_down(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_integer('5.432,10')").fetchone()
        assert result[0] == 5432

    def test_comma_rounds_up(self) -> None:
        """CAST(DOUBLE AS INTEGER) arrotonda all'intero piu' vicino."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_integer('5.432,90')").fetchone()
        assert result[0] == 5433

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_italian_integer(NULL)").fetchone()
        assert result[0] is None


# ===========================================================================
# Guardia anti-sniff: le macro normalize_italian_* falliscono su input non VARCHAR
# ===========================================================================


class TestNormalizeItalianRejectsNonVarchar:
    """Contratto: le macro accettano solo VARCHAR.

    Con ``clean.read.source=auto`` lo sniffing di DuckDB puo' tipizzare DOUBLE
    una colonna di numeri italiani (es. "121.330" e' un float valido) e la macro
    corromperebbe il valore (×10 / ÷10). Il valore originale e' gia' perso al
    momento della chiamata, quindi la macro deve fallire forte invece di
    restituire un numero sbagliato.
    """

    @pytest.mark.parametrize(
        "macro", ["normalize_italian_number", "normalize_italian_integer", "remove_dot_thousands"]
    )
    def test_double_raises(self, macro: str) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            with pytest.raises(Exception, match="invece di VARCHAR"):
                con.execute(f"SELECT {macro}(121.33::DOUBLE)").fetchone()

    @pytest.mark.parametrize(
        "macro", ["normalize_italian_number", "normalize_italian_integer", "remove_dot_thousands"]
    )
    def test_decimal_with_scale_raises(self, macro: str) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            with pytest.raises(Exception, match="invece di VARCHAR"):
                con.execute(f"SELECT {macro}(121.33::DECIMAL(10,2))").fetchone()

    @pytest.mark.parametrize(
        "macro", ["normalize_italian_number", "normalize_italian_integer", "remove_dot_thousands"]
    )
    def test_varchar_still_works(self, macro: str) -> None:
        """Il percorso normale (VARCHAR) resta invariato."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute(f"SELECT {macro}('121.330')").fetchone()
        assert result[0] == 121330

    @pytest.mark.parametrize(
        "macro", ["normalize_italian_number", "normalize_italian_integer", "remove_dot_thousands"]
    )
    def test_integer_input_is_not_rejected(self, macro: str) -> None:
        """INTEGER/BIGINT non perdono informazione → nessun falso positivo."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute(f"SELECT {macro}(1234)").fetchone()
        assert result[0] == 1234

    def test_double_column_raises_end_to_end(self) -> None:
        """Scenario reale: read_csv con source=auto tipizza DOUBLE → la macro fallisce."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            con.execute("""
                CREATE TABLE sniffed AS SELECT * FROM (VALUES
                    ('Lazio', '121.330'), ('Molise', '3.220')
                ) AS t(regione, frequenza)
            """)
            # Simula l'effetto dello sniffing: la colonna diventa DOUBLE.
            con.execute(
                "CREATE TABLE sniffed_d AS SELECT regione, frequenza::DOUBLE AS frequenza FROM sniffed"
            )
            with pytest.raises(Exception, match="invece di VARCHAR"):
                con.execute("SELECT normalize_italian_integer(frequenza) FROM sniffed_d").fetchall()


# ===========================================================================
# decode_flag
# ===========================================================================


class TestDecodeFlag:
    """Contratto: decode_flag(val, yes_value) → BOOLEAN."""

    def test_yes_matches(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag('X', 'X')").fetchone()
        assert result[0] is True

    def test_no_mismatch(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag('', 'X')").fetchone()
        assert result[0] is False

    def test_different_yes_value(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag('S', 'S')").fetchone()
        assert result[0] is True

    def test_case_sensitive_default(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag('x', 'X')").fetchone()
        assert result[0] is False

    def test_trim_applied(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag(' X ', 'X')").fetchone()
        assert result[0] is True

    def test_null_val_returns_false(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT decode_flag(NULL, 'X')").fetchone()
        assert result[0] is False


# ===========================================================================
# normalize_string
# ===========================================================================


class TestNormalizeString:
    """Contratto: TRIM + stringa vuota → NULL."""

    def test_trim(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_string('  hello  ')").fetchone()
        assert result[0] == "hello"

    def test_empty_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_string('')").fetchone()
        assert result[0] is None

    def test_whitespace_only_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_string('   ')").fetchone()
        assert result[0] is None

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT normalize_string(NULL)").fetchone()
        assert result[0] is None


# ===========================================================================
# cast_int
# ===========================================================================


class TestCastInt:
    """Contratto: TRY_CAST(val AS INTEGER)."""

    def test_integer_string(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_int('123')").fetchone()
        assert result[0] == 123

    def test_integer_value(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_int(456)").fetchone()
        assert result[0] == 456

    def test_non_numeric_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_int('abc')").fetchone()
        assert result[0] is None

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_int(NULL)").fetchone()
        assert result[0] is None


# ===========================================================================
# cast_double
# ===========================================================================


class TestCastDouble:
    """Contratto: TRY_CAST(val AS DOUBLE)."""

    def test_integer_string(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_double('123')").fetchone()
        assert result[0] == 123.0

    def test_decimal_string(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_double('123.45')").fetchone()
        assert result[0] == 123.45

    def test_non_numeric_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_double('abc')").fetchone()
        assert result[0] is None

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT cast_double(NULL)").fetchone()
        assert result[0] is None


# ===========================================================================
# remove_dot_thousands
# ===========================================================================


class TestRemoveDotThousands:
    """Contratto: rimuove punti migliaia da interi SOLO.

    ATTENZIONE: rimuove TUTTI i punti. Non usare su numeri con
    separatore decimale standard (usa cast_double) o italiano
    (usa normalize_italian_number).
    """

    def test_simple_thousands(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT remove_dot_thousands('1.234')").fetchone()
        assert result[0] == 1234.0

    def test_multiple_thousands(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT remove_dot_thousands('1.234.567')").fetchone()
        assert result[0] == 1234567.0

    def test_standard_decimal_gets_mangled(self) -> None:
        """Precondizione: non usare su numeri con punto decimale standard
        — il punto viene rimosso e il risultato e' sbagliato.
        Per questi usa cast_double o normalize_italian_number."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            # 1234.56 → rimuove TUTTI i punti → 123456.0 (volutamente SBAGLIATO)
            result = con.execute("SELECT remove_dot_thousands('1234.56')").fetchone()
        assert result[0] == 123456.0

    def test_plain_integer(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT remove_dot_thousands('1234')").fetchone()
        assert result[0] == 1234.0

    def test_null_returns_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            result = con.execute("SELECT remove_dot_thousands(NULL)").fetchone()
        assert result[0] is None


# ===========================================================================
# pad_code
# ===========================================================================


class TestPadCode:
    """Contratto: zeri iniziali a larghezza fissa, senza troncare."""

    def test_pads_numeric_string(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code('1001', 6)").fetchone()[0] == "001001"

    def test_pads_integer(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code(24027, 6)").fetchone()[0] == "024027"

    def test_trims_spaces_before_padding(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code(' 1001 ', 6)").fetchone()[0] == "001001"

    def test_does_not_truncate_longer_value(self) -> None:
        """Un codice inatteso non deve essere corrotto: resta intero."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code('123456789', 6)").fetchone()[0] == "123456789"

    def test_empty_becomes_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code('   ', 6)").fetchone()[0] is None

    def test_null_stays_null(self) -> None:
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            assert con.execute("SELECT pad_code(NULL, 6)").fetchone()[0] is None


# ===========================================================================
# Integration: macro usate in una query realistica
# ===========================================================================


class TestMacroIntegration:
    """Contratto: le macro funzionano insieme in una query realistica."""

    def test_clean_sql_pattern(self) -> None:
        """Simula un clean.sql che usa più macro insieme."""
        with safe_connect() as con:
            con.execute(_MACROS_SQL)
            # Simula la vista raw_input con dati di esempio
            con.execute("""
                CREATE TABLE raw_input AS SELECT * FROM (VALUES
                    ('1', '  Mario  ', 'X', '1.234,56'),
                    ('2', '  Luisa  ', '', '9.876,50'),
                    ('3', '  Carla  ', NULL, NULL)
                ) AS t(prog, nome, flag, importo)
            """)
            result = con.execute("""
                SELECT
                    cast_int(prog) AS progressivo,
                    normalize_string(nome) AS nome,
                    decode_flag(flag, 'X') AS flag_attivo,
                    normalize_italian_number(importo) AS importo
                FROM raw_input
                ORDER BY progressivo
            """).fetchall()
        assert len(result) == 3
        assert result[0] == (1, "Mario", True, 1234.56)
        assert result[1] == (2, "Luisa", False, 9876.50)
        assert result[2] == (3, "Carla", False, None)
