import sys
from pathlib import Path

import pytest
import toolkit.profile.raw as profile_raw_module
from toolkit.profile._column_profile import _build_mapping_suggestions
from toolkit.core.csv_read import csv_read_option_strings
from toolkit.profile.raw import (
    profile_excel,
    build_suggested_read_cfg,
    profile_raw,
    profile_with_read_cfg,
    sniff_delim,
    sniff_decimal,
    sniff_encoding,
    sniff_source_file,
    suggest_skip,
    write_raw_profile,
)


@pytest.mark.policy
def test_sniff_delim_tab():
    sample = "a\tb\tc\n1\t2\t3\n4\t5\t6\n"
    assert sniff_delim(sample) == "\t"


@pytest.mark.policy
def test_sniff_decimal_it_comma():
    sample = "val\n1.234,56\n7.890,12\n"
    assert sniff_decimal(sample) == ","
    # Con delim noto: coppie adiacenti "1.234" + "56" → virgola decimale
    assert sniff_decimal(sample, delim=",") == ","


@pytest.mark.policy
def test_sniff_decimal_csv_dot_values():
    """CSV con delim ',' e valori numerici col punto → '.' (non ',')."""
    sample = (
        "freq,unit,iccs,geo,year,value,flag\n"
        "A,NR,ICCS0101,AL,2008,88.0,\n"
        "A,NR,ICCS0101,AL,2009,82.0,\n"
    )
    assert sniff_decimal(sample, delim=",") == "."


@pytest.mark.policy
def test_sniff_decimal_csv_dot_no_false_positive():
    """La virgola-delim (anno,valore) non deve contare come decimale.

    Regressione vera: "2008,88" (anno + valore a <=3 cifre separati dal delim
    CSV) veniva sniffata come decimale con virgola → decimal=',' su CSV col
    punto → value VARCHAR → mart falliva con avg(VARCHAR).
    """
    sample = (
        "freq,unit,iccs,geo,year,value,flag\n"
        "A,NR,ICCS0101,AL,2008,88.0,\n"
        "A,NR,ICCS0101,AL,2009,520.0,\n"
        "A,NR,ICCS0101,AL,2010,7.0,\n"
    )
    assert sniff_decimal(sample, delim=",") == "."


@pytest.mark.policy
def test_sniff_decimal_legacy_backcompat():
    """Senza delim mantiene il comportamento storico."""
    assert sniff_decimal("a\n1,5\n2,7\n") == ","
    assert sniff_decimal("a\n1.5\n2.7\n") == "."


@pytest.mark.policy
def test_sniff_encoding_latin1(tmp_path: Path):
    p = tmp_path / "latin1.csv"
    p.write_bytes("nome\ncittà\n".encode("latin-1"))
    enc, txt = sniff_encoding(p)
    assert enc.lower() in {"latin-1", "windows-1252", "cp1252"}
    assert "citt" in txt.lower()


@pytest.mark.policy
def test_sniff_encoding_prefers_cp1252_over_latin1(tmp_path: Path):
    """Cp1252 viene provato prima di latin-1 (che decodifica qualsiasi byte).

    Il byte 0x80 è ``€`` in cp1252 e un controllo in latin-1: con latin-1
    prima, windows-1252 non era mai raggiungibile.
    """
    p = tmp_path / "euro.csv"
    p.write_bytes("voce;prezzo\nPUN (€/kWh);1,5\n".encode("cp1252"))
    enc, txt = sniff_encoding(p)
    assert enc.lower() in {"cp1252", "windows-1252"}
    assert "€" in txt


@pytest.mark.policy
def test_sniff_encoding_falls_back_to_latin1_for_undefined_cp1252_bytes(tmp_path: Path):
    """Un byte non definito in cp1252 (0x81) usa il fallback latin-1."""
    p = tmp_path / "ctrl.csv"
    p.write_bytes(b"a;b\ncitt\xe0;\x81\n")
    enc, txt = sniff_encoding(p)
    assert enc.lower() == "latin-1"
    assert "città" in txt


@pytest.mark.policy
def test_sniff_delim_ignores_delimiters_inside_quotes():
    """Un delim dentro le virgolette non deve contare (prima vinceva ';' a pari punteggio)."""
    sample = '"a;b",1\n"c;d",2\n"e;f",3\n'
    assert sniff_delim(sample) == ","


@pytest.mark.policy
def test_sniff_decimal_quoted_italian_number_with_comma_delim():
    """Con delim ',' un campo quotato '1.234,56' resta un solo campo: virgola decimale."""
    sample = 'nome,valore,flag\nx,"1.234,56",y\nz,"2.345,67",y\n'
    assert sniff_decimal(sample, delim=",") == ","


@pytest.mark.policy
def test_sniff_source_file_quoted_header_keeps_names_clean(tmp_path: Path):
    p = tmp_path / "q.csv"
    p.write_text(
        '"nome,cognome";valore\n"Rossi,Mario";10\n"Bianchi,Anna";20\n',
        encoding="utf-8",
    )
    hints = sniff_source_file(p)
    assert hints["delim_suggested"] == ";"
    assert hints["columns_preview"] == ["nome,cognome", "valore"]


@pytest.mark.contract
def test_profile_sample_rows_are_json_safe_without_pandas(tmp_path: Path):
    """Il sample usa fetchall: date/decimali restano serializzabili in JSON."""
    import json

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "data.csv").write_text(
        "d,ts,dec\n2024-01-01,2024-01-01 10:00:00,1.25\n2024-01-02,2024-01-02 11:00:00,2.50\n",
        encoding="utf-8",
    )

    profile = profile_raw(raw_dir, "demo", 2024)
    first = profile.sample_rows[0]
    assert first["d"] == "2024-01-01T00:00:00"
    assert first["ts"] == "2024-01-01T10:00:00"
    assert first["dec"] == 1.25

    written = write_raw_profile(tmp_path / "profile", profile)
    payload = json.loads(written["raw_json"].read_text(encoding="utf-8"))
    assert payload["sample_rows"][0]["d"] == "2024-01-01T00:00:00"


@pytest.mark.policy
def test_profile_materializes_gzipped_csv(tmp_path: Path, monkeypatch):
    """``data.csv.gz`` ha Path.suffix '.gz' ma deve comunque essere materializzato."""
    import gzip

    p = tmp_path / "data.csv.gz"
    p.write_bytes(gzip.compress(b"id;valore\n1;10\n2;20\n"))
    calls: list[bool] = []
    orig = profile_raw_module._materialize_profile_snapshot

    def spy(con, files, params_used, logger):
        ok = orig(con, files, params_used, logger)
        calls.append(ok)
        return ok

    monkeypatch.setattr(profile_raw_module, "_materialize_profile_snapshot", spy)
    result = profile_with_read_cfg(
        p, {"warnings": []}, {"delim": ";", "encoding": "utf-8", "header": True}
    )

    assert result["columns_raw"] == ["id", "valore"]
    assert calls == [True]


@pytest.mark.policy
def test_profile_skips_snapshot_over_materialize_threshold(tmp_path: Path, monkeypatch):
    """Oltre la soglia si resta sulla view (niente errore, risultati invariati)."""
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "data.csv").write_text("id;valore\n1;10\n2;20\n", encoding="utf-8")
    monkeypatch.setattr(profile_raw_module, "_PROFILE_MATERIALIZE_MAX_BYTES", 1)

    profile = profile_raw(raw_dir, "demo", 2024)

    assert profile.columns_raw == ["id", "valore"]
    assert profile.row_count == 2


@pytest.mark.policy
def test_suggest_skip_ignores_newline_in_quoted_header():
    """Header quotato su due righe fisiche = una sola riga logica, skip 0."""
    sample = (
        "Codice Regione;\"Codice dell'Unità territoriale sovracomunale \n"
        '(valida a fini statistici)";Codice Provincia\n'
        "01;201;TO\n"
    )
    assert suggest_skip(sample, ";") == 0
    assert sniff_delim(sample) == ";"


@pytest.mark.policy
def test_sniff_source_file_multiline_quoted_header(tmp_path: Path):
    p = tmp_path / "istat_codici.csv"
    p.write_bytes(
        (
            "Codice Regione;\"Codice dell'Unità territoriale sovracomunale \n"
            '(valida a fini statistici)";Codice Provincia (Storico)\n'
            "01;201;TO\n"
        ).encode("cp1252")
    )

    hints = sniff_source_file(p)

    assert hints["encoding_suggested"] in {"cp1252", "windows-1252"}
    assert hints["delim_suggested"] == ";"
    assert hints["skip_suggested"] == 0
    assert hints["columns_preview"] == [
        "Codice Regione",
        "Codice dell'Unità territoriale sovracomunale (valida a fini statistici)",
        "Codice Provincia (Storico)",
    ]


@pytest.mark.policy
def test_sniff_source_file_strips_utf8_bom_from_header(tmp_path: Path):
    p = tmp_path / "bom.csv"
    p.write_bytes("\ufeffnome;valore\nA;1\n".encode("utf-8"))

    hints = sniff_source_file(p)

    assert hints["encoding_suggested"] == "utf-8"
    assert hints["columns_preview"] == ["nome", "valore"]
    assert hints["header_line"] == "nome;valore"


@pytest.mark.policy
def test_sniff_source_file_bom_with_quoted_header(tmp_path: Path):
    """Il BOM va rimosso prima di csv.reader, non dopo il parsing."""
    p = tmp_path / "bom_quoted.csv"
    p.write_bytes(b'\xef\xbb\xbf"nome";valore\nA;1\n')

    hints = sniff_source_file(p)

    assert hints["encoding_suggested"] == "utf-8"
    assert hints["delim_suggested"] == ";"
    assert hints["skip_suggested"] == 0
    assert hints["columns_preview"] == ["nome", "valore"]
    assert hints["header_line"] == "nome;valore"

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "bom_quoted.csv").write_bytes(b'\xef\xbb\xbf"nome";valore\nA;1\n')
    profile = profile_raw(raw_dir, "demo", 2024)
    assert profile.columns_raw == ["nome", "valore"]


@pytest.mark.policy
def test_sniff_source_file_bom_with_multiline_quoted_header(tmp_path: Path):
    p = tmp_path / "bom_multiline.csv"
    p.write_bytes('\ufeff"nome\nlungo";valore\nA;1\n'.encode("utf-8"))

    hints = sniff_source_file(p)

    assert hints["delim_suggested"] == ";"
    assert hints["skip_suggested"] == 0
    assert hints["columns_preview"] == ["nome lungo", "valore"]
    assert not any("header_preamble_detected" in w for w in hints["warnings"])

    raw_dir = tmp_path / "raw_ml"
    raw_dir.mkdir()
    (raw_dir / "bom_multiline.csv").write_bytes('\ufeff"nome\nlungo";valore\nA;1\n'.encode("utf-8"))
    profile = profile_raw(raw_dir, "demo", 2024)
    assert profile.columns_raw == ["nome\nlungo", "valore"]


@pytest.mark.policy
def test_sniff_delim_and_decimal_with_multiline_quoted_field():
    sample = 'nota;importo\n"riga 1;\nriga 2";1.5\n"altra;nota";2.5\n'
    assert sniff_delim(sample) == ";"
    assert sniff_decimal(sample, delim=";") == "."


@pytest.mark.policy
def test_suggest_skip_for_preamble_line():
    sample = (
        "Produzione e raccolta differenziata su scala comunale anno 2022 (ISPRA)\n"
        "IstatComune;Regione;Provincia;Comune\n"
        "01001001;Piemonte;Torino;AGLIE'\n"
    )
    assert suggest_skip(sample, ";") == 1


@pytest.mark.contract
def test_raw_profile_json_persists_runtime_fields(tmp_path: Path):
    """Il profilo persistito non deve perdere i campi calcolati a runtime.

    Regressione: ``RawProfile`` copiava solo un sottoinsieme del risultato di
    ``profile_with_read_cfg``, quindi ``clean/validate.py`` non trovava mai
    ``null_counts`` in ``raw_profile.json`` e l'inferenza NOT NULL restava morta.
    """
    import json

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "data.csv").write_text("data;valore\n2019-01-01;10\n2024-12-31;\n", encoding="utf-8")

    profile = profile_raw(raw_dir, "demo", 2024)
    written = write_raw_profile(tmp_path / "profile", profile)
    payload = json.loads(written["raw_json"].read_text(encoding="utf-8"))

    for key in (
        "null_counts",
        "year_min",
        "year_max",
        "rejected_rows",
        "reject_reasons",
        "ignore_errors_strict_readable",
    ):
        assert key in payload
    assert payload["null_counts"] == {"data": 0.0, "valore": 50.0}
    assert payload["year_min"] == 2019
    assert payload["year_max"] == 2024
    assert payload["reject_reasons"] == {}


@pytest.mark.regression
def test_profile_raw_timestamptz_senza_pytz(tmp_path: Path, monkeypatch):
    """Un CSV con timestamp ISO 'Z' non deve dipendere da pytz per il profilo.

    DuckDB converte TIMESTAMPTZ in Python importando pytz; la CI non lo installa.
    Il campione normalizza i TIMESTAMPTZ a ISO UTC nel SQL, quindi resta
    completo e stabile rispetto al timezone locale.
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "data.csv").write_text("quando;valore\n2026-01-01T00:00:00Z;1\n", encoding="utf-8")
    monkeypatch.setitem(sys.modules, "pytz", None)

    profile = profile_raw(raw_dir, "demo", 2024)

    assert profile.columns_raw == ["quando", "valore"]
    assert profile.row_count == 1
    assert not any("profile_failed" in w for w in profile.warnings)
    assert profile.sample_rows[0]["quando"] == "2026-01-01T00:00:00+00:00"


@pytest.mark.regression
def test_sample_timestamptz_utc_indipendente_dal_timezone():
    """Il formato del sample non deve cambiare con il timezone della sessione."""
    import duckdb

    con = duckdb.connect()
    con.execute("SET TimeZone = 'America/New_York'")
    con.execute("CREATE TABLE raw_input AS SELECT TIMESTAMPTZ '2026-01-01 00:00:00+00' AS quando")
    select_sql = profile_raw_module._sample_select_sql(["quando"], ["TIMESTAMP WITH TIME ZONE"])

    assert con.execute(f"SELECT {select_sql} FROM raw_input").fetchone() == (
        "2026-01-01T00:00:00+00:00",
    )


@pytest.mark.policy
def test_profile_raw_suggests_robust_read_options_for_dirty_csv(tmp_path: Path):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "dirty.csv").write_text("title row\ncol1;col2\n1;2;3\n4;5\n", encoding="utf-8")

    profile = profile_raw(raw_dir, "demo", 2024)

    assert profile.skip_suggested == 1
    assert profile.robust_read_suggested is True

    suggested = build_suggested_read_cfg(profile)
    assert suggested["skip"] == 1
    assert suggested["delim"] == ";"
    # Le chiavi "robuste" NON vengono propagate al clean: attivare ignore_errors
    # da solo maschererebbe righe scartate. Il segnale resta su
    # `robust_read_suggested`, che il clean non applica.
    for key in ("ignore_errors", "null_padding", "auto_detect", "strict_mode"):
        assert key not in suggested


@pytest.mark.policy
def test_profile_raw_writes_suggested_read_even_when_duckdb_sniff_fails(
    tmp_path: Path, monkeypatch
):
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "dirty.csv").write_text(
        "report 2024\ncol1;col2;val\n1;2;1,23\n3;4;5,67\n",
        encoding="utf-8",
    )

    class BrokenConnection:
        def execute(self, *args, **kwargs):
            raise RuntimeError("boom")

        def close(self):
            return None

    monkeypatch.setattr(
        profile_raw_module, "safe_connect", lambda *_args, **_kwargs: BrokenConnection()
    )

    profile = profile_raw(raw_dir, "demo", 2024)
    suggested = build_suggested_read_cfg(profile)
    assert suggested["delim"] == ";"
    assert suggested["decimal"] == ","
    assert suggested["encoding"] == "utf-8"
    assert suggested["header"] is True


@pytest.mark.policy
def test_csv_read_option_strings_include_header_skip():
    """csv_read_option_strings with include_header_skip=True must emit header and skip."""
    opts = csv_read_option_strings(
        {
            "delim": ";",
            "encoding": "utf8",
            "header": False,
            "skip": 2,
            "max_line_size": 4096,
        },
        include_header_skip=True,
    )

    opts_str = ", ".join(opts)
    assert "sep=';'" in opts_str
    assert "encoding='utf-8'" in opts_str
    assert "max_line_size=4096" in opts_str
    assert "header=false" in opts_str
    assert "skip=2" in opts_str


@pytest.mark.policy
def test_build_mapping_suggestions_varchar_falls_back_to_heuristics():
    """When DuckDB reports VARCHAR (generic), regex heuristics must surface.

    Italian decimal format 1.234,56 should produce type=float + parse=number_it,
    not plain str — DuckDB sees VARCHAR but the heuristic detects number_it.
    Regression test for the DuckDB-override fix.
    """
    sample = [
        {"Importo": "1.234,56"},
        {"Importo": "2.345,67"},
    ]
    duckdb_types = {"Importo": "VARCHAR"}

    result = _build_mapping_suggestions(["Importo"], sample, duckdb_types=duckdb_types)
    spec = result["Importo"]

    # Must NOT be plain str — heuristic should detect Italian number
    assert spec["type"] == "float", f"Expected float, got {spec['type']}"
    assert spec.get("parse", {}).get("kind") == "number_it", (
        f"Expected parse={{kind: number_it}}, got {spec.get('parse')}"
    )


@pytest.mark.policy
def test_profile_raw_mismatch_header_data_cols_triggers_null_padding(tmp_path: Path):
    """When DESCRIBE columns != true header token count, retry with null_padding.

    IRPEF comunale real file: header has 50 cols, data rows have 52 cols.
    suggest_skip returns 0 because 49 < 51 but 49 > 1 (first_count <= 1 fails).

    In this test: header has 2 tokens, data rows have 4 tokens.
    suggest_skip returns 1 (first_count=1 <= 1 and second_count=3 >= 3).
    The profiler must detect that the true header (line 0) has fewer tokens
    than the data columns returned by DESCRIBE, and emit a mismatch warning.

    Note: the test file structure mirrors the IRPEF column-count pattern,
    not the exact delimiter counts (skip logic differs).
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()

    # Header: 2 tokens (1 comma), Data rows: 4 tokens (3 commas)
    # first_count=1 <= 1 and second_count=3 >= 3 → suggest_skip=1
    # But the mismatch is between true header (line 0 = 2 tokens) and data cols
    (raw_dir / "test.csv").write_text(
        "Codice,Descrizione\n"  # 1 comma = 2 tokens at line 0
        "A001,B001,C001,D001\n"  # 3 commas = 4 tokens at line 1+
        "A002,B002,C002,D002\n",
        encoding="utf-8",
    )

    profile = profile_raw(raw_dir, "demo", 2024)

    # Mismatch detected: true_header=2 tokens, data=4 cols
    mismatch_warnings = [w for w in profile.warnings if "mismatch" in w]
    assert mismatch_warnings, f"Expected mismatch warning, got {profile.warnings}"

    # columns_raw reflects 4 data columns from DESCRIBE
    assert len(profile.columns_raw) == 4


@pytest.mark.policy
def test_profile_raw_none_delim_does_not_trigger_false_mismatch(tmp_path: Path):
    """`delim: None` (config tipizzata) non deve essere letto come ';'.

    Regressione camera_sindisp: `clean.read` arriva con `delim=None` perché la
    dataclass emette tutte le chiavi. Il check header/data contava i token con
    ';' → falso mismatch → retry con null_padding → colonne esplose (887).
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    (raw_dir / "test.csv").write_text(
        "atto,titolo,descrizione\n"
        'a1,"Titolo, con virgola","testo lungo, con virgola\ne newline"\n'
        'a2,"Altro","secondo"\n',
        encoding="utf-8",
    )

    profile = profile_raw(
        raw_dir,
        "demo",
        2024,
        read_cfg={"delim": None, "encoding": "utf-8", "header": True},
    )

    assert [w for w in profile.warnings if "mismatch" in w] == []
    assert profile.columns_raw == ["atto", "titolo", "descrizione"]


@pytest.mark.policy
def test_sniff_source_file_returns_all_keys(tmp_path: Path):
    """sniff_source_file must return the full set of keys used by consumers."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("col1;col2\n1;2\n", encoding="utf-8")

    hints = sniff_source_file(csv_path)

    expected_keys = {
        "file_used",
        "encoding_suggested",
        "delim_suggested",
        "decimal_suggested",
        "skip_suggested",
        "header_line",
        "true_header_line",
        "columns_preview",
        "warnings",
        "is_binary_file",
    }
    assert set(hints.keys()) == expected_keys
    assert hints["delim_suggested"] == ";"
    assert hints["header_line"] == "col1;col2"
    assert "col1" in hints["columns_preview"]


@pytest.mark.policy
def test_sniff_source_file_true_header_line_preserved(tmp_path: Path):
    """true_header_line is always read at line 0, independent of skip offset."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("Title row\ncol1;col2\n1;2\n", encoding="utf-8")

    hints = sniff_source_file(csv_path)

    # true_header_line is the real line-0 header
    assert hints["true_header_line"] == "Title row"
    # header_line respects the skip offset
    assert hints["header_line"] == "col1;col2"
    assert hints["skip_suggested"] == 1


@pytest.mark.policy
def test_profile_with_read_cfg_overrides_sniff(tmp_path: Path):
    """When read_cfg is passed to profile_raw, it overrides sniff suggestions.

    The sniff phase still returns delim_suggested from the raw bytes,
    but the DuckDB profiling phase uses effective_read_cfg which has
    the user override.  The practical proof is in columns_raw.
    """
    csv_path = tmp_path / "raw" / "data.csv"
    csv_path.parent.mkdir()
    csv_path.write_text("a,b\n1,2\n", encoding="utf-8")

    # sniff would auto-detect delim=","
    # explicitly pass delim=";" → should override sniff for DuckDB read
    profile = profile_raw(
        csv_path.parent,
        "demo",
        2024,
        read_cfg={"delim": ";", "encoding": "utf-8"},
    )

    # sniff still reports what it saw
    assert profile.delim_suggested == ","
    # but DuckDB read used semicolon, so "a,b" is ONE column (no semicolons in data)
    assert len(profile.columns_raw) == 1
    assert "a,b" in profile.columns_raw


@pytest.mark.policy
def test_profile_with_read_cfg_reads_exactly_like_runtime(tmp_path: Path):
    """profile_with_read_cfg reads the file exactly as clean.read would."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("id;value\nA;1.234,56\nB;7.890,12\n", encoding="utf-8")

    effective_cfg = {
        "delim": ";",
        "decimal": ",",
        "encoding": "utf-8",
        "header": True,
        "skip": 0,
    }

    # sniff would detect decimal="," from the data values
    sniff_hints = sniff_source_file(csv_path)
    # Override decimal to prove profile_with_read_cfg uses effective_cfg directly
    result = profile_with_read_cfg(csv_path, sniff_hints, effective_cfg)

    assert result["columns_raw"] == ["id", "value"]
    assert result["robust_read_suggested"] is False
    # mapping_suggestions should be present
    assert "id" in result["mapping_suggestions"]


@pytest.mark.policy
def test_profile_with_read_cfg_extracts_year_range_from_date_columns(tmp_path: Path):
    """Una colonna DATE produce year_min/year_max dal chunk, non dal sample."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_text(
        "data,valore\n2019-01-01,1\n2020-06-30,2\n2024-12-31,3\n",
        encoding="utf-8",
    )
    sniff_hints = sniff_source_file(csv_path)
    result = profile_with_read_cfg(
        csv_path,
        sniff_hints,
        {"delim": ",", "encoding": "utf-8", "header": True},
    )

    assert result["year_min"] == 2019
    assert result["year_max"] == 2024


@pytest.mark.policy
def test_profile_encoding_auto_normalizes_mixed_csv(tmp_path: Path):
    """encoding: auto decodifica righe UTF-8 e CP1252 senza perdere record."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_bytes(b"a,b\n1,2\n3,citt\xe0\n4,sanit\xc3\xa0\n")
    sniff_hints = sniff_source_file(csv_path)

    result = profile_with_read_cfg(
        csv_path,
        sniff_hints,
        {"delim": ",", "encoding": "auto", "header": True},
    )

    assert result["columns_raw"] == ["a", "b"]
    assert result["row_count"] == 3
    assert not result.get("rejected_rows")
    assert result["ignore_errors_strict_readable"] is not False


@pytest.mark.policy
def test_profile_exposes_rejected_rows(tmp_path: Path):
    """Con ignore_errors il profilo riporta le righe scartate e i motivi."""
    csv_path = tmp_path / "data.csv"
    csv_path.write_bytes(b"a,b\n1,2\n3,\xff\n4,5\n")
    sniff_hints = sniff_source_file(csv_path)

    result = profile_with_read_cfg(
        csv_path,
        sniff_hints,
        {
            "delim": ",",
            "encoding": "utf-8",
            "header": True,
            "ignore_errors": True,
            "null_padding": True,
        },
    )

    assert result["rejected_rows"] == 1
    assert result["reject_reasons"]
    assert result["ignore_errors_strict_readable"] is False


@pytest.mark.policy
def test_profile_fallback_forces_eager_read(tmp_path: Path):
    """Un errore di parsing lazy (al primo SELECT) deve attivare il retry robusto.

    Regressione: DuckDB crea la view in modo lazy, quindi un CSV con quote
    non chiusa falliva dentro `_sample_profile_rows` e il profilo restituiva
    zero colonne, senza passare al preset robusto.
    """
    csv_path = tmp_path / "data.csv"
    csv_path.write_text('a,b\n1,2\n"unterminated\n', encoding="utf-8")
    sniff_hints = sniff_source_file(csv_path)

    result = profile_with_read_cfg(
        csv_path,
        sniff_hints,
        {"delim": ",", "encoding": "utf-8", "header": True},
    )

    assert result["columns_raw"] == ["a", "b"]
    assert result["robust_read_suggested"] is True
    assert any("profile_read_retry" in warning for warning in result["warnings"])


@pytest.mark.policy
def test_profile_with_read_cfg_retry_sets_robust_read_suggested(tmp_path: Path):
    """Quando la config dichiarata non basta e serve il preset robusto, il flag è True.

    Regression test: prima del fix il flag restava False perché veniva
    inizializzato dopo il retry. Ora il retry vive dentro
    ``read_raw_to_relation`` (stessa pipeline del clean) e il profilo deve
    solo riportarne l'esito.

    Il file ha una riga con più campi dell'header: la lettura strict fallisce,
    quella robusta (null_padding) riesce.
    """
    csv_path = tmp_path / "data.csv"
    csv_path.write_text('col1;col2\n1;2;3\n4;5\n"6;7";8\n', encoding="utf-8")

    sniff_hints = sniff_source_file(csv_path)
    effective_cfg = {
        "delim": ";",
        "encoding": "utf-8",
        "header": True,
    }

    result = profile_with_read_cfg(csv_path, sniff_hints, effective_cfg)

    assert result["robust_read_suggested"] is True, (
        "robust_read_suggested must be True when the strict read fails"
    )
    assert any("profile_read_retry" in w for w in result["warnings"])
    assert result["columns_raw"], "il profilo deve comunque restituire le colonne"


@pytest.mark.policy
def test_profile_raw_respects_primary_file_override(tmp_path: Path):
    """When primary_file is passed, profile_raw uses it instead of glob alphabetical.

    Regression test: before the fix, multi-source datasets with different
    source files per year would get the wrong file profiled because
    _pick_data_file just returns the first alphabetical match.
    """
    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()

    # Two source files: alphabetically bonus.csv comes first
    bonus = raw_dir / "bonus.csv"
    bonus.write_text("col_bonus\nval_bonus\n", encoding="utf-8")
    tipo_reddito = raw_dir / "tipo_reddito.csv"
    tipo_reddito.write_text("col_tipo_reddito\nval_tr\n", encoding="utf-8")

    # Profile with primary_file pointing to tipo_reddito
    profile = profile_raw(
        raw_dir,
        "demo",
        2024,
        primary_file=tipo_reddito,
    )

    # Must profile tipo_reddito.csv, not bonus.csv
    assert profile.file_used == "tipo_reddito.csv"
    assert profile.columns_raw == ["col_tipo_reddito"]


@pytest.mark.policy
def test_profile_raw_xlsx_produces_real_columns(tmp_path: Path):
    """XLSX files are profiled via pandas — columns_raw must contain real column names."""
    import pandas as pd

    raw_dir = tmp_path / "raw"
    raw_dir.mkdir()
    xlsx_path = raw_dir / "input_2023.xlsx"
    df = pd.DataFrame(
        {"anno": [2020, 2021], "comune": ["Roma", "Milano"], "importo": [100.0, 200.5]}
    )
    df.to_excel(xlsx_path, index=False)

    profile = profile_raw(raw_dir, "test_ds", 2023)

    assert profile.columns_raw == ["anno", "comune", "importo"]
    assert profile.columns_norm == ["anno", "comune", "importo"]
    assert profile.null_counts == {"anno": 0.0, "comune": 0.0, "importo": 0.0}
    assert profile.reject_reasons == {}
    # Nessun warning di parsing. `binary_file_detected` resta: è il segnale di
    # sniff (già in profile_hints), non un problema del profilo.
    assert not [w for w in profile.warnings if not w.startswith("binary_file_detected")]


@pytest.mark.policy
def test_profile_excel_parity_header_false_columns(tmp_path: Path):
    """_profile_excel with header=false + columns must surface the same cols as clean runtime.

    Parity with test_clean_duckdb_read.test_read_raw_to_relation_reads_xlsx_with_explicit_sheet_and_columns.
    """
    import pandas as pd

    xlsx_path = tmp_path / "sheeted.xlsx"
    with pd.ExcelWriter(xlsx_path, engine="openpyxl") as writer:
        pd.DataFrame({"skipme": ["ignore"]}).to_excel(writer, sheet_name="Other", index=False)
        pd.DataFrame([["A", 1], ["B", 2]]).to_excel(
            writer, sheet_name="Export", header=False, index=False
        )

    read_cfg = {
        "header": False,
        "sheet_name": "Export",
        "columns": {"col0": "VARCHAR", "col1": "VARCHAR"},
    }

    result = profile_excel(xlsx_path, read_cfg)

    # columns_raw must reflect what the clean runtime will actually read after applying columns map
    assert result["columns_raw"] == ["col0", "col1"]
    # Nessun warning di parsing su sheet + config validi
    assert not [w for w in result["warnings"] if not w.startswith("binary_file_detected")]
    # Sample rows contain the data from "Export" sheet (as dicts, not raw lists)
    assert result["sample_rows"] == [{"col0": "A", "col1": 1}, {"col0": "B", "col1": 2}]


@pytest.mark.policy
def test_sniff_source_file_detects_xlsx_as_binary(tmp_path: Path):
    """sniff_source_file must detect XLSX via magic bytes and return is_binary_file."""
    import pandas as pd

    xlsx_path = tmp_path / "input.xlsx"
    df = pd.DataFrame({"col1": [1, 2], "col2": [3, 4]})
    df.to_excel(xlsx_path, index=False)

    hints = sniff_source_file(xlsx_path)

    assert hints["is_binary_file"] == "xlsx"
    assert "binary_file_detected: xlsx" in hints["warnings"]


@pytest.mark.regression
def test_profile_with_read_cfg_fallback_eager_auto_detect_parallel(tmp_path: Path):
    """Regressione: CSV con riga irregolare e quoted newline non deve lasciare 0 colonne.

    DuckDB `CREATE VIEW` è lazy — l'errore di parsing scoppia al primo SELECT,
    non al CREATE. Prima del fix, l'eccezione cadeva fuori dal try/except interno,
    il fallback non veniva mai attivato e il profilo restituiva 0 colonne.

    Il fallback ora forza auto_detect=True e parallel=False, necessari per
    superare rispettivamente righe irregolari e quoted new lines con null_padding.
    """

    csv = tmp_path / "regression.csv"
    csv.write_text(
        "col1;col2;col3\n"
        '"value with\n'
        'newline";2;3\n'
        "4;5;6\n"
        "7;8\n",  # riga irregolare: 2 colonne invece di 3
        encoding="utf-8",
    )

    sniff = sniff_source_file(csv)
    cfg = {"delim": ";", "encoding": "utf-8", "header": True}

    result = profile_with_read_cfg(csv, sniff, cfg)

    # Deve produrre colonne (fallback eager + auto_detect + parallel ha funzionato)
    assert len(result["columns_raw"]) == 3, (
        f"Expected 3 columns from fallback, got {result['columns_raw']}"
    )
    assert result["columns_raw"] == ["col1", "col2", "col3"]
    assert result["robust_read_suggested"] is True


@pytest.mark.regression
def test_profile_with_read_cfg_preamble_with_skip_resets_true_header_line(tmp_path: Path):
    """Preamble + known_skip non deve produrre header_data_cols_mismatch falso.

    `sniff_source_file` cattura `true_header_line` dalla riga 0 (preambolo).
    Se `known_skip` sovrascrive `skip`, il confronto tra i token di
    true_header_line (1 colonna, dal preambolo) e le colonne reali (3)
    produceva falsamente `header_data_cols_mismatch` → `robust_read_suggested=True`.

    Il fix in preview.py resetta true_header_line/header_line a None quando
    known_skip sovrascrive lo sniff. Il test verifica che anche chiamando
    direttamente preview_url con known_skip non ci siano falsi positivi.
    """
    # Crea CSV con 2 righe preambolo + header + 1 dato
    csv_content = (
        '"Amministratori Comunali - elenco completo Italia"\n'
        '"Aggiornato al 01/01/2026"\n'
        "codice_regione;codice_provincia;codice_comune\n"
        "01;002;0010\n"
    )
    csv_path = tmp_path / "preamble.csv"
    csv_path.write_text(csv_content, encoding="utf-8")

    # Simula sniff che cattura true_header_line dalla riga 0
    from toolkit.profile.raw import sniff_source_file, profile_with_read_cfg

    sniff = sniff_source_file(csv_path)
    assert sniff.get("true_header_line") is not None, (
        "Lo sniff deve catturare true_header_line dal preambolo"
    )

    # Sovrascrivi come fa preview_url con known_skip
    sniff["skip_suggested"] = 2
    sniff["true_header_line"] = None
    sniff["header_line"] = None

    cfg = {"delim": ";", "encoding": "utf-8", "header": True, "skip": 2}
    profile = profile_with_read_cfg(csv_path, sniff, cfg)

    assert len(profile["columns_raw"]) == 3, f"Expected 3 columns, got {profile['columns_raw']}"
    assert profile["robust_read_suggested"] is False, (
        "robust_read_suggested deve essere False (nessun falso mismatch)"
    )
    # Nessun warning su header_data_cols_mismatch
    mismatch_warnings = [w for w in profile.get("warnings", []) if "header_data_cols_mismatch" in w]
    assert len(mismatch_warnings) == 0, (
        f"Falsi positivi header_data_cols_mismatch: {mismatch_warnings}"
    )


@pytest.mark.policy
def test_sniff_source_file_detects_ods_as_spreadsheet(tmp_path: Path):
    """.ods è uno spreadsheet letto dal clean, non un "zip non supportato"."""
    ods_path = tmp_path / "input.ods"
    ods_path.write_bytes(b"PK\x03\x04" + b"\x00" * 16)

    hints = sniff_source_file(ods_path)

    assert hints["is_binary_file"] == "ods"
    assert "binary_file_detected: ods" in hints["warnings"]


@pytest.mark.policy
def test_sniff_source_file_detects_xls_as_binary(tmp_path: Path):
    """sniff_source_file must detect XLS (OLE2) via magic bytes and return is_binary_file."""
    # Minimal OLE2 file header (D0 CF 11 E0) — just enough to trigger magic detection.
    xls_path = tmp_path / "input.xls"
    xls_path.write_bytes(b"\xd0\xcf\x11\xe0\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00")

    hints = sniff_source_file(xls_path)

    assert hints["is_binary_file"] == "xls"
    assert "binary_file_detected: xls" in hints["warnings"]
