"""Test per il source type script (raw plugin).

Verifica che _fetch_script:
1. Esegua un comando shell e legga l'output
2. Sollevi errore se il comando fallisce
3. Sollevi errore se il file output non esiste
4. Supporti {year} nei placeholder (via _format_args)
5. Rifiuti path traversal nell'output
6. Rifiuti output assoluto fuori base_dir
7. Richieda TOOLKIT_ALLOW_SCRIPT_SOURCE=1
"""

import os
import subprocess
from pathlib import Path

import pytest

from toolkit.core.config import RawSourceConfig
from toolkit.core.exceptions import DownloadError
from toolkit.raw._fetch_utils import _fetch_payload, _format_args

pytestmark = pytest.mark.contract


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
def _allow_script_source(monkeypatch):
    """Abilita il source type script per tutti i test della suite."""
    monkeypatch.setenv("TOOLKIT_ALLOW_SCRIPT_SOURCE", "1")


@pytest.fixture
def script_dir(tmp_path: Path) -> Path:
    d = tmp_path / "candidate"
    d.mkdir()
    return d


def _make_script(script_dir: Path, output_file: Path, body: str) -> Path:
    """Crea uno script shell nel candidate e lo rende eseguibile."""
    script_path = script_dir / "gen.sh"
    script_path.write_text(f"#!/bin/bash\n{body}\n")
    script_path.chmod(0o755)
    return script_path


# ---------------------------------------------------------------------------
# Contratto config: `args` di type: script
# ---------------------------------------------------------------------------


def test_script_args_contract_accepts_documented_keys():
    """Chiavi ammesse: command/output obbligatorie; filename/upstream_url opzionali."""
    src = RawSourceConfig.from_dict(
        {
            "name": "s",
            "type": "script",
            "args": {
                "command": "python preprocess.py {year} out.csv",
                "output": "out.csv",
                "filename": "out.csv",
                "upstream_url": "https://example.test/{year}.zip",
            },
        }
    )
    assert src.type == "script"
    assert src.args["upstream_url"] == "https://example.test/{year}.zip"


@pytest.mark.parametrize("args", [{"output": "out.csv"}, {"command": "echo ok"}, {}])
def test_script_args_requires_command_and_output(args: dict):
    """command e output mancanti falliscono al load, non solo a fetch."""
    with pytest.raises(ValueError, match=r"raw\.sources\[0\]\.args\.(command|output) is required"):
        RawSourceConfig.from_dict(
            {"name": "s", "type": "script", "args": args}, field_name="raw.sources[0]"
        )


@pytest.mark.parametrize(
    "args",
    [
        {"command": "", "output": "out.csv"},
        {"command": "echo ok", "output": "   "},
        {"command": 1, "output": "out.csv"},
        {"command": "echo ok", "output": "out.csv", "filename": ""},
        {"command": "echo ok", "output": "out.csv", "upstream_url": 3},
    ],
)
def test_script_args_rejects_invalid_values(args: dict):
    """Valori vuoti o non stringa falliscono con il path del campo."""
    with pytest.raises(ValueError, match=r"raw\.sources\[0\]\.args\."):
        RawSourceConfig.from_dict(
            {"name": "s", "type": "script", "args": args}, field_name="raw.sources[0]"
        )


def test_script_args_rejects_unknown_key():
    """Una chiave in args (es. refuso `comand`) fallisce, non viene ignorata."""
    with pytest.raises(
        ValueError,
        match=r"raw\.sources\[0\]\.args: unknown key\(s\) \['comand'\]",
    ):
        RawSourceConfig.from_dict(
            {
                "name": "s",
                "type": "script",
                "args": {"command": "echo ok", "output": "out.csv", "comand": "x"},
            },
            field_name="raw.sources[0]",
        )


def test_script_args_must_be_mapping():
    with pytest.raises(ValueError, match=r"raw\.sources\[0\]\.args must be a mapping"):
        RawSourceConfig.from_dict(
            {"name": "s", "type": "script", "args": "echo ok"}, field_name="raw.sources[0]"
        )


def test_script_purpose_and_reason_roundtrip():
    """purpose (enum) e reason sono preservati nel dataclass e in to_dict."""
    src = RawSourceConfig.from_dict(
        {
            "name": "s",
            "type": "script",
            "purpose": "multi_source_union",
            "reason": "38 ZIP Camera+Senato in un CSV unico",
            "args": {"command": "echo ok", "output": "out.csv"},
        }
    )
    assert src.purpose == "multi_source_union"
    assert src.reason == "38 ZIP Camera+Senato in un CSV unico"
    dumped = src.to_dict()
    assert dumped["purpose"] == "multi_source_union"
    assert dumped["reason"] == "38 ZIP Camera+Senato in un CSV unico"


def test_script_purpose_rejects_unknown_value():
    with pytest.raises(ValueError, match=r"raw\.sources\[0\]\.purpose must be one of"):
        RawSourceConfig.from_dict(
            {
                "name": "s",
                "type": "script",
                "purpose": "scaricare",
                "args": {"command": "echo ok", "output": "out.csv"},
            },
            field_name="raw.sources[0]",
        )


@pytest.mark.parametrize("reason", ["", "   ", 42])
def test_script_reason_must_be_non_empty_string(reason):
    with pytest.raises(ValueError, match=r"raw\.sources\[0\]\.reason must be a non-empty"):
        RawSourceConfig.from_dict(
            {
                "name": "s",
                "type": "script",
                "reason": reason,
                "args": {"command": "echo ok", "output": "out.csv"},
            },
            field_name="raw.sources[0]",
        )


@pytest.mark.parametrize(
    "extra",
    [{"purpose": "api_harvest"}, {"reason": "serve un client custom"}],
)
def test_purpose_and_reason_only_for_script(extra: dict):
    with pytest.raises(ValueError, match=r"è supportato solo da type=script"):
        RawSourceConfig.from_dict(
            {
                "name": "s",
                "type": "http_file",
                "args": {"url": "https://example.test/x.csv"},
                **extra,
            },
            field_name="raw.sources[0]",
        )


# ---------------------------------------------------------------------------
# Happy path
# ---------------------------------------------------------------------------


def test_script_echo(script_dir: Path):
    """Comando semplice: scrive un file e lo rilegge."""
    output_file = script_dir / "output.csv"
    script = _make_script(
        script_dir,
        output_file,
        f'echo "anno,valore" > {output_file}\necho "2023,42.5" >> {output_file}',
    )

    payload, origin = _fetch_payload(
        "script",
        {},
        {"command": f"bash {script}", "output": str(output_file)},
        base_dir=script_dir,
    )

    assert payload == b"anno,valore\n2023,42.5\n"
    assert origin == str(output_file)


def test_script_year_placeholder_through_format_args(script_dir: Path):
    """{year} placeholder risolto da _format_args prima di _fetch_payload."""
    output_file = script_dir / "data_2024.csv"
    script = _make_script(
        script_dir,
        output_file,
        f'echo "year,val" > {output_file}\necho "2024,99.9" >> {output_file}',
    )

    # Simula ciò che fa run_raw: _format_args risolve {year} prima del dispatch
    raw_args = {"command": f"bash {script}", "output": str(output_file)}
    formatted = _format_args(raw_args, year=2024)

    payload, origin = _fetch_payload(
        "script",
        {},
        formatted,
        base_dir=script_dir,
    )

    assert b"2024" in payload
    assert origin == str(output_file)


def test_script_client_timeout_applied(script_dir: Path):
    """client.timeout è letto e applicato al subprocess.

    Regressione: il timeout era hardcoded a 600s — harvest lunghi (es. inPA,
    ~17 min) venivano uccisi anche con client.timeout dichiarato perché il
    client non arrivava a _fetch_script (appiattito dal config).

    Prova del fuoco: se il timeout NON fosse letto, il subprocess userebbe il
    default 600s e un `sleep 5` completerebbe senza errore → il test fallirebbe.
    Con client.timeout=1 il subprocess viene ucciso dopo ~1s → TimeoutExpired.
    """
    script = _make_script(
        script_dir,
        script_dir / "never.csv",
        'echo "inizio" > never.csv\nsleep 5\n',
    )

    with pytest.raises(subprocess.TimeoutExpired):
        _fetch_payload(
            "script",
            {"timeout": 1},
            {"command": f"bash {script}", "output": "never.csv"},
            base_dir=script_dir,
        )


# ---------------------------------------------------------------------------
# Error handling
# ---------------------------------------------------------------------------


def test_script_command_fails(script_dir: Path):
    """Comando con exit code != 0 → DownloadError."""
    with pytest.raises(DownloadError, match="Script failed"):
        _fetch_payload(
            "script",
            {},
            {"command": "exit 1", "output": "nonexistent.csv"},
            base_dir=script_dir,
        )


def test_script_output_missing(script_dir: Path):
    """Comando ok ma file output non generato → DownloadError."""
    with pytest.raises(DownloadError, match="did not produce expected output"):
        _fetch_payload(
            "script",
            {},
            {"command": "echo hello", "output": "missing.csv"},
            base_dir=script_dir,
        )


def test_script_no_command():
    """Nessun comando specificato → DownloadError."""
    with pytest.raises(DownloadError, match="requires a 'command'"):
        _fetch_payload("script", {}, {"output": "out.csv"}, base_dir=Path("/tmp"))


# ---------------------------------------------------------------------------
# Security guardrails
# ---------------------------------------------------------------------------


def test_script_disabled_by_default(script_dir: Path):
    """Senza TOOLKIT_ALLOW_SCRIPT_SOURCE → DownloadError."""
    old = os.environ.pop("TOOLKIT_ALLOW_SCRIPT_SOURCE", None)
    try:
        with pytest.raises(DownloadError, match="disabled by default"):
            _fetch_payload(
                "script",
                {},
                {"command": "echo ok", "output": "out.csv"},
                base_dir=script_dir,
            )
    finally:
        if old is not None:
            os.environ["TOOLKIT_ALLOW_SCRIPT_SOURCE"] = old


def test_script_rejects_absolute_output(script_dir: Path):
    """Output con path assoluto fuori base_dir → DownloadError."""
    with pytest.raises(DownloadError, match="outside candidate base directory"):
        _fetch_payload(
            "script",
            {},
            {"command": "echo ok", "output": "/etc/passwd"},
            base_dir=script_dir,
        )


def test_script_rejects_path_traversal(script_dir: Path):
    """Output con ../ per uscire da base_dir → DownloadError."""
    with pytest.raises(DownloadError, match="outside candidate base directory"):
        _fetch_payload(
            "script",
            {},
            {"command": "echo ok", "output": "../outside.csv"},
            base_dir=script_dir,
        )


def test_script_rejects_prefix_collision(tmp_path: Path):
    """Output con path che inizia come base_dir ma non è dentro → DownloadError.

    Regressione: str.startswith() è bypassabile.
    Esempio: base_dir=/tmp/candidate, output=/tmp/candidate_evil/out.csv
    """
    candidate = tmp_path / "candidate"
    candidate.mkdir()
    # Crea una directory sibling che inizia con lo stesso prefisso
    evil = tmp_path / "candidate_evil"
    evil.mkdir()
    evil_file = evil / "out.csv"

    with pytest.raises(DownloadError, match="outside candidate base directory"):
        _fetch_payload(
            "script",
            {},
            {"command": "echo ok", "output": str(evil_file)},
            base_dir=candidate,
        )


# ---------------------------------------------------------------------------
# Osservabilità: lo stderr del comando deve arrivare nel log mentre gira
# ---------------------------------------------------------------------------


def test_script_stderr_forwarded_to_log(script_dir: Path, capfd):
    """Regressione: ``capture_output`` teneva lo stderr nascosto fino alla fine.

    Un harvest di 78 minuti senza una riga di log è indistinguibile da un
    hang. Con il tee su stderr le righe del comando compaiono nel job log
    mentre il comando gira.
    """
    output_file = script_dir / "out.csv"
    script = _make_script(
        script_dir,
        output_file,
        f'echo "progress 1" >&2\necho "progress 2" >&2\necho "a,b" > {output_file}',
    )

    payload, _ = _fetch_payload(
        "script",
        {},
        {"command": f"bash {script}", "output": str(output_file)},
        base_dir=script_dir,
    )

    assert payload == b"a,b\n"
    err = capfd.readouterr().err
    assert "progress 1" in err
    assert "progress 2" in err
    assert "[script]" in err


def test_script_failure_keeps_tail_in_error(script_dir: Path):
    """Sul fallimento il messaggio porta le ultime righe, anche col tee."""
    output_file = script_dir / "missing.csv"
    script = _make_script(
        script_dir,
        output_file,
        'echo "errore specifico della fonte" >&2\nexit 3',
    )

    with pytest.raises(DownloadError, match="errore specifico della fonte"):
        _fetch_payload(
            "script",
            {},
            {"command": f"bash {script}", "output": str(output_file)},
            base_dir=script_dir,
        )


def test_script_non_utf8_stderr_non_blocca(script_dir: Path, capfd):
    """Byte non-UTF-8 sullo stderr non devono uccidere il reader.

    Con ``errors='strict'`` (default) la thread muore alla riga non
    decodificabile, la pipe smette di essere drenata e il figlio può bloccarsi
    fino a ``client.timeout``. Con ``errors='replace'`` le righe successive
    continuano ad arrivare nel log.
    """
    output_file = script_dir / "out.csv"
    script = _make_script(
        script_dir,
        output_file,
        'echo "prima" >&2\n'
        "printf '\\377\\376\\n' >&2\n"
        'echo "dopo" >&2\n'
        f'echo "a,b" > {output_file}',
    )

    payload, _ = _fetch_payload(
        "script",
        {},
        {"command": f"bash {script}", "output": str(output_file)},
        base_dir=script_dir,
    )

    assert payload == b"a,b\n"
    err = capfd.readouterr().err
    assert "prima" in err
    assert "dopo" in err
