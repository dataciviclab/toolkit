from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit.cli.app import app
from toolkit.core.io import write_json_atomic

pytestmark = pytest.mark.contract


def _run_raw(project_example: Path, runner) -> Path:
    """Run RAW layer on project-example, return config path."""
    config_path = project_example / "dataset.yml"
    run_result = runner.invoke(
        app,
        [
            "run",
            "raw",
            "--config",
            str(config_path),
        ],
    )
    assert run_result.exit_code == 0, run_result.output
    return config_path


def _assert_profile_written(project_example: Path) -> None:
    profile_dir = (
        project_example / "_smoke_out" / "data" / "raw" / "project_example" / "2022" / "_profile"
    )
    assert (profile_dir / "raw_profile.json").exists()


def test_cli_profile_raw_happy_path(project_example: Path, runner, chdir_tmp: Path) -> None:
    config_path = _run_raw(project_example, runner)

    profile_result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
        ],
    )
    assert profile_result.exit_code == 0, profile_result.output
    assert "Encoding:" in profile_result.output
    _assert_profile_written(project_example)


def test_inspect_profile_single_year(project_example: Path, runner, chdir_tmp: Path) -> None:
    config_path = _run_raw(project_example, runner)

    profile_result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )
    assert profile_result.exit_code == 0, profile_result.output
    assert "Encoding:" in profile_result.output
    _assert_profile_written(project_example)


@pytest.mark.policy
def test_inspect_profile_generates_and_refreshes_profile(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """`inspect --regenerate-profile` rigenera davvero il profilo RAW."""
    config_path = project_example / "dataset.yml"
    raw_year = project_example / "_smoke_out" / "data" / "raw" / "project_example" / "2022"
    raw_year.mkdir(parents=True)
    data_file = raw_year / "ispra_dettaglio_comunale_2022.csv"
    data_file.write_text("comune;anno\nRoma;2022\n", encoding="utf-8")

    profile_dir = raw_year / "_profile"
    profile_dir.mkdir()
    stale = profile_dir / "raw_profile.json"
    stale.write_text(json.dumps({"row_count": 999, "columns_raw": ["stale"]}), encoding="utf-8")

    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
            "--year",
            "2022",
            "--regenerate-profile",
        ],
    )

    assert result.exit_code == 0, result.output
    payload = json.loads(stale.read_text(encoding="utf-8"))
    assert payload["row_count"] == 1
    assert payload["columns_raw"] == ["comune", "anno"]
    assert "null_counts" in payload
    assert "Colonne:" in result.output


@pytest.mark.policy
def test_inspect_profile_is_read_only_by_default(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """Senza --regenerate-profile l'ispezione legge l'artefatto e non lo tocca."""
    config_path = project_example / "dataset.yml"
    raw_year = project_example / "_smoke_out" / "data" / "raw" / "project_example" / "2022"
    raw_year.mkdir(parents=True)
    (raw_year / "ispra_dettaglio_comunale_2022.csv").write_text(
        "comune;anno\nRoma;2022\n", encoding="utf-8"
    )
    profile_dir = raw_year / "_profile"
    profile_dir.mkdir()
    stale = profile_dir / "raw_profile.json"
    original = json.dumps({"row_count": 999, "columns_raw": ["stale"]})
    stale.write_text(original, encoding="utf-8")

    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )

    assert result.exit_code == 0, result.output
    assert stale.read_text(encoding="utf-8") == original
    assert "Colonne:" in result.output


@pytest.mark.contract
def test_inspect_profile_missing_artifact_fails_without_writing(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """Senza profilo e senza flag esplicito: errore, nessun file creato."""
    config_path = project_example / "dataset.yml"
    raw_year = project_example / "_smoke_out" / "data" / "raw" / "project_example" / "2022"
    raw_year.mkdir(parents=True)
    (raw_year / "ispra_dettaglio_comunale_2022.csv").write_text(
        "comune;anno\nRoma;2022\n", encoding="utf-8"
    )

    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "-l",
            "raw",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )

    assert result.exit_code != 0
    assert "--regenerate-profile" in result.output
    assert not (raw_year / "_profile").exists()


@pytest.mark.contract
def test_inspect_profile_wrong_layer_has_no_side_effects(
    project_example: Path, runner, chdir_tmp: Path
) -> None:
    """Senza `-l raw` il comando fallisce prima di creare/scrivere il profilo."""
    config_path = project_example / "dataset.yml"
    raw_year = project_example / "_smoke_out" / "data" / "raw" / "project_example" / "2022"

    result = runner.invoke(
        app,
        [
            "inspect",
            "config",
            "--mode",
            "profile",
            "--config",
            str(config_path),
            "--year",
            "2022",
        ],
    )

    assert result.exit_code != 0
    assert "mode=profile" in result.output and "layer=raw" in result.output
    assert not raw_year.exists()


def test_inspect_config_profile_requires_config(tmp_path: Path, runner, chdir_tmp: Path) -> None:
    """inspect config --mode profile senza --config deve dare errore."""
    result = runner.invoke(app, ["inspect", "config", "--mode", "profile"])
    assert result.exit_code != 0, f"Expected failure, got:\n{result.output}"


def test_write_json_atomic_handles_nan(tmp_path: Path) -> None:
    """write_json_atomic should not raise on NaN/inf float values (pandas NaT edge case)."""
    p = tmp_path / "out.json"
    data = {
        "col1": float("nan"),
        "col2": float("inf"),
        "col3": float("-inf"),
        "col4": 3.14,
        "normal": 42,
    }
    write_json_atomic(p, data)
    loaded = json.loads(p.read_text())
    assert loaded["normal"] == 42
    assert loaded["col1"] == "nan"
    assert loaded["col2"] == "inf"
    assert loaded["col3"] == "-inf"
    assert loaded["col4"] == 3.14


def test_write_json_atomic_raises_for_unknown_types(tmp_path: Path) -> None:
    """write_json_atomic should raise for types it cannot handle."""
    p = tmp_path / "out.json"
    data = {"col1": set([1, 2, 3])}
    with pytest.raises(TypeError):
        write_json_atomic(p, data)


@pytest.fixture
def _mock_preview_url(monkeypatch):
    """Fixture che sostituisce preview_url con un mock che cattura known_skip."""
    from types import SimpleNamespace
    import toolkit.profile.preview as preview_mod

    captured: dict = {}

    def _mock(url, *, known_encoding=None, known_delim=None, known_decimal=None, known_skip=None):
        captured["known_skip"] = known_skip
        return SimpleNamespace(
            url=url,
            status="success",
            reachable=True,
            http_status=200,
            file_size=100,
            resource_format="CSV",
            encoding_suggested="utf-8",
            delim_suggested=",",
            decimal_suggested=None,
            skip_suggested=0,
            columns=["a", "b"],
            col_types={},
            read_cfg={"delim": ",", "header": True},
            read_mode="fallback",
            read_source="auto",
            preview_row_count=10,
            sample_rows_count=10,
            rows_scanned=10,
            row_count_estimate=10,
            sampled=False,
            missingness_top=[],
            warnings=[],
            rejected_rows=None,
            reject_reasons={},
            strict_readable=None,
            robust_read_suggested=False,
            mapping_suggestions={},
            granularity="comune",
            year_min=None,
            year_max=None,
        )

    monkeypatch.setattr(preview_mod, "preview_url", _mock)
    return captured
