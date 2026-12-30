"""Blocco C: staging, pubblicazione atomica, verifica hash e consumer."""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from tests.helpers import write_parquet
from toolkit.cli import cmd_run
from toolkit.core.config import ensure_dict, load_config
from toolkit.cli.app import app
from toolkit.core.publication import (
    PUBLICATION_MARKER,
    REMOTE_UNVERIFIED_STATUS,
    PublicationIntegrityError,
    assert_published_file,
    discard_staging,
    prepare_staging,
    publish_staged,
    verify_publication,
)
from toolkit.domain.readiness import review_readiness
from toolkit.domain.readiness import summary as readiness_summary
from toolkit.domain.path_resolver import payload_for_year

pytestmark = [pytest.mark.contract, pytest.mark.core]


def _write_project(
    tmp_path: Path,
    *,
    name: str = "demo",
    years: list[int] | None = None,
    fail_on_error: bool = True,
    required_columns: list[str] | None = None,
    mart_tables: list[dict] | None = None,
    mart_validate: dict | None = None,
) -> tuple[Path, Path]:
    years = years or [2024]
    (tmp_path / "data").mkdir(parents=True, exist_ok=True)
    (tmp_path / "sql").mkdir(parents=True, exist_ok=True)
    (tmp_path / "data" / "input.csv").write_text("valore\n10\n20\n", encoding="utf-8")
    (tmp_path / "sql" / "clean.sql").write_text(
        "SELECT CAST(valore AS INTEGER) AS valore FROM raw_input", encoding="utf-8"
    )
    (tmp_path / "sql" / "mart.sql").write_text(
        "SELECT SUM(valore) AS totale FROM clean_input", encoding="utf-8"
    )
    tables = mart_tables or [{"name": "totale", "sql": "sql/mart.sql"}]
    config: dict = {
        "root": str(tmp_path / "out"),
        "dataset": {"name": name, "years": years},
        "raw": {
            "output_policy": "overwrite",
            "sources": [
                {
                    "name": "input",
                    "type": "local_file",
                    "args": {"path": "data/input.csv", "filename": "input.csv"},
                }
            ],
        },
        "clean": {
            "sql": "sql/clean.sql",
            "read": {"delim": ",", "encoding": "utf-8"},
            "required_columns": required_columns or ["valore"],
        },
        "mart": {"tables": tables},
        "validation": {"fail_on_error": fail_on_error},
    }
    if mart_validate:
        config["mart"]["validate"] = mart_validate
    config_path = tmp_path / "dataset.yml"
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")
    return config_path, tmp_path / "out"


def _layer_dir(root: Path, layer: str, name: str = "demo", year: int = 2024) -> Path:
    return root / "data" / layer / name / str(year)


def _staging_has_files(root: Path) -> bool:
    staging = root / "data" / ".staging"
    return staging.exists() and any(staging.rglob("*"))


def test_pipeline_success_publishes_atomically_and_single_metadata_write(
    tmp_path: Path, monkeypatch
) -> None:
    config_path, root = _write_project(tmp_path)
    import toolkit.clean.run as clean_run
    import toolkit.mart.run as mart_run
    import toolkit.raw.run as raw_run

    counts = {"raw": 0, "clean": 0, "mart": 0}
    for module, key in ((raw_run, "raw"), (clean_run, "clean"), (mart_run, "mart")):
        real = module.write_metadata

        def _counting(folder, data, filename="metadata.json", _real=real, _key=key):
            counts[_key] += 1
            return _real(folder, data, filename=filename)

        monkeypatch.setattr(module, "write_metadata", _counting)

    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "passed"
    assert counts == {"raw": 1, "clean": 1, "mart": 1}
    assert not _staging_has_files(root)

    for layer in ("raw", "clean", "mart"):
        directory = _layer_dir(root, layer)
        metadata = json.loads((directory / "metadata.json").read_text(encoding="utf-8"))
        assert metadata.get("metadata_schema_version") == 1
        assert metadata.get(PUBLICATION_MARKER) == 1
        check = verify_publication(directory)
        assert check.status == "valid"
        assert check.is_valid is True
        serialized = json.dumps(metadata, ensure_ascii=False)
        assert ".staging" not in serialized
        assert str(root) not in serialized

    raw_meta = json.loads((_layer_dir(root, "raw") / "metadata.json").read_text())
    assert raw_meta["primary_output_file"] == "input.csv"
    assert raw_meta["sources"] == [{"name": "input", "output_file": "input.csv"}]
    clean_meta = json.loads((_layer_dir(root, "clean") / "metadata.json").read_text())
    assert clean_meta["sql_rendered"] == "data/clean/demo/2024/_run/clean_rendered.sql"
    mart_meta = json.loads((_layer_dir(root, "mart") / "metadata.json").read_text())
    assert mart_meta["output_paths"] == ["data/mart/demo/2024/totale.parquet"]


def test_clean_validation_failure_preserves_previous_publication(tmp_path: Path) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"

    clean_dir = _layer_dir(root, "clean")
    clean_file = clean_dir / "demo_2024_clean.parquet"
    mart_dir = _layer_dir(root, "mart")
    mart_file = mart_dir / "totale.parquet"
    clean_bytes = clean_file.read_bytes()
    clean_meta_text = (clean_dir / "metadata.json").read_text(encoding="utf-8")
    mart_bytes = mart_file.read_bytes()
    mart_meta_text = (mart_dir / "metadata.json").read_text(encoding="utf-8")

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["clean"]["required_columns"] = ["valore", "colonna_inesistente"]
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    assert clean_file.read_bytes() == clean_bytes
    assert (clean_dir / "metadata.json").read_text(encoding="utf-8") == clean_meta_text
    assert mart_file.read_bytes() == mart_bytes
    assert (mart_dir / "metadata.json").read_text(encoding="utf-8") == mart_meta_text
    assert not _staging_has_files(root)
    assert verify_publication(clean_dir).status == "valid"
    assert verify_publication(mart_dir).status == "valid"


def test_fail_on_error_false_never_publishes_invalid_output(tmp_path: Path) -> None:
    config_path, root = _write_project(
        tmp_path,
        fail_on_error=False,
        required_columns=["valore", "colonna_inesistente"],
    )
    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["steps"]["2024"]["validate"] == "failed"
    clean_dir = _layer_dir(root, "clean")
    mart_dir = _layer_dir(root, "mart")
    assert not (clean_dir / "demo_2024_clean.parquet").exists()
    assert not (clean_dir / "metadata.json").exists()
    assert not list(mart_dir.glob("*.parquet")) if mart_dir.exists() else True
    assert not _staging_has_files(root)


def test_multi_year_validation_failure_preserves_previous_and_does_not_cleanup_stale(
    tmp_path: Path,
) -> None:
    config_path, root = _write_project(
        tmp_path,
        years=[2024, 2025],
        mart_tables=[{"name": "totale", "sql": "sql/mart.sql", "years": [2024, 2025]}],
    )
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"

    mart_dir = root / "data" / "mart" / "demo"
    flat_file = mart_dir / "totale.parquet"
    flat_bytes = flat_file.read_bytes()
    metadata_text = (mart_dir / "metadata.json").read_text(encoding="utf-8")
    stale = mart_dir / "vecchio.parquet"
    stale.write_bytes(b"stale")

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["mart"]["validate"] = {
        "table_rules": {
            "totale": {
                "required_columns": ["totale", "colonna_inesistente"],
                "min_rows": 1,
            }
        }
    }
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    results = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert results["status"] == "failed"
    assert flat_file.read_bytes() == flat_bytes
    assert (mart_dir / "metadata.json").read_text(encoding="utf-8") == metadata_text
    # cleanup stale avviene solo dopo un commit riuscito: resta sul disco
    assert stale.exists()
    assert not _staging_has_files(root)
    assert verify_publication(mart_dir).status == "valid"


def test_raw_reuse_with_staging_is_published_and_valid(tmp_path: Path) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    first = json.loads((_layer_dir(root, "raw") / "metadata.json").read_text())
    assert first["fingerprints"]["input"]["status"] == "fetched"

    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    second = json.loads((_layer_dir(root, "raw") / "metadata.json").read_text())
    assert second["fingerprints"]["input"]["status"] == "unchanged"
    assert verify_publication(_layer_dir(root, "raw")).status == "valid"
    assert not _staging_has_files(root)


def test_orphan_staging_is_removed_on_next_run(tmp_path: Path) -> None:
    config_path, root = _write_project(tmp_path)
    orphan = root / "data" / ".staging" / "clean" / "demo" / "2024" / "orphan"
    orphan.mkdir(parents=True, exist_ok=True)
    (orphan / "junk.parquet").write_bytes(b"junk")

    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    assert not orphan.exists()
    assert not _staging_has_files(root)


def test_crash_between_output_and_metadata_is_detected_as_incoherent(
    tmp_path: Path, monkeypatch
) -> None:
    import toolkit.core.publication as publication

    root = tmp_path / "out"
    staged = prepare_staging(root, "clean", "demo", 2024)
    parquet = staged.stage_dir / "demo_2024_clean.parquet"
    parquet.write_bytes(b"new-content")
    import hashlib

    sha = hashlib.sha256(b"new-content").hexdigest()
    metadata = {
        "layer": "clean",
        "dataset": "demo",
        "year": 2024,
        PUBLICATION_MARKER: 1,
        "outputs": [{"file": parquet.name, "sha256": sha, "bytes": len(b"new-content")}],
    }
    (staged.stage_dir / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")

    # pubblicazione precedente valida
    staged.final_dir.mkdir(parents=True, exist_ok=True)
    old_bytes = b"old-content"
    old_file = staged.final_dir / parquet.name
    old_file.write_bytes(old_bytes)
    old_sha = hashlib.sha256(old_bytes).hexdigest()
    old_meta = {
        "layer": "clean",
        "dataset": "demo",
        "year": 2024,
        PUBLICATION_MARKER: 1,
        "outputs": [{"file": old_file.name, "sha256": old_sha, "bytes": len(old_bytes)}],
    }
    old_metadata_text = json.dumps(old_meta)
    (staged.final_dir / "metadata.json").write_text(old_metadata_text, encoding="utf-8")
    assert verify_publication(staged.final_dir).status == "valid"

    real_replace = os.replace

    def failing_replace(src, dst):
        if Path(dst).name == "metadata.json":
            raise OSError("crash prima del commit marker")
        return real_replace(src, dst)

    monkeypatch.setattr(publication.os, "replace", failing_replace)
    with pytest.raises(OSError):
        publish_staged(staged)

    # file nuovo pubblicato, metadata vecchio rimasto: incoerenza rilevata
    assert old_file.read_bytes() == b"new-content"
    assert (staged.final_dir / "metadata.json").read_text(encoding="utf-8") == old_metadata_text
    check = verify_publication(staged.final_dir)
    assert check.status == "incoherent"
    assert any("sha256" in error or "bytes" in error for error in check.errors)
    with pytest.raises(PublicationIntegrityError):
        assert_published_file(old_file)
    discard_staging(staged)


def test_consumers_detect_tampered_publication_and_legacy_stays_readable(
    tmp_path: Path,
) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    cfg = load_config(str(config_path))
    assert cfg is not None
    clean_dir = _layer_dir(root, "clean")
    clean_file = clean_dir / "demo_2024_clean.parquet"

    # file ancora parquet valido ma diverso da quanto dichiarato nel metadata
    write_parquet(clean_file, "CREATE TABLE t AS SELECT 999 AS valore")

    summary = readiness_summary(str(config_path), 2024)
    clean_summary = summary["layers"]["clean"]
    assert clean_summary["state"] == "incoherent"
    assert clean_summary["publication"]["status"] == "incoherent"
    assert "clean_publication_incoherent" in summary["warnings"]
    assert summary["layers"]["mart"]["state"] == "present"

    payload = payload_for_year(cfg, 2024)
    assert payload["paths"]["clean"]["publication"]["status"] == "incoherent"

    runner = CliRunner()
    inspect_result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2024", "--json"])
    assert inspect_result.exit_code == 0, inspect_result.output
    inspect_layers = json.loads(inspect_result.output)["layers"]
    assert inspect_layers["clean"]["publication"]["status"] == "incoherent"

    validate_result = runner.invoke(
        app, ["validate", "-c", str(config_path), "--year", "2024", "--layer", "clean"]
    )
    assert validate_result.exit_code != 0
    assert (
        "sha256" in validate_result.output
        or "bytes diversi" in validate_result.output
        or "incoherent" in validate_result.output
    )

    provenance_result = runner.invoke(
        app,
        [
            "inspect",
            "provenance",
            "-c",
            str(config_path),
            "--year",
            "2024",
            "--layer",
            "clean",
            "--source",
            "local",
        ],
    )
    assert provenance_result.exit_code != 0
    assert (
        "incoherent" in provenance_result.output.lower()
        or "pubblicazione" in provenance_result.output.lower()
    )

    from toolkit.core.duckdb_shape import parquet_preview, parquet_row_count, parquet_schema
    from toolkit.domain.column_values import build_column_values_profile
    from toolkit.domain.layer import clean_preview
    from toolkit.registry.schema_reader import parquet_columns

    for call in (
        lambda: assert_published_file(clean_file),
        lambda: parquet_schema(clean_file),
        lambda: parquet_row_count(clean_file),
        lambda: parquet_preview(clean_file),
        lambda: build_column_values_profile(clean_file, [{"name": "valore", "role": "dimension"}]),
        lambda: clean_preview(str(config_path), layer="clean", year=2024),
        lambda: parquet_columns(clean_file, {}),
    ):
        with pytest.raises(PublicationIntegrityError):
            call()

    # metadata legacy senza sha: leggibile ma non dichiarato valido
    legacy = json.loads((clean_dir / "metadata.json").read_text(encoding="utf-8"))
    legacy.pop(PUBLICATION_MARKER, None)
    legacy["outputs"] = [{"file": clean_file.name}]
    (clean_dir / "metadata.json").write_text(json.dumps(legacy), encoding="utf-8")
    legacy_summary = readiness_summary(str(config_path), 2024)
    assert legacy_summary["layers"]["clean"]["state"] == "present"
    assert legacy_summary["layers"]["clean"]["publication"]["status"] == "legacy_unverified"
    assert assert_published_file(clean_file).status == "legacy_unverified"
    assert clean_preview(str(config_path), layer="clean", year=2024)["column_count"] == 1

    # Anche un metadata pre-C con sha/bytes vecchi o non corrispondenti resta
    # legacy leggibile: la verifica stretta vale solo per publication_schema_version.
    legacy["outputs"] = [
        {"file": clean_file.name, "sha256": "0" * 64, "bytes": 1},
    ]
    (clean_dir / "metadata.json").write_text(json.dumps(legacy), encoding="utf-8")
    legacy_summary = readiness_summary(str(config_path), 2024)
    assert legacy_summary["layers"]["clean"]["state"] == "present"
    assert legacy_summary["layers"]["clean"]["publication"]["status"] == "legacy_unverified"
    assert assert_published_file(clean_file).status == "legacy_unverified"
    assert clean_preview(str(config_path), layer="clean", year=2024)["column_count"] == 1


def test_missing_output_and_staging_invisible_to_consumers(tmp_path: Path) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    mart_file = _layer_dir(root, "mart") / "totale.parquet"
    mart_file.unlink()
    check = verify_publication(_layer_dir(root, "mart"))
    assert check.status == "incoherent"
    assert any("mancante" in error for error in check.errors)

    # Staging non visibile a readiness/path resolver: senza output finale il
    # clean risulta assente anche se esiste un parquet in staging.
    clean_dir = _layer_dir(root, "clean")
    for p in clean_dir.iterdir():
        p.unlink() if p.is_file() else None
    import shutil

    shutil.rmtree(clean_dir, ignore_errors=True)
    staged = root / "data" / ".staging" / "clean" / "demo" / "2024" / "orphan"
    staged.mkdir(parents=True, exist_ok=True)
    (staged / "demo_2024_clean.parquet").write_bytes(b"not-published")
    cfg = load_config(str(config_path))
    assert cfg is not None
    payload = payload_for_year(cfg, 2024)
    assert payload["paths"]["clean"]["output"] == str(clean_dir / "demo_2024_clean.parquet")
    summary = readiness_summary(str(config_path), 2024)
    assert summary["layers"]["clean"]["state"] == "missing"
    assert summary["layers"]["clean"]["publication"]["status"] == "missing_metadata"


def test_verification_is_deduplicated_across_read_views(tmp_path: Path, monkeypatch) -> None:
    config_path, _root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    cfg = load_config(str(config_path))
    assert cfg is not None

    import toolkit.core.publication as publication

    publication.clear_publication_cache()
    calls: list[str] = []
    real_sha = publication.sha256_file

    def _spy(path):
        calls.append(Path(path).name)
        return real_sha(path)

    monkeypatch.setattr(publication, "sha256_file", _spy)

    summary = readiness_summary(str(config_path), 2024)
    assert summary["layers"]["clean"]["publication"]["status"] == "valid"
    review = review_readiness(str(config_path), 2024)
    assert review["check_count"] > 0
    assert review["layers"]["clean"]["publication"]["status"] == "valid"
    # payload_for_year verifica una volta per layer; summary/review riusano
    # l'esito in-invocazione senza ri-hashare gli stessi file.
    assert sorted(calls) == ["demo_2024_clean.parquet", "input.csv", "totale.parquet"]


def test_verification_cache_invalidates_when_file_changes(tmp_path: Path) -> None:
    import toolkit.core.publication as publication

    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    clean_dir = _layer_dir(root, "clean")
    clean_file = clean_dir / "demo_2024_clean.parquet"

    publication.clear_publication_cache()
    assert verify_publication(clean_dir).status == "valid"
    write_parquet(clean_file, "CREATE TABLE t AS SELECT 999 AS valore")
    assert verify_publication(clean_dir).status == "incoherent"


def test_remote_publications_are_explicitly_unverified() -> None:
    urls = (
        "gs://bucket/demo.parquet",
        "s3://bucket/demo.parquet",
        "http://example.test/demo.parquet",
        "https://storage.googleapis.com/bucket/demo.parquet",
    )
    for url in urls:
        for source in (url, Path(url)):
            check = assert_published_file(source)
            assert check.status == REMOTE_UNVERIFIED_STATUS
            assert check.ok is True
            assert check.is_valid is False
            assert any("solo locale" in warning for warning in check.warnings)


def test_metadata_schema_v1_is_not_a_verification_branch(tmp_path: Path) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    clean_dir = _layer_dir(root, "clean")
    metadata = json.loads((clean_dir / "metadata.json").read_text(encoding="utf-8"))
    assert metadata["metadata_schema_version"] == 1
    assert metadata[PUBLICATION_MARKER] == 1

    metadata.pop(PUBLICATION_MARKER)
    metadata["outputs"] = [{"file": "demo_2024_clean.parquet"}]
    (clean_dir / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")
    summary = readiness_summary(str(config_path), 2024)
    assert summary["layers"]["clean"]["state"] == "present"
    assert summary["layers"]["clean"]["publication"]["status"] == "legacy_unverified"
    assert verify_publication(clean_dir).status == "legacy_unverified"
    assert (
        assert_published_file(clean_dir / "demo_2024_clean.parquet").status == "legacy_unverified"
    )


def test_attempt_and_artifact_are_shown_separately_after_failed_attempt(
    tmp_path: Path,
) -> None:
    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    clean_dir = _layer_dir(root, "clean")
    mart_dir = _layer_dir(root, "mart")
    clean_meta = json.loads((clean_dir / "metadata.json").read_text(encoding="utf-8"))
    mart_meta = json.loads((mart_dir / "metadata.json").read_text(encoding="utf-8"))
    old_run_id = clean_meta["run_id"]

    initial = readiness_summary(str(config_path), 2024)
    clean_initial = initial["layers"]["clean"]
    assert clean_initial["attempt"]["run_id"] == old_run_id
    assert clean_initial["artifact"]["run_id"] == old_run_id
    assert clean_initial["publication"]["status"] == "valid"

    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    config["clean"]["required_columns"] = ["valore", "colonna_inesistente"]
    config_path.write_text(yaml.safe_dump(config, sort_keys=False), encoding="utf-8")

    result = cmd_run._run_pipeline(str(config_path), dry_run=False)
    assert result["status"] == "failed"

    failed = readiness_summary(str(config_path), 2024)
    clean_failed = failed["layers"]["clean"]
    assert clean_failed["attempt"]["status"] == "FAILED"
    assert clean_failed["attempt"]["run_id"] != old_run_id
    assert clean_failed["attempt"]["validation_passed"] is False
    # il tentativo fallito non è un commit: l'artefatto corrente resta il vecchio
    assert clean_failed["artifact"]["run_id"] == old_run_id
    assert clean_failed["artifact"]["publication"]["status"] == "valid"
    assert clean_failed["publication"]["status"] == "valid"
    assert clean_failed["state"] == "present"
    mart_failed = failed["layers"]["mart"]
    assert mart_failed["artifact"]["run_id"] == mart_meta.get("run_id")
    assert mart_failed["artifact"]["publication"]["status"] == "valid"
    assert verify_publication(clean_dir).status == "valid"
    assert verify_publication(mart_dir).status == "valid"

    review = review_readiness(str(config_path), 2024)
    assert review["layers"]["clean"]["attempt"]["status"] == "FAILED"
    assert review["layers"]["clean"]["artifact"]["run_id"] == old_run_id

    runner = CliRunner()
    inspect_result = runner.invoke(app, ["inspect", "-c", str(config_path), "-y", "2024", "--json"])
    assert inspect_result.exit_code == 0, inspect_result.output
    inspect_layers = json.loads(inspect_result.output)["layers"]
    assert inspect_layers["clean"]["attempt"]["status"] == "FAILED"
    assert inspect_layers["clean"]["artifact"]["run_id"] == old_run_id


def test_partial_replace_crash_without_previous_metadata_is_never_valid(
    tmp_path: Path, monkeypatch
) -> None:
    import hashlib
    import toolkit.core.publication as publication

    root = tmp_path / "out"
    staged = prepare_staging(root, "clean", "demo", 2024)
    first = staged.stage_dir / "a.parquet"
    second = staged.stage_dir / "b.parquet"
    first.write_bytes(b"new-a")
    second.write_bytes(b"new-b")
    metadata = {
        "layer": "clean",
        "dataset": "demo",
        "year": 2024,
        PUBLICATION_MARKER: 1,
        "outputs": [
            {"file": "a.parquet", "sha256": hashlib.sha256(b"new-a").hexdigest(), "bytes": 5},
            {"file": "b.parquet", "sha256": hashlib.sha256(b"new-b").hexdigest(), "bytes": 5},
        ],
    }
    (staged.stage_dir / "metadata.json").write_text(json.dumps(metadata), encoding="utf-8")

    real_replace = os.replace
    calls = {"n": 0}

    def failing_replace(src, dst):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("crash after first output")
        return real_replace(src, dst)

    monkeypatch.setattr(publication.os, "replace", failing_replace)
    with pytest.raises(OSError):
        publish_staged(staged)

    # un solo output presente, nessun metadata: mai valido
    assert staged.final_dir.joinpath("a.parquet").exists()
    assert not staged.final_dir.joinpath("b.parquet").exists()
    assert not staged.final_dir.joinpath("metadata.json").exists()
    assert verify_publication(staged.final_dir).status == "missing_metadata"
    discard_staging(staged)
    assert not staged.final_dir.joinpath("metadata.json").exists()


def test_parquet_row_counts_and_registry_propagate_integrity_error(tmp_path: Path) -> None:
    from toolkit.core.duckdb_shape import parquet_row_counts
    from toolkit.registry.layout import load_manifest
    from toolkit.registry.schema_reader import clean_partition_rows

    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    clean_file = _layer_dir(root, "clean") / "demo_2024_clean.parquet"
    write_parquet(clean_file, "CREATE TABLE t AS SELECT 999 AS valore")

    manifest = load_manifest(config_path)
    assert manifest is not None
    with pytest.raises(PublicationIntegrityError):
        parquet_row_counts([clean_file])
    with pytest.raises(PublicationIntegrityError):
        clean_partition_rows(manifest)


def test_raw_validation_single_read_and_hash_pass(tmp_path: Path, monkeypatch) -> None:
    import toolkit.core.publication as publication
    import toolkit.raw.validate as raw_validate

    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"

    publication.clear_publication_cache()
    read_calls: list[str] = []
    real_read_bytes = Path.read_bytes

    def _spy_read_bytes(self: Path) -> bytes:
        read_calls.append(self.name)
        return real_read_bytes(self)

    hash_calls: list[int] = []
    real_sha256_bytes = raw_validate.sha256_bytes

    def _spy_sha256_bytes(payload: bytes) -> str:
        hash_calls.append(len(payload))
        return real_sha256_bytes(payload)

    publication_hash_calls: list[str] = []
    real_sha256_file = publication.sha256_file

    def _spy_sha256_file(path: Path) -> str:
        publication_hash_calls.append(Path(path).name)
        return real_sha256_file(path)

    monkeypatch.setattr(Path, "read_bytes", _spy_read_bytes)
    monkeypatch.setattr(raw_validate, "sha256_bytes", _spy_sha256_bytes)
    monkeypatch.setattr(publication, "sha256_file", _spy_sha256_file)

    summary = raw_validate.run_raw_validation(
        str(root),
        "demo",
        2024,
        logging.getLogger("test.raw.single_pass"),
    )
    assert summary["passed"] is True
    assert read_calls == ["input.csv"]
    assert len(hash_calls) == 1
    assert publication_hash_calls == []


def test_publish_false_discards_own_staging_for_raw_and_clean(tmp_path: Path) -> None:
    import toolkit.clean.run as clean_run
    import toolkit.raw.run as raw_run

    config_path, root = _write_project(tmp_path)
    config = yaml.safe_load(config_path.read_text(encoding="utf-8"))
    logger = logging.getLogger("test.publish.false")
    config["raw"]["sources"][0]["args"]["path"] = str(tmp_path / "data" / "input.csv")

    raw_run.run_raw(
        "demo",
        2024,
        str(root),
        config["raw"],
        logger,
        base_dir=tmp_path,
        output_cfg=ensure_dict(config.get("output")),
        clean_cfg=ensure_dict(config["clean"]),
        publish=False,
    )
    assert not _staging_has_files(root)
    assert not (_layer_dir(root, "raw") / "input.csv").exists()

    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    clean_run.run_clean(
        "demo",
        2024,
        str(root),
        config["clean"],
        logger,
        base_dir=tmp_path,
        output_cfg=ensure_dict(config.get("output")),
        raw_sources=config["raw"].get("sources", []),
        raw_enabled=True,
        publish=False,
    )
    assert not _staging_has_files(root)
    assert verify_publication(_layer_dir(root, "clean")).status == "valid"


def test_standalone_validate_multi_year_flat(tmp_path: Path) -> None:
    config_path, root = _write_project(
        tmp_path,
        years=[2024],
        mart_tables=[{"name": "totale", "sql": "sql/mart.sql", "years": [2024]}],
    )
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"

    runner = CliRunner()
    ok = runner.invoke(
        app,
        ["validate", "-c", str(config_path), "--year", "2024", "--layer", "mart", "--json"],
    )
    assert ok.exit_code == 0, ok.output
    payload = json.loads(ok.output)
    mart = payload["results"]["2024"]["mart"]
    assert mart["passed"] is True
    assert mart["summary"]["publication"]["status"] == "valid"

    flat_file = root / "data" / "mart" / "demo" / "totale.parquet"
    write_parquet(flat_file, "CREATE TABLE t AS SELECT 999 AS totale")
    tampered = runner.invoke(
        app,
        ["validate", "-c", str(config_path), "--year", "2024", "--layer", "mart", "--json"],
    )
    assert tampered.exit_code != 0, tampered.output
    payload = json.loads(tampered.output)
    mart = payload["results"]["2024"]["mart"]
    assert mart["passed"] is False
    assert mart["summary"]["publication"]["status"] == "incoherent"
    assert any("sha256" in error or "bytes diversi" in error for error in mart["errors"])


def test_standalone_validate_clean_without_raw_warns_and_passes(tmp_path: Path) -> None:
    import shutil

    config_path, root = _write_project(tmp_path)
    assert cmd_run._run_pipeline(str(config_path), dry_run=False)["status"] == "passed"
    shutil.rmtree(_layer_dir(root, "raw"))

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["validate", "-c", str(config_path), "--year", "2024", "--layer", "clean", "--json"],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.output)
    clean = payload["results"]["2024"]["clean"]
    assert clean["passed"] is True
    assert any("Missing RAW dir" in warning for warning in clean["warnings"])
    assert clean["summary"]["publication"]["status"] == "valid"
