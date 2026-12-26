"""Test di riferimento dei contratti architetturali (Fase 2.6, blocco 1.b).

Sono test di SOLO TEST sui contratti di schema e sugli invarianti
architetturali già verificabili senza implementare A–E.
"""

from __future__ import annotations

import pytest

from tests.contract_schemas import (
    validate_config_report,
    validate_pipeline_run_record,
)

pytestmark = [pytest.mark.contract, pytest.mark.pure_unit]


def _pipeline_run(**overrides):
    record = {
        "record_type": "pipeline_run",
        "record_schema_version": 1,
        "pipeline_run_id": "20261225T000000Z_abcdef12",
        "dataset": "esempio",
        "toolkit_version": "1.53.0",
        "started_at": "2026-12-25T00:00:00+00:00",
        "finished_at": "2026-12-25T00:00:01+00:00",
        "duration_seconds": 1.0,
        "status": "SUCCESS",
        "failure_kind": None,
        "error": None,
        "smoke": False,
        "steps": ["all"],
        "children": [
            {
                "kind": "year_run",
                "year": 2024,
                "run_id": "20261225T000000Z_12345678",
                "path": "data/_runs/esempio/2024/20261225T000000Z_12345678.json",
                "status": "SUCCESS",
            }
        ],
        "stages": [
            {
                "name": "mart_multi_year",
                "year": None,
                "execution": "SUCCESS",
                "validation": "PASSED",
                "publication": "PUBLISHED",
                "failure_kind": None,
                "error": None,
            }
        ],
        "validations": {"raw": {"passed": True}},
    }
    record.update(overrides)
    if "failure_kind" not in overrides:
        record["failure_kind"] = {
            "FAILED": "blocking",
            "SUCCESS_WITH_WARNINGS": "non_blocking",
        }.get(record["status"])
    return record


def _config_report(**overrides):
    report = {
        "ok": False,
        "errors": [
            {
                "code": "schema.dataset_years_empty",
                "message": "dataset.years vuoto",
                "field": "dataset.years",
            }
        ],
        "warnings": [
            {
                "code": "schema.legacy_key_unknown",
                "message": "campo non riconosciuto",
                "field": "mart.time_coverage",
            }
        ],
        "slug": "esempio",
        "schema_version": 1,
        "config_path": "/tmp/dataset.yml",
    }
    report.update(overrides)
    return report


class TestPipelineRunSchema:
    def test_record_valido(self):
        assert validate_pipeline_run_record(_pipeline_run()) == []

    def test_running_senza_finished_at(self):
        record = _pipeline_run(status="RUNNING", finished_at=None)
        assert validate_pipeline_run_record(record) == []

    def test_campo_mancante(self):
        record = _pipeline_run()
        del record["stages"]
        assert any("stages" in e for e in validate_pipeline_run_record(record))

    @pytest.mark.parametrize(
        "status", ["SUCCESS", "SUCCESS_WITH_WARNINGS", "DRY_RUN", "FAILED", "ABORTED"]
    )
    def test_stati_conclusi_validi(self, status):
        record = _pipeline_run(status=status)
        assert validate_pipeline_run_record(record) == []

    def test_stato_non_valido(self):
        assert any(
            "status non valido" in e
            for e in validate_pipeline_run_record(_pipeline_run(status="OK"))
        )

    @pytest.mark.parametrize(
        ("status", "failure_kind", "expected_ok"),
        [
            ("FAILED", "blocking", True),
            ("FAILED", None, False),
            ("SUCCESS_WITH_WARNINGS", "non_blocking", True),
            ("SUCCESS_WITH_WARNINGS", "blocking", False),
            ("SUCCESS", None, True),
            ("SUCCESS", "non_blocking", False),
        ],
    )
    def test_failure_kind_coerente_con_status(self, status, failure_kind, expected_ok):
        record = _pipeline_run(status=status, failure_kind=failure_kind)
        errors = validate_pipeline_run_record(record)
        assert (errors == []) is expected_ok

    def test_stage_tre_fatti_distinti_e_enum(self):
        record = _pipeline_run()
        record["stages"][0]["validation"] = "PASSED"
        record["stages"][0]["publication"] = "NOT_PUBLISHED"
        assert validate_pipeline_run_record(record) == []

        record["stages"][0]["publication"] = "UNKNOWN"
        assert any("publication non valido" in e for e in validate_pipeline_run_record(record))

    def test_child_collegamento_richiesto(self):
        record = _pipeline_run()
        del record["children"][0]["path"]
        assert any("children[0] campi mancanti" in e for e in validate_pipeline_run_record(record))


class TestConfigReportSchema:
    def test_report_valido(self):
        assert validate_config_report(_config_report()) == []

    def test_report_ok_senza_errori(self):
        assert validate_config_report(_config_report(ok=True, errors=[])) == []

    def test_ok_incoerente_con_errori(self):
        assert any(
            "ok=true richiede errors vuoto" in e
            for e in validate_config_report(_config_report(ok=True))
        )

    def test_errore_senza_codice_o_field(self):
        report = _config_report()
        report["errors"][0] = {"message": "x", "field": None}
        errors = validate_config_report(report)
        assert any("campi mancanti" in e and "code" in e for e in errors)

    def test_code_deve_avere_prefisso_stabile(self):
        report = _config_report()
        report["errors"][0]["code"] = "errore_generico"
        assert any("code non valido" in e for e in validate_config_report(report))

    def test_field_opzionale_ma_chiave_presente(self):
        report = _config_report()
        report["warnings"][0]["field"] = None
        assert validate_config_report(report) == []


def test_catalog_scan_ignora_cartella_staging(tmp_path):
    """C: la staging sotto data/.staging non è visibile allo scan catalogo."""
    from toolkit.domain.catalog import _scan_workspace_parquets

    repo = tmp_path / "repo-dati"
    (repo / "registry").mkdir(parents=True)

    final_clean = repo / "out/data/clean/demo/2024/demo_2024_clean.parquet"
    final_clean.parent.mkdir(parents=True)
    final_clean.write_bytes(b"clean")

    staged_clean = repo / "out/data/.staging/clean/demo/2024/run1/demo_2024_clean.parquet"
    staged_clean.parent.mkdir(parents=True)
    staged_clean.write_bytes(b"stage")

    final_mart = repo / "out/data/mart/demo/2024/mart_x.parquet"
    final_mart.parent.mkdir(parents=True)
    final_mart.write_bytes(b"mart")

    staged_mart = repo / "out/data/.staging/mart/demo/2024/run1/mart_x.parquet"
    staged_mart.parent.mkdir(parents=True)
    staged_mart.write_bytes(b"stage")

    entries = _scan_workspace_parquets(tmp_path)
    paths = sorted(e["path"] for e in entries)
    assert paths == sorted(
        [
            final_clean.relative_to(tmp_path).as_posix(),
            final_mart.relative_to(tmp_path).as_posix(),
        ]
    )
