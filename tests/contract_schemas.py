"""Schemi eseguibili dei contratti architetturali (Fase 2.6).

Helper di SOLO TEST: definiscono la forma attesa di ``PipelineRun`` e
``ConfigReport`` prima della loro implementazione, così i test dei blocchi
successivi possono riusarli per validare record e report reali.

Non importa codice di produzione e non è uno schema JSON formale: controlla
i campi minimi, i tipi e i vocabolari fissati in ``ARCHITECTURE_CONTRACT.md``.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

PIPELINE_RUN_REQUIRED_FIELDS = frozenset(
    {
        "record_type",
        "record_schema_version",
        "pipeline_run_id",
        "dataset",
        "toolkit_version",
        "started_at",
        "finished_at",
        "duration_seconds",
        "status",
        "failure_kind",
        "error",
        "smoke",
        "steps",
        "children",
        "stages",
        "validations",
    }
)
PIPELINE_RUN_STATUSES = frozenset(
    {"RUNNING", "SUCCESS", "SUCCESS_WITH_WARNINGS", "DRY_RUN", "FAILED", "ABORTED"}
)
FAILURE_KINDS = frozenset({"blocking", "non_blocking"})
STAGE_EXECUTION_STATES = frozenset({"SUCCESS", "FAILED", "SKIPPED", "NOT_RUN"})
STAGE_VALIDATION_STATES = frozenset({"PASSED", "FAILED", "NOT_RUN"})
STAGE_PUBLICATION_STATES = frozenset({"PUBLISHED", "NOT_PUBLISHED"})
CHILD_RUN_REQUIRED_FIELDS = frozenset({"kind", "year", "run_id", "path", "status"})
STAGE_REQUIRED_FIELDS = frozenset(
    {"name", "execution", "validation", "publication", "failure_kind"}
)

CONFIG_REPORT_REQUIRED_FIELDS = frozenset(
    {"ok", "errors", "warnings", "slug", "schema_version", "config_path"}
)
ISSUE_REQUIRED_FIELDS = frozenset({"code", "message", "field"})
ISSUE_CODE_PREFIXES = ("parse.", "schema.", "semantic.", "plan.")


def _non_empty_str(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _is_optional_str(value: Any) -> bool:
    return value is None or isinstance(value, str)


def validate_pipeline_run_record(record: Mapping[str, Any]) -> list[str]:
    """Ritorna le violazioni dello schema minimo di un record ``PipelineRun``."""
    errors: list[str] = []
    missing = sorted(PIPELINE_RUN_REQUIRED_FIELDS - set(record))
    if missing:
        errors.append(f"campi mancanti: {missing}")
        return errors

    if record.get("record_type") != "pipeline_run":
        errors.append("record_type deve essere 'pipeline_run'")
    if record.get("record_schema_version") != 1:
        errors.append("record_schema_version deve essere 1")
    for field in ("pipeline_run_id", "dataset", "toolkit_version", "started_at"):
        if not _non_empty_str(record.get(field)):
            errors.append(f"{field} deve essere una stringa non vuota")
    if not _is_optional_str(record.get("finished_at")):
        errors.append("finished_at deve essere stringa o null")
    status = record.get("status")
    if status not in PIPELINE_RUN_STATUSES:
        errors.append(f"status non valido: {status!r}")
    failure_kind = record.get("failure_kind")
    if failure_kind is not None and failure_kind not in FAILURE_KINDS:
        errors.append(f"failure_kind non valido: {failure_kind!r}")
    if status == "FAILED" and failure_kind != "blocking":
        errors.append("status FAILED richiede failure_kind='blocking'")
    if status == "SUCCESS_WITH_WARNINGS" and failure_kind != "non_blocking":
        errors.append("SUCCESS_WITH_WARNINGS richiede failure_kind='non_blocking'")
    if status in {"SUCCESS", "DRY_RUN", "ABORTED", "RUNNING"} and failure_kind is not None:
        errors.append(f"status {status} richiede failure_kind=null")
    if status == "RUNNING" and record.get("finished_at") is not None:
        errors.append("finished_at deve essere null con status RUNNING")
    if status != "RUNNING" and not _non_empty_str(record.get("finished_at")):
        errors.append("finished_at richiesto per record concluso")
    if not _is_optional_str(record.get("error")):
        errors.append("error deve essere stringa o null")
    if not isinstance(record.get("smoke"), bool):
        errors.append("smoke deve essere bool")
    if not isinstance(record.get("steps"), list):
        errors.append("steps deve essere una lista")
    if not isinstance(record.get("validations"), Mapping):
        errors.append("validations deve essere una mappa")

    children = record.get("children")
    if not isinstance(children, list):
        errors.append("children deve essere una lista")
    else:
        for index, child in enumerate(children):
            if not isinstance(child, Mapping):
                errors.append(f"children[{index}] deve essere un oggetto")
                continue
            missing_child = sorted(CHILD_RUN_REQUIRED_FIELDS - set(child))
            if missing_child:
                errors.append(f"children[{index}] campi mancanti: {missing_child}")
                continue
            if child.get("kind") != "year_run":
                errors.append(f"children[{index}].kind deve essere 'year_run'")
            if not isinstance(child.get("year"), int):
                errors.append(f"children[{index}].year deve essere int")
            for key in ("run_id", "path", "status"):
                if not _non_empty_str(child.get(key)):
                    errors.append(f"children[{index}].{key} deve essere non vuoto")

    stages = record.get("stages")
    if not isinstance(stages, list):
        errors.append("stages deve essere una lista")
    else:
        for index, stage in enumerate(stages):
            if not isinstance(stage, Mapping):
                errors.append(f"stages[{index}] deve essere un oggetto")
                continue
            missing_stage = sorted(STAGE_REQUIRED_FIELDS - set(stage))
            if missing_stage:
                errors.append(f"stages[{index}] campi mancanti: {missing_stage}")
                continue
            if not _non_empty_str(stage.get("name")):
                errors.append(f"stages[{index}].name deve essere non vuoto")
            for key, allowed in (
                ("execution", STAGE_EXECUTION_STATES),
                ("validation", STAGE_VALIDATION_STATES),
                ("publication", STAGE_PUBLICATION_STATES),
            ):
                if stage.get(key) not in allowed:
                    errors.append(f"stages[{index}].{key} non valido: {stage.get(key)!r}")
            stage_failure_kind = stage.get("failure_kind")
            if stage_failure_kind is not None and stage_failure_kind not in FAILURE_KINDS:
                errors.append(f"stages[{index}].failure_kind non valido: {stage_failure_kind!r}")

    return errors


def validate_config_report(report: Mapping[str, Any]) -> list[str]:
    """Ritorna le violazioni dello schema minimo di un ``ConfigReport``."""
    errors: list[str] = []
    missing = sorted(CONFIG_REPORT_REQUIRED_FIELDS - set(report))
    if missing:
        errors.append(f"campi mancanti: {missing}")
        return errors

    if not isinstance(report.get("ok"), bool):
        errors.append("ok deve essere bool")
    if not isinstance(report.get("schema_version"), int) or report.get("schema_version") < 1:
        errors.append("schema_version deve essere un intero >= 1")
    if not _is_optional_str(report.get("slug")):
        errors.append("slug deve essere stringa o null")
    if not _is_optional_str(report.get("config_path")):
        errors.append("config_path deve essere stringa o null")

    for section in ("errors", "warnings"):
        items = report.get(section)
        if not isinstance(items, list):
            errors.append(f"{section} deve essere una lista")
            continue
        for index, issue in enumerate(items):
            if not isinstance(issue, Mapping):
                errors.append(f"{section}[{index}] deve essere un oggetto")
                continue
            missing_issue = sorted(ISSUE_REQUIRED_FIELDS - set(issue))
            if missing_issue:
                errors.append(f"{section}[{index}] campi mancanti: {missing_issue}")
                continue
            code = issue.get("code")
            if not _non_empty_str(code) or not str(code).startswith(ISSUE_CODE_PREFIXES):
                errors.append(f"{section}[{index}].code non valido: {code!r}")
            if not _non_empty_str(issue.get("message")):
                errors.append(f"{section}[{index}].message deve essere non vuoto")
            if not _is_optional_str(issue.get("field")):
                errors.append(f"{section}[{index}].field deve essere stringa o null")

    if isinstance(report.get("ok"), bool) and isinstance(report.get("errors"), list):
        if report["ok"] and report["errors"]:
            errors.append("ok=true richiede errors vuoto")
        if not report["ok"] and not report["errors"]:
            errors.append("ok=false richiede almeno un errore")
    return errors
