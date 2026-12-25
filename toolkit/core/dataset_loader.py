"""Lettura leggera di dataset.yml — pattern condivisi tra script DI e toolkit.

Centralizza la logica di lettura YAML che era duplicata in 6 script
di ``dataset-incubator``. Non fa validazione Pydantic piena
(vedi ``toolkit.core.config.load_config`` per quello), solo
estrazione dei campi più usati per diagnostica, cataloghi e CI.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any


def load_dataset_manifest(path: str | Path) -> dict[str, Any]:
    """Legge ``dataset.yml`` e restituisce un dict con i campi più usati.

    Args:
        path: Path al file ``dataset.yml``, slug, o directory.

    Returns:
        Dict con: ``slug``, ``name``, ``years``, ``source_id``,
        ``time_coverage``, ``sources``, ``support``, ``extra_ca_cert_urls``.

        Tutti i campi opzionali sono ``None`` o ``[]`` se assenti.
    """
    import yaml

    from toolkit.core.discovery import resolve_config_path

    # Usa la risoluzione centralizzata (CWD → risalita → slug lookup)
    try:
        cfg_path = resolve_config_path(hint=str(path) if path else None)
    except FileNotFoundError:
        cfg_path = Path(str(path))
        # Fallback: se è directory prova dataset.yml dentro
        if cfg_path.is_dir():
            cfg_path = cfg_path / "dataset.yml"
        if not cfg_path.exists():
            return {"slug": cfg_path.parent.name, "error": f"dataset.yml non trovato in {cfg_path}"}

    try:
        with cfg_path.open(encoding="utf-8") as f:
            cfg: dict[str, Any] = yaml.safe_load(f) or {}
    except Exception as exc:
        return {"slug": cfg_path.parent.name, "error": f"YAML parse error: {exc}"}

    slug = cfg.get("slug") or cfg_path.parent.name
    ds: dict[str, Any] = cfg.get("dataset") or {}

    # Campi base
    has_dataset_section = "dataset" in cfg
    result: dict[str, Any] = {
        "dataset": has_dataset_section,
        "slug": slug,
        "name": ds.get("name"),
        "years": ds.get("years") or [],
        "source_id": ds.get("source_id"),
        "time_coverage": ds.get("time_coverage"),
        "tags": ds.get("tags") or [],
        "category": ds.get("category"),
        "clean_sql": (cfg.get("clean") or {}).get("sql"),
        "clean_primary_key": ((cfg.get("clean") or {}).get("validate") or {}).get("primary_key")
        or [],
    }

    # raw.sources
    raw: dict[str, Any] = cfg.get("raw") or {}
    result["sources"] = raw.get("sources") or []

    # extra_ca_cert_urls da raw.sources[].args
    cert_urls: list[str] = []
    for src in result["sources"]:
        args: dict[str, Any] = src.get("args") or {}
        single = args.get("extra_ca_cert_url")
        if single:
            cert_urls.append(single)
        multiple = args.get("extra_ca_cert_urls")
        if multiple:
            cert_urls.extend(multiple)
    result["extra_ca_cert_urls"] = cert_urls

    # support (sia root-level che dentro dataset)
    result["support"] = cfg.get("support") or ds.get("support") or []

    return result


_TOP_KNOWN = {
    "schema_version",
    "root",
    "dataset",
    "raw",
    "clean",
    "mart",
    "support",
    "support_cache",
    "duckdb",
    "validation",
    "output",
    "registry",
    "slug",
}
_CLEAN_KNOWN = {
    "sql",
    "read_mode",
    "read_source",
    "read",
    "read_by_year",
    "required_columns",
    "validate",
}
_MART_KNOWN = {"tables", "required_tables", "hierarchy", "validate"}


def _issue(code: str, message: str, field: str | None = None) -> dict[str, Any]:
    return {"code": code, "message": message, "field": field}


def _config_report(
    *,
    slug: str,
    errors: list[dict[str, Any]],
    warnings: list[dict[str, Any]],
    schema_version: int = 1,
    config_path: str | None = None,
) -> dict[str, Any]:
    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "slug": slug,
        "schema_version": schema_version,
        "config_path": config_path,
    }


def _field_from_error_message(message: str, default: str) -> str:
    import re

    match = re.match(
        r"^([A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*(?:\[[0-9]+\])?(?:\.[A-Za-z0-9_]+)*)", message
    )
    return match.group(1) if match else default


def _unknown_key_warnings(section: str, mapping: Any, known: set[str]) -> list[dict[str, Any]]:
    if not isinstance(mapping, dict):
        return []
    warnings: list[dict[str, Any]] = []
    for key in mapping:
        if key in known:
            continue
        field = f"{section}.{key}" if section else str(key)
        warnings.append(
            _issue(
                "schema.legacy_key_unknown",
                f"Chiave legacy/non riconosciuta: {field}",
                field,
            )
        )
    return warnings


def validate_config(path: str | Path | None) -> dict[str, Any]:
    """Validatore canonico di ``dataset.yml`` con report strutturato.

    Il YAML viene letto una sola volta. Restituisce un ``ConfigReport``::

        {ok, errors, warnings, slug, schema_version, config_path}

    dove ogni voce di ``errors``/``warnings`` è un Issue
    ``{code, message, field}``. La validità strutturale/semantica del config è
    distinta dalla validazione del piano operativo (fatta da preflight/run).
    """
    import yaml

    from toolkit.core.config import (
        SCRIPT_PURPOSES,
        CleanConfig,
        MartConfig,
        RawConfig,
    )
    from toolkit.core.discovery import resolve_config_path

    try:
        cfg_path = resolve_config_path(hint=str(path) if path is not None else None)
    except FileNotFoundError as exc:
        if path is not None:
            probe = Path(str(path))
            if probe.is_dir():
                probe = probe / "dataset.yml"
            slug = probe.parent.name or probe.name
            resolved_probe = (
                str(probe.resolve()) if probe.suffix in (".yml", ".yaml") else str(probe)
            )
        else:
            slug = "?"
            resolved_probe = None
        return _config_report(
            slug=slug,
            errors=[_issue("parse.config_not_found", str(exc), "config_path")],
            warnings=[],
            config_path=resolved_probe,
        )

    config_path = str(cfg_path)
    slug = cfg_path.parent.name
    try:
        with cfg_path.open(encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
    except Exception as exc:
        return _config_report(
            slug=slug,
            errors=[_issue("parse.yaml_parse_error", f"YAML parse error: {exc}", None)],
            warnings=[],
            config_path=config_path,
        )

    if not isinstance(data, dict):
        return _config_report(
            slug=slug,
            errors=[_issue("parse.invalid_root", "dataset.yml must be a YAML mapping.", None)],
            warnings=[],
            config_path=config_path,
        )

    if isinstance(data.get("slug"), str) and data.get("slug"):
        slug = data["slug"]

    errors: list[dict[str, Any]] = []
    warnings: list[dict[str, Any]] = []

    declared_version = data.get("schema_version")
    if declared_version is None:
        schema_version = 1
    elif isinstance(declared_version, bool) or not isinstance(declared_version, int):
        schema_version = 1
        errors.append(
            _issue(
                "schema.schema_version_invalid",
                f"schema_version deve essere un intero (ricevuto: {declared_version!r})",
                "schema_version",
            )
        )
    elif declared_version != 1:
        schema_version = declared_version if declared_version >= 1 else 1
        errors.append(
            _issue(
                "schema.schema_version_unsupported",
                f"schema_version non supportata: {declared_version} (supportata: 1)",
                "schema_version",
            )
        )
    else:
        schema_version = 1

    dataset_block = data.get("dataset")
    if not isinstance(dataset_block, dict):
        errors.append(_issue("schema.dataset_missing", "Sezione 'dataset' mancante", "dataset"))
        ds: dict[str, Any] = {}
    else:
        ds = dataset_block

    name = ds.get("name")
    if not name:
        errors.append(
            _issue(
                "schema.dataset_name_missing",
                "'dataset.name' mancante o vuoto",
                "dataset.name",
            )
        )

    years = ds.get("years")
    if years is None or years == []:
        errors.append(
            _issue(
                "semantic.dataset_years_empty",
                "'dataset.years' mancante o vuoto",
                "dataset.years",
            )
        )
    elif not isinstance(years, list) or not all(
        isinstance(y, int) and not isinstance(y, bool) for y in years
    ):
        errors.append(
            _issue(
                "schema.dataset_years_invalid",
                "'dataset.years' deve essere una lista di interi",
                "dataset.years",
            )
        )

    raw_data = data.get("raw")
    if raw_data is not None and not isinstance(raw_data, dict):
        errors.append(_issue("schema.raw_invalid", "raw deve essere una mappa", "raw"))
        raw_data = {}
    else:
        raw_data = raw_data or {}
    clean_data = data.get("clean")
    if clean_data is not None and not isinstance(clean_data, dict):
        errors.append(_issue("schema.clean_invalid", "clean deve essere una mappa", "clean"))
        clean_data = {}
    else:
        clean_data = clean_data or {}
    mart_data = data.get("mart")
    if mart_data is not None and not isinstance(mart_data, dict):
        errors.append(_issue("schema.mart_invalid", "mart deve essere una mappa", "mart"))
        mart_data = {}
    else:
        mart_data = mart_data or {}

    for section_name, validator, section_data in (
        ("raw", RawConfig.from_dict, raw_data),
        ("clean", CleanConfig.from_dict, clean_data),
        ("mart", MartConfig.from_dict, mart_data),
    ):
        try:
            validator(section_data)
        except (ValueError, TypeError) as exc:
            message = str(exc)
            # Il controllo dedicato su purpose produce il messaggio legacy.
            if section_name == "raw" and ".purpose must be one of" in message:
                continue
            errors.append(
                _issue(
                    "schema.invalid_value",
                    message,
                    _field_from_error_message(message, section_name),
                )
            )

    raw_sources = raw_data.get("sources")
    if not isinstance(raw_sources, list):
        raw_sources = []

    for index, source in enumerate(raw_sources):
        if not isinstance(source, dict):
            continue
        stype = str(source.get("type") or "http_file")
        if stype != "script":
            continue
        purpose = source.get("purpose")
        field = f"raw.sources[{index}].purpose"
        if "purpose" not in source or purpose is None:
            warnings.append(
                _issue(
                    "semantic.source_purpose_missing",
                    f"raw.sources[{index}].purpose mancante per type=script "
                    f"(dichiarare lo scopo tra: {', '.join(sorted(SCRIPT_PURPOSES))})",
                    field,
                )
            )
        elif not isinstance(purpose, str) or purpose not in SCRIPT_PURPOSES:
            errors.append(
                _issue(
                    "semantic.source_purpose_invalid",
                    f"raw.sources[{index}].purpose non valido: {purpose!r}; "
                    f"valori ammessi: {', '.join(sorted(SCRIPT_PURPOSES))}",
                    field,
                )
            )

    support = data.get("support")
    if support is None:
        support = ds.get("support")
    if support is None:
        support = []
    if not isinstance(support, list):
        errors.append(_issue("schema.support_invalid", "support deve essere una lista", "support"))
        support = []

    if not raw_sources and not support:
        errors.append(
            _issue(
                "semantic.no_inputs",
                "Nessuna 'raw.sources' né sezione 'support' — niente da fetchare",
                "raw.sources",
            )
        )

    if raw_sources and not ds.get("source_id"):
        warnings.append(
            _issue(
                "semantic.source_id_missing",
                "'dataset.source_id' non impostato (utile per catalogazione)",
                "dataset.source_id",
            )
        )
    if not ds.get("tags"):
        warnings.append(
            _issue(
                "semantic.tags_missing",
                "'dataset.tags' non impostato (standard candidate: lista kebab-case descrittiva)",
                "dataset.tags",
            )
        )
    if not ds.get("category"):
        warnings.append(
            _issue(
                "semantic.category_missing",
                "'dataset.category' non impostato (standard candidate: tema — "
                "vedi docs/candidate-standard.md)",
                "dataset.category",
            )
        )

    clean_sql = clean_data.get("sql")
    clean_validate = clean_data.get("validate")
    primary_key = clean_validate.get("primary_key") if isinstance(clean_validate, dict) else None
    if clean_sql and not primary_key:
        warnings.append(
            _issue(
                "semantic.clean_primary_key_missing",
                "clean.validate.primary_key non dichiarato: nessun controllo "
                "anti-duplicati sulla chiave naturale.",
                "clean.validate.primary_key",
            )
        )

    warnings.extend(_unknown_key_warnings("", data, _TOP_KNOWN))
    warnings.extend(_unknown_key_warnings("clean", clean_data, _CLEAN_KNOWN))
    warnings.extend(_unknown_key_warnings("mart", mart_data, _MART_KNOWN))

    return _config_report(
        slug=slug,
        errors=errors,
        warnings=warnings,
        schema_version=schema_version,
        config_path=config_path,
    )


def has_mart_sql(path: str | Path) -> bool:
    """Verifica se esiste SQL mart nella directory candidate.

    Controlla tre pattern (in ordine di specificità):
    - ``sql/mart.sql`` — file esatto
    - ``sql/mart*.sql`` — qualsiasi file che inizia con ``mart`` in ``sql/``
    - ``sql/mart/*.sql`` — qualsiasi file ``.sql`` in ``sql/mart/``

    Corrisponde al contratto di ``dataset-incubator``.
    """
    return _has_mart_sql(Path(path))


def _has_mart_sql(path: Path) -> bool:
    sql_dir = path / "sql"
    if not sql_dir.is_dir():
        return False
    # mart.sql esatto
    if (sql_dir / "mart.sql").exists():
        return True
    # mart*.sql in sql/
    if any(p.name.startswith("mart") and p.suffix == ".sql" for p in sql_dir.iterdir()):
        return True
    # sql/mart/*.sql
    mart_dir = sql_dir / "mart"
    if mart_dir.is_dir() and any(p.suffix == ".sql" for p in mart_dir.iterdir()):
        return True
    return False
