"""Lettura leggera di dataset.yml — pattern condivisi tra script DI e toolkit.

Centralizza la logica di lettura YAML che era duplicata in 6 script
di ``dataset-incubator``. ``validate_config`` è il validatore canonico
(ConfigReport); ``toolkit.core.config.load_config`` riusa lo stesso parse e
le stesse regole di validità per costruire PipelineConfig.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any


def issue_message(issue: Any) -> str:
    """Testo leggibile di un Issue ConfigReport (oggetto o stringa legacy)."""
    if isinstance(issue, dict):
        return str(issue.get("message", issue))
    return str(issue)


def format_issues(issues: list[Any] | tuple[Any, ...] | None, *, separator: str = "; ") -> str:
    """Concatena i messaggi di un elenco di Issue."""
    return separator.join(issue_message(issue) for issue in issues or [])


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

    ds: dict[str, Any] = cfg.get("dataset") or {}
    name_raw = ds.get("name") if isinstance(ds, dict) else None
    slug = (
        name_raw
        if isinstance(name_raw, str) and name_raw.strip()
        else (cfg.get("slug") or cfg_path.parent.name)
    )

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
                "schema.unknown_key",
                f"Chiave legacy/non riconosciuta: {field}",
                field,
            )
        )
    return warnings


def _select_support_raw(data: dict[str, Any], dataset_block: Any) -> Any:
    """Estrae il blocco support (top-level, fallback dentro dataset)."""
    if "support" in data and data.get("support") is not None:
        return data.get("support")
    if isinstance(dataset_block, dict) and "support" in dataset_block:
        return dataset_block.get("support")
    return None


def _not_found_report(path: str | Path | None, exc: FileNotFoundError) -> dict[str, Any]:
    if path is None:
        return _config_report(
            slug="?",
            errors=[_issue("parse.config_not_found", str(exc), "config_path")],
            warnings=[],
            config_path=None,
        )

    raw_path = Path(str(path)).expanduser()
    probe = raw_path
    if raw_path.is_dir():
        probe = raw_path / "dataset.yml"
    slug = probe.parent.name or probe.name or "?"
    if probe.suffix in (".yml", ".yaml") or "/" in str(path) or raw_path.is_dir():
        config_path: str | None = str(probe.resolve())
    else:
        # Hint simile a uno slug non risolto: non esiste un file da riportare.
        config_path = None
    return _config_report(
        slug=slug,
        errors=[_issue("parse.config_not_found", str(exc), "config_path")],
        warnings=[],
        config_path=config_path,
    )


def parse_and_validate_config(
    path: str | Path | None,
) -> tuple[Path | None, Any | None, dict[str, Any]]:
    """Risolve, parse YAML una sola volta e valida il config.

    Returns:
        ``(resolved_path, parsed_data, report)``. In caso di file mancante o
        YAML non valido ``parsed_data`` è ``None`` e ``resolved_path`` può
        essere ``None``.
    """
    import yaml

    from toolkit.core.discovery import resolve_config_path

    try:
        cfg_path = resolve_config_path(hint=str(path) if path is not None else None)
    except FileNotFoundError as exc:
        return None, None, _not_found_report(path, exc)

    slug = cfg_path.parent.name
    try:
        with cfg_path.open(encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
    except Exception as exc:
        return (
            cfg_path,
            None,
            _config_report(
                slug=slug,
                errors=[_issue("parse.yaml_parse_error", f"Cannot read YAML: {exc}", None)],
                warnings=[],
                config_path=str(cfg_path),
            ),
        )

    if not isinstance(data, dict):
        return (
            cfg_path,
            data,
            _config_report(
                slug=slug,
                errors=[
                    _issue(
                        "parse.invalid_root",
                        "dataset.yml must be a YAML mapping.",
                        None,
                    )
                ],
                warnings=[],
                config_path=str(cfg_path),
            ),
        )

    report = validate_config_data(data, config_path=str(cfg_path), slug=slug)
    return cfg_path, data, report


def validate_config_data(
    data: dict[str, Any],
    *,
    config_path: str | None,
    slug: str | None = None,
) -> dict[str, Any]:
    """Validazione canonica su dati YAML già parsati (nessun I/O)."""
    from toolkit.core.config import (
        SCRIPT_PURPOSES,
        CleanConfig,
        MartConfig,
        RawConfig,
        ensure_str_list,
        parse_bool,
    )
    from toolkit.core.support import SUPPORT_TYPES

    dir_slug = Path(config_path).parent.name if config_path else "?"
    if slug is None:
        slug = dir_slug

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
                "schema.unsupported_version",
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
    declared_slug = data.get("slug")
    if isinstance(name, str) and name.strip():
        slug = name
        if declared_slug not in (None, name):
            errors.append(
                _issue(
                    "schema.slug_mismatch",
                    "campo top-level 'slug' diverso da 'dataset.name': "
                    f"{declared_slug!r} != {name!r}",
                    "slug",
                )
            )
    else:
        if isinstance(declared_slug, str) and declared_slug.strip():
            slug = declared_slug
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

    try:
        ensure_str_list(ds.get("tags", []), "dataset.tags")
    except (ValueError, TypeError) as exc:
        errors.append(_issue("schema.invalid_value", str(exc), "dataset.tags"))

    raw_data = data.get("raw")
    if raw_data is not None and not isinstance(raw_data, dict):
        errors.append(_issue("schema.raw_invalid", "raw deve essere una mappa", "raw"))
        raw_data = {}
    else:
        raw_data = raw_data or {}
    if raw_data.get("sources") is not None and not isinstance(raw_data.get("sources"), list):
        errors.append(
            _issue("schema.raw_sources_invalid", "raw.sources deve essere una lista", "raw.sources")
        )
    clean_data = data.get("clean")
    if clean_data is not None and not isinstance(clean_data, dict):
        errors.append(_issue("schema.clean_invalid", "clean deve essere una mappa", "clean"))
        clean_data = {}
    else:
        clean_data = clean_data or {}
    if clean_data.get("validate") is not None and not isinstance(clean_data.get("validate"), dict):
        errors.append(
            _issue(
                "schema.clean_validate_invalid",
                "clean.validate deve essere una mappa",
                "clean.validate",
            )
        )
    mart_data = data.get("mart")
    if mart_data is not None and not isinstance(mart_data, dict):
        errors.append(_issue("schema.mart_invalid", "mart deve essere una mappa", "mart"))
        mart_data = {}
    else:
        mart_data = mart_data or {}
    if mart_data.get("validate") is not None and not isinstance(mart_data.get("validate"), dict):
        errors.append(
            _issue(
                "schema.mart_validate_invalid",
                "mart.validate deve essere una mappa",
                "mart.validate",
            )
        )

    raw_cfg: Any = None
    clean_cfg: Any = None
    for section_name, validator, section_data in (
        ("raw", RawConfig.from_dict, raw_data),
        ("clean", CleanConfig.from_dict, clean_data),
        ("mart", MartConfig.from_dict, mart_data),
    ):
        try:
            section_cfg = validator(section_data)
        except (ValueError, TypeError, AttributeError, KeyError) as exc:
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
        else:
            if section_name == "raw":
                raw_cfg = section_cfg
            elif section_name == "clean":
                clean_cfg = section_cfg

    if raw_cfg is not None and not raw_cfg.enabled:
        clean_sql = clean_cfg.sql if clean_cfg is not None else clean_data.get("sql")
        if not clean_sql:
            errors.append(
                _issue(
                    "semantic.raw_disabled_requires_clean_sql",
                    "raw.enabled=false richiede clean.sql: il compose senza RAW "
                    "integra i `support` in un layer CLEAN, non salta direttamente al MART.",
                    "clean.sql",
                )
            )
    try:
        from toolkit.core.config import DuckDBConfig

        DuckDBConfig.from_dict(data.get("duckdb"))
    except (ValueError, TypeError, AttributeError, KeyError) as exc:
        errors.append(_issue("schema.invalid_value", str(exc), "duckdb"))

    # ── Support ────────────────────────────────────────────────────────
    if "support_cache" in data:
        try:
            parse_bool(data.get("support_cache"), "support_cache")
        except (ValueError, TypeError) as exc:
            errors.append(_issue("schema.invalid_value", str(exc), "support_cache"))

    support_raw = _select_support_raw(data, ds)
    if support_raw is None:
        support_raw = []
    support_list: list[Any]
    if not isinstance(support_raw, list):
        errors.append(_issue("schema.support_invalid", "support deve essere una lista", "support"))
        support_list = []
    else:
        support_list = support_raw

    support_names: list[str] = []
    for index, entry in enumerate(support_list):
        if not isinstance(entry, dict):
            errors.append(
                _issue(
                    "schema.support_invalid",
                    f"support[{index}] must be a mapping",
                    f"support[{index}]",
                )
            )
            continue
        entry_name = entry.get("name")
        if not isinstance(entry_name, str) or not entry_name.strip():
            errors.append(
                _issue(
                    "schema.support_field_missing",
                    f"support[{index}].name mancante o vuoto",
                    f"support[{index}].name",
                )
            )
        else:
            support_names.append(entry_name)
        stype = str(entry.get("type") or "dataset")
        if stype not in SUPPORT_TYPES:
            errors.append(
                _issue(
                    "schema.support_invalid_type",
                    f"support[].type must be one of {SUPPORT_TYPES}, got {stype!r} "
                    f"for support '{entry.get('name')}'",
                    f"support[{index}].type",
                )
            )
        if stype == "dataset" and "config" not in entry:
            errors.append(
                _issue(
                    "schema.support_field_missing",
                    f"support dataset '{entry.get('name')}' requires 'config'",
                    f"support[{index}].config",
                )
            )
        if stype == "codelist" and not entry.get("id"):
            errors.append(
                _issue(
                    "schema.support_field_missing",
                    f"support codelist '{entry.get('name')}' requires 'id'",
                    f"support[{index}].id",
                )
            )
        if stype == "file" and not entry.get("path"):
            errors.append(
                _issue(
                    "schema.support_field_missing",
                    f"support file '{entry.get('name')}' requires 'path'",
                    f"support[{index}].path",
                )
            )
        if stype == "external":
            if "materialize" in entry:
                try:
                    parse_bool(entry.get("materialize"), f"support[{index}].materialize")
                except (ValueError, TypeError) as exc:
                    errors.append(
                        _issue(
                            "schema.invalid_value",
                            str(exc),
                            f"support[{index}].materialize",
                        )
                    )
        elif "materialize" in entry:
            errors.append(
                _issue(
                    "schema.support_invalid",
                    f"support[{index}].materialize è solo per type: external "
                    f"(support '{entry.get('name')}')",
                    f"support[{index}].materialize",
                )
            )

    duplicates = sorted({n for n in support_names if support_names.count(n) > 1})
    if duplicates:
        errors.append(
            _issue(
                "schema.support_name_duplicate",
                "support[].name values must be unique: " + ", ".join(duplicates),
                "support",
            )
        )

    raw_sources_raw = raw_data.get("sources")
    raw_sources = raw_sources_raw if isinstance(raw_sources_raw, list) else []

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

    if not raw_sources and not support_list:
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

    clean_sql = clean_data.get("sql") or (clean_cfg.sql if clean_cfg is not None else None)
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


def validate_config(path: str | Path | None) -> dict[str, Any]:
    """Validatore canonico di ``dataset.yml`` con report strutturato.

    Il YAML viene letto una sola volta. Restituisce un ``ConfigReport``::

        {ok, errors, warnings, slug, schema_version, config_path}

    dove ogni voce di ``errors``/``warnings`` è un Issue
    ``{code, message, field}``. La validità strutturale/semantica del config è
    distinta dalla validazione del piano operativo (fatta da preflight/run).
    """
    _resolved, _data, report = parse_and_validate_config(path)
    return report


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
