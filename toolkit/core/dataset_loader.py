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


def validate_config(path: str | Path) -> dict[str, Any]:
    """Validazione leggera di un file ``dataset.yml``.

    Controlli:
    - ``dataset`` section presente
    - ``dataset.name`` presente
    - ``dataset.years`` presente e non vuoto
    - Almeno una ``raw.sources`` o sezione ``support``
    - Opzionale: ``source_id`` se ci sono sources

    Args:
        path: Path al file ``dataset.yml`` o directory.

    Returns:
        Dict con ``ok`` (bool), ``errors`` (list),
        ``warnings`` (list), ``slug`` (str).
    """
    from toolkit.core.dataset_loader import load_dataset_manifest

    manifest = load_dataset_manifest(path)
    if "error" in manifest:
        return {
            "ok": False,
            "errors": [manifest["error"]],
            "warnings": [],
            "slug": manifest.get("slug", "?"),
        }

    errors: list[str] = []
    warnings: list[str] = []

    slug = manifest["slug"]

    if not manifest.get("dataset"):
        errors.append("Sezione 'dataset' mancante")

    name = manifest.get("name")
    if not name:
        errors.append("'dataset.name' mancante o vuoto")

    years = manifest.get("years", [])
    if not years:
        errors.append("'dataset.years' mancante o vuoto")
    elif not all(isinstance(y, int) for y in years):
        errors.append("'dataset.years' deve essere una lista di interi")

    sources = manifest.get("sources", [])
    support = manifest.get("support", [])

    if not sources and not support:
        errors.append("Nessuna 'raw.sources' né sezione 'support' — niente da fetchare")

    if sources and not manifest.get("source_id"):
        warnings.append("'dataset.source_id' non impostato (utile per catalogazione)")

    from toolkit.core.config import SCRIPT_PURPOSES

    for i, src in enumerate(sources or []):
        if not isinstance(src, dict) or src.get("type") != "script":
            continue
        purpose = src.get("purpose")
        if "purpose" not in src or purpose is None:
            warnings.append(
                f"raw.sources[{i}].purpose mancante per type=script "
                f"(dichiarare lo scopo tra: {', '.join(sorted(SCRIPT_PURPOSES))})"
            )
        elif not isinstance(purpose, str) or purpose not in SCRIPT_PURPOSES:
            errors.append(
                f"raw.sources[{i}].purpose non valido: {purpose!r}; "
                f"valori ammessi: {', '.join(sorted(SCRIPT_PURPOSES))}"
            )

    if not manifest.get("tags"):
        warnings.append(
            "'dataset.tags' non impostato (standard candidate: lista kebab-case descrittiva)"
        )
    if not manifest.get("category"):
        warnings.append(
            "'dataset.category' non impostato (standard candidate: tema — vedi docs/candidate-standard.md)"
        )

    # Guardrail anti-duplicati: senza primary_key il clean non verifica che le
    # dimensioni della fonte non collassino sulla stessa chiave. Warning una
    # volta per dataset (il config check non gira per anno).
    # Un compose mart-only non ha CLEAN: la chiave vive nei mart e il warning
    # qui sarebbe un falso positivo.
    if manifest.get("clean_sql") and not manifest.get("clean_primary_key"):
        warnings.append(
            "clean.validate.primary_key non dichiarato: nessun controllo "
            "anti-duplicati sulla chiave naturale."
        )

    return {
        "ok": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "slug": slug,
    }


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
