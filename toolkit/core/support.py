from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse, urlsplit

from toolkit.core.config import load_config
from toolkit.core.metadata import file_record, read_layer_metadata
from toolkit.core.paths import layer_dataset_dir, layer_year_dir

# Tipi di support (ADR-005): dataset, codelist, file, external.
SUPPORT_TYPES = ("dataset", "codelist", "file", "external")

# Convenzione layer materializzazione codelist: out/data/support/{name}/{name}.parquet
SUPPORT_LAYER = "support"

# Cache degli artefatti `external` materializzati: out/data/support/_external/<hash(URI canonico)>/
EXTERNAL_CACHE_DIR = "_external"
_GCS_PUBLIC_HOST = "storage.googleapis.com"


def _support_expected_mart_outputs(cfg, year: int) -> list[Path]:
    """Output MART attesi per un support dataset.

    Le tabelle con ``years`` esplicite sono multi-anno: il runner le scrive
    flat a livello dataset (``mart/<dataset>/<tabella>.parquet``), non nella
    directory dell'anno. Le altre restano per-anno.
    """
    mart_dir = layer_year_dir(cfg.root, "mart", cfg.dataset, year)
    flat_dir = layer_dataset_dir(cfg.root, "mart", cfg.dataset)
    outputs: list[Path] = []
    for table in cfg.mart.tables:
        if not table.name:
            continue
        base = flat_dir if table.years else mart_dir
        outputs.append(base / f"{table.name}.parquet")
    return outputs


def _support_expected_clean_output(cfg, year: int) -> Path:
    """Parquet CLEAN del support dataset (ADR-005: output attesi = clean + mart)."""
    clean_dir = layer_year_dir(cfg.root, "clean", cfg.dataset, year)
    return clean_dir / f"{cfg.dataset}_{year}_clean.parquet"


def _codelist_output_path(root: Path, name: str) -> Path:
    """Parquet canonico di una codelist materializzata (ADR-005)."""
    return root / "data" / SUPPORT_LAYER / name / f"{name}.parquet"


def _entry_type(entry: dict[str, Any]) -> str:
    stype = str(entry.get("type") or "dataset")
    if stype not in SUPPORT_TYPES:
        raise ValueError(
            f"support[].type must be one of {SUPPORT_TYPES}, got {stype!r} "
            f"for support '{entry.get('name')}'"
        )
    return stype


def resolve_support_payloads(
    support_entries: list[dict[str, Any]] | None,
    *,
    require_exists: bool,
    smoke: bool = False,
    root: Path | None = None,
) -> list[dict[str, Any]]:
    """Risolve gli output attesi di ogni support entry, per tipo (ADR-005).

    - ``type: dataset``: carica il config del support e risolve clean + tutte
      le tabelle mart per anno (comportamento storico esteso al clean).
    - ``type: codelist``: parquet canonico in ``{root}/data/support/{name}/``
      (richiede ``root`` = root del candidate).
    - ``type: file``: path dichiarato (relativo normalizzato sul root).
    - ``type: external``: artifact remoto già pubblicato. Forme supportate:
      ``uri`` pieno, ``repo``+``path`` (GitHub raw), ``repo``+``slug``+``layer``
      (risoluzione via registry produttore), o ``bucket``+``pattern``+``slug``
      (path canonici lab-connectors). Se un config contiene più forme,
      ``uri`` vince (backward-compat esplicita).

    Con ``require_exists=True`` gli output mancanti sollevano errore esplicito
    (mart/clean del support non ancora eseguito, o codelist/file non
    materializzati).
    """
    resolved: list[dict[str, Any]] = []
    for entry in support_entries or []:
        name = str(entry["name"])
        stype = _entry_type(entry)

        if stype == "dataset":
            resolved.append(_resolve_dataset_entry(entry, name, require_exists, smoke))
        elif stype == "codelist":
            resolved.append(_resolve_codelist_entry(entry, name, require_exists, root))
        elif stype == "external":
            resolved.append(_resolve_external_entry(entry, name, require_exists, root))
        else:  # file
            resolved.append(_resolve_file_entry(entry, name, require_exists, root))
    return resolved


def _resolve_dataset_entry(
    entry: dict[str, Any], name: str, require_exists: bool, smoke: bool
) -> dict[str, Any]:
    if "config" not in entry:
        raise ValueError(f"support dataset '{name}' requires 'config'")
    config_path = Path(entry["config"])
    years = [int(year) for year in entry.get("years") or []]
    if smoke:
        _sup0 = load_config(config_path)
        support_cfg = load_config(config_path, root_override=_sup0.root / "smoke")
    else:
        support_cfg = load_config(config_path)

    year_payloads: list[dict[str, Any]] = []
    all_outputs: list[str] = []
    for year in years:
        mart_paths = _support_expected_mart_outputs(support_cfg, year)
        clean_path = _support_expected_clean_output(support_cfg, year)
        # Un compose MART-only non materializza il clean: pretenderlo
        # bloccherebbe il support verso un compose fratello (es. `legal-index`
        # che legge `search_keys` di `legal-graph`).
        clean_expected = None if support_cfg.is_mart_only else clean_path
        expected_paths = ([clean_path] if clean_expected else []) + list(mart_paths)
        output_paths = [str(path) for path in expected_paths]
        existing_paths = [str(path) for path in expected_paths if path.exists()]
        all_outputs_exist = len(output_paths) > 0 and len(existing_paths) == len(output_paths)
        if require_exists and not mart_paths:
            raise ValueError(
                "Support dataset MART non configurato: "
                f"{name} ({config_path}) anno {year}. "
                "Il dataset di supporto deve dichiarare almeno una tabella in mart.tables."
            )
        if require_exists and not all_outputs_exist:
            missing = [p for p in expected_paths if not p.exists()]
            raise FileNotFoundError(
                "Support dataset output mancante: "
                f"{name} ({config_path}) anno {year}: {missing[0]}. "
                "Esegui prima il run del support dataset o correggi support[].years."
            )
        year_payloads.append(
            {
                "year": year,
                "dataset": support_cfg.dataset,
                "config_path": str(config_path),
                "mart_dir": str(
                    layer_year_dir(support_cfg.root, "mart", support_cfg.dataset, year)
                ),
                "clean": str(clean_path) if clean_expected else None,
                "outputs": output_paths,
                "existing_outputs": existing_paths,
                "all_outputs_exist": all_outputs_exist,
            }
        )
        all_outputs.extend(existing_paths if require_exists else output_paths)

    mart_by_table: dict[str, str] = {}
    year = years[0] if years else 0
    mart_dir = layer_year_dir(support_cfg.root, "mart", support_cfg.dataset, year)
    flat_dir = layer_dataset_dir(support_cfg.root, "mart", support_cfg.dataset)
    for table in support_cfg.mart.tables or []:
        if not table.name:
            continue
        base = flat_dir if table.years else mart_dir
        mart_by_table[table.name] = str(base / f"{table.name}.parquet")

    # Mart per anno: `{support.X.mart.TABLE}` è il file dell'anno del **run**
    # quando la tabella è per-anno. Senza questa mappa il template userebbe
    # sempre `years[0]`, rendendo impossibile un compose multi-anno che legge
    # un mart per-anno (rifiuti-urbani: 2018-2024). Le tabelle con `years`
    # espliciti restano flat a livello dataset: stesso path per ogni anno.
    mart_by_year: dict[str, dict[str, str]] = {}
    for year_payload in year_payloads:
        year_dir = Path(year_payload["mart_dir"])
        mart_by_year[str(year_payload["year"])] = {
            table.name: str((flat_dir if table.years else year_dir) / f"{table.name}.parquet")
            for table in (support_cfg.mart.tables or [])
            if table.name
        }

    # Build clean glob pattern to include all years (not just the first)
    # when the support dataset has multiple years configured.
    clean_value: str | None = year_payloads[0]["clean"] if year_payloads else None
    if clean_value and len(years) > 1:
        first_clean = Path(clean_value)
        clean_value = str(
            first_clean.parent.parent / "*" / f"{support_cfg.dataset}_*_clean.parquet"
        )

    return {
        "name": name,
        "type": "dataset",
        "config_path": str(config_path),
        "dataset": support_cfg.dataset,
        "years": years,
        "years_resolved": year_payloads,
        "outputs": all_outputs,
        "mart": (str(mart_paths[0]) if mart_paths else None),
        "mart_by_table": mart_by_table,
        "mart_by_year": mart_by_year,
        "clean": clean_value,
        "path": None,
        "all_outputs_exist": all(yp["all_outputs_exist"] for yp in year_payloads)
        if year_payloads
        else False,
    }


def _resolve_codelist_entry(
    entry: dict[str, Any], name: str, require_exists: bool, root: Path | None
) -> dict[str, Any]:
    if root is None:
        raise ValueError(f"support codelist '{name}' requires the candidate root")
    if not entry.get("id"):
        raise ValueError(f"support codelist '{name}' requires 'id'")
    target = _codelist_output_path(root, name)
    all_outputs_exist = target.exists()
    if require_exists and not all_outputs_exist:
        raise FileNotFoundError(
            f"Support codelist '{name}' non materializzata: {target}. "
            "Esegui il run del candidate (materializza prima) o --refresh-support."
        )
    return {
        "name": name,
        "type": "codelist",
        "config_path": None,
        "dataset": None,
        "years": [],
        "years_resolved": [],
        "outputs": [str(target)],
        "existing_outputs": [str(target)] if all_outputs_exist else [],
        "all_outputs_exist": all_outputs_exist,
        "mart": None,
        "mart_by_table": {},
        "clean": None,
        "path": str(target),
    }


def _resolve_file_entry(
    entry: dict[str, Any], name: str, require_exists: bool, root: Path | None
) -> dict[str, Any]:
    if not entry.get("path"):
        raise ValueError(f"support file '{name}' requires 'path'")
    if root is None:
        raise ValueError(f"support file '{name}' requires the candidate root")
    raw_path = Path(entry["path"])
    target = raw_path if raw_path.is_absolute() else Path(root) / raw_path
    all_outputs_exist = target.exists()
    if require_exists and not all_outputs_exist:
        raise FileNotFoundError(
            f"Support file '{name}' mancante: {target}. "
            "Esegui il run del candidate (materializza prima) o --refresh-support."
        )
    return {
        "name": name,
        "type": "file",
        "config_path": None,
        "dataset": None,
        "years": [],
        "years_resolved": [],
        "outputs": [str(target)],
        "existing_outputs": [str(target)] if all_outputs_exist else [],
        "all_outputs_exist": all_outputs_exist,
        "mart": None,
        "mart_by_table": {},
        "clean": None,
        "path": str(target),
    }


def external_uris(entry: dict[str, Any], name: str) -> list[str]:
    """URL risolti di un support ``external`` (uno per anno se ``{year}``)."""
    uri = _external_uri_template(entry, name)
    years = [int(y) for y in entry.get("years") or []]
    if "{year}" in uri and years:
        return [uri.replace("{year}", str(y)) for y in years]
    return [uri]


def materialize_requested(entry: dict[str, Any]) -> bool:
    """``True`` se il support external va materializzato in locale."""
    return bool(entry.get("materialize", False))


_GCS_API_PREFIXES = (
    "/storage/v1/",
    "/download/storage/v1/",
    "/upload/storage/v1/",
    "/batch/storage/v1/",
)
_SCHEME_RE = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*)://(.*)$", re.DOTALL)


def _external_identity(url: str) -> tuple[str, str | None] | None:
    """``(URI canonico, generation)`` per un URL GCS, ``None`` se non GCS.

    Gli URL firmati GCS cambiano a ogni richiesta (query ``X-Goog-*``), ma
    l'oggetto no: la chiave resta ``gs://bucket/key``. La ``generation``
    (quando presente) è un campo separato, così non collide con ``#``/``?``
    ammessi nei nomi degli oggetti. Il path HTTP viene decodificato
    (``%20`` → spazio, ``%23`` → ``#``, ``%3F`` → ``?``). Gli URL JSON API di
    GCS non sono oggetti diretti e restano invariati.
    """
    raw = str(url)
    match = _SCHEME_RE.match(raw)
    if not match:
        return None
    scheme = match.group(1).lower()
    rest = match.group(2)
    if scheme == "gs":
        bucket, sep, key = rest.partition("/")
        if not sep or not bucket or not key:
            return None
        generation: str | None = None
        if "?" in key:
            head, _, query = key.partition("?")
            gens = parse_qs(query).get("generation")
            if gens and head:
                key = head
                generation = gens[-1] or None
        return f"gs://{bucket}/{key}", generation
    if scheme not in ("http", "https"):
        return None
    parts = urlsplit(raw)
    host = (parts.hostname or "").lower()
    if host == _GCS_PUBLIC_HOST:
        path = parts.path
        if path.startswith(_GCS_API_PREFIXES):
            return None
        bucket, sep, key_enc = path.lstrip("/").partition("/")
        if not (bucket and sep and key_enc):
            return None
        key = unquote(key_enc)
    elif host.endswith(f".{_GCS_PUBLIC_HOST}"):
        bucket = host[: -(len(_GCS_PUBLIC_HOST) + 1)]
        key_enc = parts.path.lstrip("/")
        if not (bucket and key_enc):
            return None
        key = unquote(key_enc)
    else:
        return None
    gens = parse_qs(parts.query).get("generation")
    generation = (gens[-1] or None) if gens else None
    return f"gs://{bucket}/{key}", generation


def canonical_external_uri(url: str) -> str:
    """URI canonico per chiave cache e provenienza di un support external.

    Per oggetti GCS ``gs://bucket/key`` (path decodificato, senza firma né
    ``generation``). Per URL non GCS o JSON API l'URL resta invariato.
    """
    identity = _external_identity(url)
    return identity[0] if identity else str(url)


def external_uri_generation(url: str) -> str | None:
    """``generation`` GCS dell'URL (campo separato dall'URI canonico)."""
    identity = _external_identity(url)
    return identity[1] if identity else None


def external_cache_dir(root: str | Path, url: str) -> Path:
    """Directory di cache per un artefatto esterno (chiave = URI + generation).

    Chiave per oggetto (``gs://bucket/key`` anche se l'URL è firmato), non per
    URL effimero: due compose/run dello stesso artefatto con URL firmati
    diversi riusano lo stesso file. La ``generation`` entra nella chiave come
    campo separato, così generazioni diverse dello stesso oggetto non si
    sovrascrivono. ``_external`` tiene fuori la cache dalle codelist
    ``support/<name>/``.
    """
    canonical = canonical_external_uri(url)
    generation = external_uri_generation(url)
    material = (
        canonical
        if generation is None
        else json.dumps([canonical, generation], ensure_ascii=False, separators=(",", ":"))
    )
    key = hashlib.sha256(material.encode("utf-8")).hexdigest()[:16]
    return Path(root) / "data" / SUPPORT_LAYER / EXTERNAL_CACHE_DIR / key


_SAFE_SUFFIX_RE = re.compile(r"\.[a-z0-9]{1,10}", re.ASCII)


def _cache_filename(canonical: str) -> str:
    """Nome locale fisso e sicuro (Windows/Linux), indipendente dall'oggetto.

    L'univocità della cache è già nella directory (hash di URI+generation):
    il file si chiama ``artifact.<ext>`` se l'estensione è semplice, altrimenti
    ``artifact.bin``. Evita separatori, risalite, nomi riservati Windows,
    caratteri speciali per la SQL (apostrofi/graffe) e nomi troppo lunghi.
    """
    if canonical.startswith("gs://"):
        key = canonical[5:].partition("/")[2]
        name = key.rsplit("/", 1)[-1]
    else:
        name = Path(urlparse(canonical).path).name
    suffix = ""
    if "." in name.lstrip("."):
        suffix = name[name.rfind(".") :].lower()
    if suffix and _SAFE_SUFFIX_RE.fullmatch(suffix):
        return f"artifact{suffix}"
    return "artifact.bin"


def external_cache_path(root: str | Path, url: str) -> Path:
    """Path del file materializzato (nome locale sicuro, univocità dalla dir).

    Garantisce esplicitamente che il percorso finale resti nella directory di
    cache; un nome che provi a uscirne è un errore, non una scrittura altrove.
    """
    cache_dir = external_cache_dir(root, url)
    target = cache_dir / _cache_filename(canonical_external_uri(url))
    cache_dir_resolved = cache_dir.resolve()
    target_resolved = target.resolve()
    if target_resolved.parent != cache_dir_resolved:
        raise ValueError(f"percorso cache external fuori dalla directory prevista: {target.name!r}")
    return target


def external_cache_state_path(root: str | Path, url: str) -> Path:
    """Sidecar ``metadata.json`` accanto al file materializzato."""
    return external_cache_dir(root, url) / "metadata.json"


def _resolved_url(entry: dict[str, Any], url: str, root: str | Path | None) -> str:
    """URL da esporre: il file locale se materializzato e presente, altrimenti
    l'URL remoto.

    Non fa rete: la decisione (HEAD + download) è di ``domain.support``. Qui si
    legge solo ciò che esiste già, così dry-run e path resolver non scaricano.
    """
    if root is None or not materialize_requested(entry):
        return url
    cached = external_cache_path(root, url)
    if cached.is_file() and cached.stat().st_size > 0:
        return str(cached)
    return url


def _resolve_external_entry(
    entry: dict[str, Any],
    name: str,
    require_exists: bool,
    root: str | Path | None = None,
) -> dict[str, Any]:
    """Resolve a GCS-hosted parquet file via lab_connectors path patterns.

    Ordine di risoluzione del template URI (vedi ``_external_uri_template``):

    1. ``uri``: full gs:// or https URL (vince se presente — backward-compat).
       May contain ``{year}``.
    2. ``repo`` + ``path``: file raw nel repo su GitHub
       (``raw.githubusercontent.com/dataciviclab/{repo}/main/{path}``).
    3. ``repo`` + ``slug`` + ``layer`` (``clean``|``mart``): risolve il prefix
       e il pattern dal ``registry/registry.json`` del repo produttore
       (locale workspace → fallback GitHub). Opzionale: ``table`` (mart),
       ``years``, ``registry`` (path esplicito al registry).
    4. ``bucket`` + ``pattern`` + ``slug`` (+ optional ``table``/``prefix``):
       built via ``lab_connectors.gcs.https_url()``. Con ``years`` multi
       il template conserva ``{year}`` (equivale al modo ``uri``+``{year}``).

    Resolution after a URI template is built:
    - ``{year}`` placeholder + ``years`` → one URL per year; ``clean`` is a
      list (DuckDB read_parquet accepts lists; globs don't work over HTTP).
    - no ``{year}`` → single file, ``years`` ignored.

    Con ``materialize: true`` e un file già in cache, ``path``/``clean``/
    ``outputs`` puntano al file locale (zero rete). La cache si aggiorna in
    ``domain.support`` prima del layer; qui non si scarica mai.
    """
    uri = _external_uri_template(entry, name)
    years = [int(y) for y in entry.get("years") or []]
    has_year_placeholder = "{year}" in uri
    urls = external_uris(entry, name)
    resolved = [_resolved_url(entry, u, root) for u in urls]

    # Mart con `table` dichiarata: stesso placeholder dei support `dataset`,
    # così `{support.X.mart.<tabella>}` è per-anno anche per gli external.
    # Solo se l'URI è per-anno (`{year}`) o è un singolo file senza glob:
    # un glob HTTP non è leggibile per-anno e resta non mappato.
    table_name = str(entry["table"]) if entry.get("table") else None
    mart_by_table: dict[str, str] = {}
    mart_by_year: dict[str, dict[str, str]] = {}
    if table_name:
        if has_year_placeholder and years:
            mart_by_table = {table_name: resolved[0]}
            mart_by_year = {str(y): {table_name: path} for y, path in zip(years, resolved)}
        elif len(resolved) == 1 and "*" not in uri:
            mart_by_table = {table_name: resolved[0]}
            if years:
                mart_by_year = {str(y): {table_name: resolved[0]} for y in years}

    # Multi-year: una URL per anno (read_parquet accetta una lista; i glob non
    # funzionano su HTTP → lista è l'unico formato sicuro per external).
    if has_year_placeholder and years:
        return {
            "name": name,
            "type": "external",
            "config_path": None,
            "dataset": None,
            "years": years,
            "years_resolved": [{"year": y, "path": p} for y, p in zip(years, resolved)],
            # `remote_outputs` è la provenienza (URL), `outputs`/`clean` sono il
            # path di lettura: con la cache locale puntano al file, altrimenti
            # all'URL. Tenerli separati evita che il metadata del clean
            # pubblichi un path assoluto locale al posto dell'URL della fonte.
            "remote_outputs": urls,
            "outputs": resolved,
            "existing_outputs": resolved,
            "all_outputs_exist": True,
            "mart": None,
            "mart_by_table": mart_by_table,
            "mart_by_year": mart_by_year,
            "clean": resolved,  # lista per anno (read_parquet accetta liste)
            # Con un solo anno il path è già risolto: {support.X.path} non deve
            # ereditare l'anno del run (può differire dall'anno della fonte).
            "path": resolved[0] if len(resolved) == 1 else uri,
        }

    # Single file (no {year} in uri, or no years configured)
    return {
        "name": name,
        "type": "external",
        "config_path": None,
        "dataset": None,
        "years": years,
        "years_resolved": [],
        "remote_outputs": urls,
        "outputs": resolved,
        "existing_outputs": resolved,
        "all_outputs_exist": True,
        "mart": None,
        "mart_by_table": mart_by_table,
        "mart_by_year": mart_by_year,
        "clean": None,
        "path": resolved[0],
    }


def _external_uri_template(entry: dict[str, Any], name: str) -> str:
    """Ritorna il template URI di un support external.

    Ordine di risoluzione (prima vince): ``uri`` esplicito (backward-compat)
    → ``repo``+``path`` (GitHub raw) → ``repo``+``slug`` (registry produttore)
    → ``bucket``+``pattern``+``slug``.
    """
    uri = entry.get("uri")
    if uri:
        return str(uri)

    repo = entry.get("repo")
    if repo:
        raw_path = entry.get("path")
        if raw_path:
            return _external_github_raw_uri(str(repo), str(raw_path))
        slug = entry.get("slug")
        if slug:
            return _external_registry_uri_template(entry, name)

    bucket = entry.get("bucket")
    pattern = entry.get("pattern")
    slug = entry.get("slug")
    if bucket and pattern and slug:
        try:
            from lab_connectors.gcs import https_url

            kwargs: dict[str, Any] = {"slug": slug}
            if entry.get("table"):
                kwargs["table"] = entry["table"]
            years = [int(y) for y in entry.get("years") or []]
            if len(years) > 1:
                # Multi-year: il template conserva {year} (≡ uri+{year});
                # _resolve_external_entry espande una URL per anno.
                kwargs["year"] = "{year}"
            elif years:
                kwargs["year"] = years[0]
            if entry.get("prefix"):
                kwargs["prefix"] = entry["prefix"]
            return https_url(bucket, pattern, **kwargs)
        except ImportError:
            raise ValueError(
                f"support external '{name}' requires lab-connectors with gcs support. "
                "Install: pip install 'lab-connectors[gcs]'"
            )

    raise ValueError(
        f"support external '{name}' requires one of: "
        "'repo'+'slug'+'layer' (registry), 'repo'+'path' (GitHub raw), "
        "'uri', or 'bucket'+'pattern'+'slug'"
    )


def _external_github_raw_uri(repo: str, path: str) -> str:
    """URI GitHub raw per un file del repo produttore (branch main)."""
    rel = path.lstrip("/")
    return f"https://raw.githubusercontent.com/dataciviclab/{repo}/main/{rel}"


def _find_local_registry_path(repo: str) -> Path | None:
    """Cerca ``{repo}/registry/registry.json`` nei repo dati del workspace."""
    from toolkit.core import paths as core_paths
    from toolkit.registry.layout import workspace_repo_dirs

    for repo_dir in workspace_repo_dirs(core_paths.resolve_workspace_root()):
        if repo_dir.name == repo:
            candidate = repo_dir / "registry" / "registry.json"
            if candidate.is_file():
                return candidate
    return None


def _load_producer_registry(repo: str, *, registry_path: str | None = None):
    """Carica il registry del repo produttore: path esplicito → locale → GitHub."""
    from lab_connectors.registry import load_registry_github, load_registry_local

    if registry_path:
        return load_registry_local(Path(registry_path))

    local = _find_local_registry_path(repo)
    if local is not None:
        return load_registry_local(local)

    try:
        return load_registry_github(repo)
    except Exception as exc:
        local_hint = f"né un registry locale per '{repo}' nel workspace"
        raise ValueError(
            f"support external registry non disponibile per repo '{repo}': "
            f"{local_hint} né su GitHub (dataciviclab/{repo}). "
            "Committa {repo}/registry/registry.json, passa 'registry: <path>', "
            "oppure usa la forma 'repo'+'path' per file GitHub raw."
        ) from exc


def _external_registry_uri_template(entry: dict[str, Any], name: str) -> str:
    """Costruisce il template URI da repo+slug+layer usando il registry produttore.

    Il registry è il contratto cross-repo: slug, prefix GCS e (per i mart)
    le tabelle pubblicate. Un typo di slug fallisce qui con un errore leggibile
    invece di un SQL runtime.
    """
    repo = str(entry["repo"])
    slug = str(entry["slug"])
    layer = str(entry.get("layer") or "clean")
    if layer not in ("clean", "mart"):
        raise ValueError(
            f"support external '{name}': layer must be 'clean' or 'mart', got {layer!r}"
        )

    reg = _load_producer_registry(repo, registry_path=entry.get("registry"))

    from lab_connectors.gcs import https_url

    if layer == "clean":
        hit = next((ds for ds in reg.datasets if ds.slug == slug), None)
        if hit is None:
            available = ", ".join(ds.slug for ds in reg.datasets) or "(vuoto)"
            raise ValueError(
                f"support external '{name}': slug '{slug}' non presente "
                f"nel registry di '{repo}'. Slug disponibili: {available}"
            )
        prefix = reg.prefix_for_slug(slug)
        return https_url("clean", "clean_parquet", slug=slug, prefix=prefix, year="{year}")

    # layer == mart
    table = entry.get("table")
    if not table:
        hits = [m for m in reg.marts if m.dataset == slug]
        if len(hits) == 1:
            table = hits[0].table
        elif not hits:
            raise ValueError(
                f"support external '{name}': nessuna tabella mart per dataset "
                f"'{slug}' nel registry di '{repo}'. Dichiarare 'table:'."
            )
        else:
            tables = ", ".join(m.table for m in hits)
            raise ValueError(
                f"support external '{name}': dataset '{slug}' ha più tabelle mart "
                f"nel registry di '{repo}' ({tables}). Dichiarare 'table:'."
            )
    prefix = _mart_prefix_for_slug(reg, slug)
    return https_url("mart", "mart_parquet", slug=slug, table=table, prefix=prefix, year="{year}")


def _mart_prefix_for_slug(reg: Any, slug: str) -> str:
    """Prefix GCS di un dataset mart: dal dataset registrato, altrimenti dalla mart location."""
    prefix = reg.prefix_for_slug(slug)
    if prefix:
        return prefix
    for m in reg.marts:
        if m.dataset != slug:
            continue
        path = m.location.path
        if not path.startswith("gs://"):
            continue
        marker = f"/{slug}/"
        idx = path.find(marker)
        if idx < 0:
            continue
        first_slash = path.index("/", 5)
        return path[first_slash + 1 : idx + 1]
    return ""


def check_support_path_drift(
    raw_sql: str,
    support_payloads: list[dict[str, Any]],
    sql_label: str = "",
) -> list[str]:
    """
    Scans raw SQL (pre-template-render) for hardcoded path references to
    support datasets that bypass the ``{support.NAME.*}`` placeholder
    contract (mart, clean, mart.TABLE, path, outputs).

    For each declared support entry, verifies that if the support dataset
    slug appears in a path-like string literal, a ``{support.NAME.*}``
    placeholder is also present in the SQL.

    Returns a list of warning messages (empty = no drift detected).
    """
    warnings: list[str] = []

    # Build name -> dataset slug map from resolved payloads
    name_slug_map: dict[str, str] = {}
    for payload in support_payloads:
        slug = payload.get("dataset") or payload.get("name")
        if slug:
            name_slug_map[payload["name"]] = slug

    if not name_slug_map:
        return warnings

    # Find which support names are used via placeholder
    used_via_placeholder: set[str] = set()
    for match in re.finditer(
        r"\{support\.([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_.]*)\}", raw_sql
    ):
        used_via_placeholder.add(match.group(1))

    for name, slug in name_slug_map.items():
        if name in used_via_placeholder:
            continue

        escaped = re.escape(slug)
        for str_match in re.finditer(
            r"""['"](?:[^'"]*""" + escaped + r"""[^'"]*)['"]""",
            raw_sql,
        ):
            text = str_match.group(0)
            # Filtra falsi positivi: deve sembrare un path (slash, backslash, extension)
            if not any(c in text for c in ("/", "\\", ".")):
                continue
            warnings.append(
                f"Support '{slug}' referenced via hardcoded path "
                f"instead of a {{support.{name}.*}} placeholder: "
                f"{'' if not sql_label else sql_label + ' > '}{text[:120]}"
            )

    return warnings


def flatten_support_template_ctx(
    payloads: list[dict[str, Any]], *, year: int | None = None
) -> dict[str, Any]:
    """Espone i payload come `support.<name>.*` nel template SQL.

    ``year`` abilita la lettura per-anno dei mart: per un support ``dataset``
    multi-anno, ``{support.X.mart.<tabella>}`` diventa il file dell'anno del
    **run** (``mart_by_year``). Senza ``year`` — o se il support non ha
    quell'anno — resta il comportamento storico (``mart_by_table``, cioè il
    primo anno del support); così i support a un solo anno non cambiano.
    """
    ctx: dict[str, Any] = {}
    for payload in payloads:
        name = payload["name"]
        ctx[f"support.{name}.outputs"] = payload["outputs"]
        ctx[f"support.{name}.mart"] = payload["mart"]
        if payload.get("clean"):
            ctx[f"support.{name}.clean"] = payload["clean"]
        mart_by_table = payload.get("mart_by_table") or {}
        if year is not None:
            per_year = (payload.get("mart_by_year") or {}).get(str(year))
            if per_year:
                mart_by_table = per_year
        for table, table_path in mart_by_table.items():
            ctx[f"support.{name}.mart.{table}"] = table_path
        if payload.get("path"):
            ctx[f"support.{name}.path"] = payload["path"]
    return ctx


def support_inputs_from_payloads(payloads: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Record degli input di un compose dai support già risolti.

    ``external``: ``file`` + ``origin`` (per GCS l'URI canonico
    ``gs://bucket/key``, anche se l'URL effettivo è firmato; per le altre fonti
    l'URL completo) e ``generation`` quando l'URL GCS la specifica, senza
    ``sha256`` se non materializzato.
    ``dataset``/``file``/``codelist``: path locale con lo ``sha256`` preso dal
    metadata del support quando c'è, altrimenti calcolato.
    """
    records: list[dict[str, Any]] = []
    for payload in payloads:
        name = str(payload["name"])
        stype = str(payload["type"])
        if stype == "external":
            remote = list(payload.get("remote_outputs") or payload.get("outputs") or [])
            local = list(payload.get("outputs") or [])
            for index, uri in enumerate(remote):
                origin = canonical_external_uri(str(uri))
                generation = external_uri_generation(str(uri))
                local_path = local[index] if index < len(local) else uri
                record: dict[str, Any] = {
                    "support": name,
                    "file": origin,
                    "origin": origin,
                    "sha256": None,
                    "bytes": None,
                }
                if generation is not None:
                    record["generation"] = generation
                if local_path != uri:
                    local_file = Path(local_path)
                    state = read_layer_metadata(local_file.parent)
                    sha = state.get("content_sha256")
                    size = state.get("content_bytes")
                    if not sha and local_file.is_file():
                        fallback = file_record(local_file)
                        sha, size = fallback["sha256"], fallback["bytes"]
                    record["file"] = local_file.name
                    record["sha256"] = sha
                    record["bytes"] = size
                records.append(record)
            continue

        paths: list[str] = []
        if stype == "dataset":
            paths = [
                str(yp["clean"]) for yp in payload.get("years_resolved") or [] if yp.get("clean")
            ]
            if not paths:
                # support mart-only: gli input sono i mart materializzati
                paths = [str(p) for p in payload.get("existing_outputs") or []]
        else:
            declared_path = payload.get("path")
            if declared_path:
                paths = [str(declared_path)]

        for raw_path in paths:
            path = Path(raw_path)
            record = _local_support_record(path)
            record["support"] = name
            records.append(record)
    return records


def _local_support_record(path: Path) -> dict[str, Any]:
    """Record di un input locale: metadata del support, poi fallback file_record."""
    meta = read_layer_metadata(path.parent)
    for entry in meta.get("outputs") or []:
        if not isinstance(entry, dict):
            continue
        if str(entry.get("file")) == path.name and entry.get("sha256"):
            return {
                "file": path.name,
                "sha256": entry["sha256"],
                "bytes": entry.get("bytes"),
            }
    if path.is_file():
        return file_record(path)
    return {"file": path.name, "sha256": None, "bytes": None}
