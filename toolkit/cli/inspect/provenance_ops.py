"""inspect provenance — catena fonte → raw → clean → mart di un artefatto.

Legge i sidecar già scritti accanto al parquet (``metadata.json``,
``pipeline_run.json``) e ricompone la catena. Nessun indice nuovo, nessun
campo da aggiungere al registry.

Due sorgenti, esplicite:

- ``--source local``: ``out/`` del workspace. Il ``run_id`` appena scritto nei
  metadati punta a ``out/data/_runs/<slug>/<anno>/<run_id>.json``, quindi in
  locale la catena include anche ``source_urls`` del run record.
- ``--source remote`` (default): oggetti pubblici su GCS.

Esempi:
    toolkit inspect provenance -c dataset.yml --year 2026 --source local
    toolkit inspect provenance -c dataset.yml --year 2024 --layer mart --json
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable, Mapping

import typer

from lab_connectors.formatters import fmt_num
from lab_connectors.gcs.paths import https_url
from lab_connectors.http import HttpClient
from toolkit.core.config import load_config
from toolkit.core.io import read_json_or_none
from toolkit.core.paths import layer_year_dir
from toolkit.core.publication import verify_publication
from toolkit.domain.provenance import (
    Chain,
    build_chain,
    parent_slug_from_clean,
)

SOURCES = ("remote", "local")


@dataclass(frozen=True)
class Sidecars:
    """I due file che accompagnano un artefatto, già letti.

    ``dataset_level`` marca il sidecar *flat* (``{slug}/metadata.json``): è un
    artefatto a livello dataset (mart multi-anno), non di un singolo anno.
    """

    metadata: dict[str, Any] | None
    run: dict[str, Any] | None
    where: str
    dataset_level: bool = False
    publication: dict[str, Any] | None = None


# ---------------------------------------------------------------------------
# lettura: locale
# ---------------------------------------------------------------------------


def _read_json_file(path: Path) -> dict[str, Any] | None:
    """Sidecar JSON, garantito oggetto. La lettura è ``read_json_or_none``."""
    payload = read_json_or_none(path)
    return payload if isinstance(payload, dict) else None


def _local_sidecars(cfg, slug: str, year: int, layer: str) -> Sidecars:
    root = Path(cfg.root)
    year_dir = layer_year_dir(cfg.root, layer, slug, year)
    meta_path = year_dir / "metadata.json"
    dataset_level = False
    if not meta_path.is_file() and layer == "mart":
        # Mart multi-anno: il metadata vive un livello sopra, senza anno.
        flat_path = root / "data" / "mart" / slug / "metadata.json"
        if flat_path.is_file():
            meta_path = flat_path
            dataset_level = True

    metadata = _read_json_file(meta_path)
    run = None
    run_id = (metadata or {}).get("run_id")
    if run_id and not dataset_level:
        run = _read_json_file(root / "data" / "_runs" / slug / str(year) / f"{run_id}.json")
    publication = verify_publication(meta_path.parent).to_dict() if meta_path.is_file() else None
    return Sidecars(
        metadata=metadata,
        run=run,
        where=str(meta_path),
        dataset_level=dataset_level,
        publication=publication,
    )


# ---------------------------------------------------------------------------
# lettura: remota
# ---------------------------------------------------------------------------


def _fetch_json(client: HttpClient, url: str) -> dict[str, Any] | None:
    """GET di un sidecar pubblico; None se assente o non JSON.

    ``is_ok`` è True anche su errore HTTP (response presente): il controllo
    sullo status deve essere esplicito, altrimenti un 404 sembra un successo.
    """
    result = client.get(url)
    if not result.is_ok or result.response is None:
        return None
    if result.response.status_code >= 400:
        return None
    try:
        payload = result.response.json()
    except ValueError:
        return None
    return payload if isinstance(payload, dict) else None


def _remote_sidecars(client: HttpClient, prefix: str, slug: str, year: int, layer: str) -> Sidecars:
    bucket = "clean" if layer == "clean" else "mart"
    meta_url = https_url(bucket, "metadata_json", prefix=prefix, slug=slug, year=year)
    metadata = _fetch_json(client, meta_url)
    dataset_level = False

    # Fallback flat: il mart multi-anno pubblica un solo sidecar a livello
    # dataset ({slug}/metadata.json), non uno per anno.
    if metadata is None and layer == "mart":
        flat_url = https_url(bucket, "metadata_json_flat", prefix=prefix, slug=slug)
        metadata = _fetch_json(client, flat_url)
        if metadata is not None:
            meta_url, dataset_level = flat_url, True

    run = None
    if metadata is not None and not dataset_level:
        run = _fetch_json(
            client, https_url(bucket, "pipeline_run", prefix=prefix, slug=slug, year=year)
        )
    return Sidecars(metadata=metadata, run=run, where=meta_url, dataset_level=dataset_level)


# ---------------------------------------------------------------------------
# rendering
# ---------------------------------------------------------------------------


def _sql_base(where: str) -> str | None:
    """Cartella ``_run/`` pubblica, se i sidecar vengono da GCS."""
    if not where.startswith("http"):
        return None
    return where.rsplit("/", 1)[0] + "/_run"


def _chain_to_dict(chain: Chain) -> dict[str, Any]:
    """``asdict`` ricorre nei dataclass annidati: il parent è già convertito."""
    return asdict(chain)


def _fmt_bytes(value: int | None) -> str:
    """Byte con separatore italiano (``fmt_num`` condiviso)."""
    return f"{fmt_num(value)} B" if value is not None else "—"


def _fmt_sha(value: str | None) -> str:
    return f"{value[:8]}…" if value else "—"


def _print_chain(
    chain: Chain,
    *,
    indent: str = "",
    sql_base: str | None = None,
    parent_sql_base: str | None = None,
) -> None:
    head = f"{indent}{chain.slug}"
    if chain.year is not None:
        head += f" {chain.year}"
    typer.echo(f"{head} · {chain.layer} · chain: {chain.completeness}")

    for ref in chain.outputs:
        typer.echo(
            f"{indent}  artifact  {ref.file:<44} sha256 {_fmt_sha(ref.sha256)}  {_fmt_bytes(ref.bytes)}"
        )
    for ref in chain.inputs:
        typer.echo(
            f"{indent}  input     {ref.file:<44} sha256 {_fmt_sha(ref.sha256)}  {_fmt_bytes(ref.bytes)}"
        )

    build = " · ".join(
        part
        for part in (
            f"toolkit {chain.toolkit_version}" if chain.toolkit_version else "",
            f"config_hash {_fmt_sha(chain.config_hash)}" if chain.config_hash else "",
        )
        if part
    )
    if build:
        typer.echo(f"{indent}  build     {build}")
    if chain.sql_rendered:
        name = chain.sql_rendered.rsplit("/", 1)[-1]
        shown = f"{sql_base}/{name}" if sql_base else chain.sql_rendered
        typer.echo(f"{indent}  sql       {shown}")
    if chain.run_id:
        typer.echo(f"{indent}  run       {chain.run_id}")
    for url in chain.source_urls:
        typer.echo(f"{indent}  source    {url}")

    if chain.parent is not None:
        link = {True: "sha256 ok", False: "sha256 NON coerente", None: "non verificabile"}[
            chain.parent_link_ok
        ]
        typer.echo(f"{indent}  parent    {chain.parent.slug} {chain.parent.year} · {link}")
        _print_chain(chain.parent, indent=indent + "    ", sql_base=parent_sql_base)

    if chain.missing:
        typer.echo(f"{indent}  manca:")
        for item in chain.missing:
            typer.echo(f"{indent}    - {item}")


# ---------------------------------------------------------------------------
# comando
# ---------------------------------------------------------------------------


def provenance(
    config: str | None = typer.Option(None, "--config", "-c", help="Path or slug to dataset.yml"),
    year: int | None = typer.Option(None, "--year", "-y", help="Dataset year (default: latest)"),
    layer: str = typer.Option("clean", "--layer", "-l", help="Layer: clean, mart"),
    prefix: str = typer.Option("", "--prefix", help="Prefisso GCS del repo (solo remote)"),
    source: str = typer.Option(
        "remote", "--source", help="Sorgente dei sidecar: remote (GCS) o local (out/)"
    ),
    json_output: bool = typer.Option(False, "--json", help="Output JSON"),
):
    """Ricostruisce la catena di provenienza di un artefatto."""
    layer = layer.lower()
    if layer not in {"clean", "mart"}:
        raise typer.BadParameter("--layer ammessi: clean, mart")
    source = source.lower()
    if source not in SOURCES:
        raise typer.BadParameter(f"--source ammessi: {', '.join(SOURCES)}")

    cfg = load_config(config)
    slug = cfg.dataset
    yr = year if year is not None else (max(cfg.years) if cfg.years else None)
    if yr is None:
        raise typer.BadParameter(f"No years configured in {config}")

    client_cm = HttpClient(timeout=30) if source == "remote" else None
    client = client_cm.__enter__() if client_cm is not None else None

    def load(target_slug: str, target_layer: str, target_year: int) -> Sidecars:
        if source == "local":
            return _local_sidecars(cfg, target_slug, target_year, target_layer)
        assert client is not None
        return _remote_sidecars(client, prefix, target_slug, target_year, target_layer)

    try:
        here = load(slug, layer, yr)
        if here.metadata is None:
            typer.echo(f"metadata.json non trovato ({source}): {here.where}", err=True)
            raise typer.Exit(code=1)

        found = (
            _load_parent(load, here.metadata, yr)
            if layer == "mart" and not here.dataset_level
            else None
        )
        parent_sides = found[1] if found else None
        parent = None
        if found is not None and found[1].metadata is not None:
            parent = build_chain(
                slug=found[0],
                layer="clean",
                year=yr,
                metadata=found[1].metadata,
                pipeline_run=found[1].run,
            )

        publication_errors: list[str] = []
        for side in (here, parent_sides):
            if side is None or not side.publication:
                continue
            if side.publication.get("status") == "incoherent":
                publication_errors.extend(
                    str(item) for item in side.publication.get("errors") or []
                )
        if publication_errors:
            typer.echo(
                "pubblicazione incoerente: " + "; ".join(publication_errors),
                err=True,
            )
            raise typer.Exit(code=1)

        chain = build_chain(
            slug=slug,
            layer=layer,
            year=None if here.dataset_level else yr,
            metadata=here.metadata,
            pipeline_run=here.run,
            parent=parent,
        )

        if json_output:
            from toolkit.cli.common import echo_json

            echo_json(_chain_to_dict(chain))
            return

        _print_chain(
            chain,
            sql_base=_sql_base(here.where),
            parent_sql_base=_sql_base(parent_sides.where) if parent_sides else None,
        )
        typer.echo("")
        typer.echo(f"sorgente:     {source}")
        typer.echo(f"metadata:     {here.where}")
        if here.dataset_level:
            typer.echo("livello:      dataset (mart multi-anno, nessun anno singolo)")
        if here.run is None:
            typer.echo("run record:   non disponibile")
    finally:
        if client_cm is not None:
            client_cm.__exit__(None, None, None)


def _load_parent(
    load: Callable[[str, str, int], Sidecars],
    metadata: Mapping[str, Any],
    year: int,
) -> tuple[str, Sidecars] | None:
    """Anello clean a monte di un mart, risolto dal nome del file consumato."""
    for entry in metadata.get("inputs") or []:
        if not isinstance(entry, Mapping):
            continue
        name = str(entry.get("file") or "")
        parent_slug = parent_slug_from_clean(name, year)
        if not parent_slug:
            continue
        return parent_slug, load(parent_slug, "clean", year)
    return None
