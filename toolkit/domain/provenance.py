"""Catena di provenienza di un artefatto pubblicato.

Perché non un indice nel registry: la provenienza è **già scritta accanto al
dato**, in file che il run produce comunque. Ricopiarla in ``registry.json``
significava ~3.000 voci e ~1 MB sui 47 repo del Lab, e la v2 aveva già rimosso
i campi di esecuzione perché nessuno li leggeva
(``toolkit/registry/runs.py``).

Cosa c'è accanto a ogni parquet pubblicato:

- ``metadata.json``: ``inputs[]``/``outputs[]`` con ``sha256``, ``config_hash``,
  ``sql_rendered``, ``toolkit_version``, e (dal 2026-12) ``run_id``;
- ``pipeline_run.json``: ``run_id``, timestamp, metriche per layer,
  ``source_urls``;
- ``_run/clean_rendered.sql``: la SQL eseguita davvero.

Il legame mart→clean è già registrato per checksum: ``metadata.inputs`` del
mart referenzia il parquet clean con il suo ``sha256``. Quindi l'elenco degli
input **è** il grafo e non serve un indice per risalire la catena.

Questo modulo ricompone i frammenti e dichiara esplicitamente cosa manca.
Zero I/O: riceve i sidecar già letti; il fetch vive nel layer CLI.

Limiti dichiarati, non silenziosi:

- si segue **un** anello clean: un compose con più input clean elenca gli
  altri in ``missing`` invece di risolverli; un mart multi-anno non segue
  alcun parent e lo dichiara;
- gli input che non sono parquet clean (``source_layer: mart``) non vengono
  seguiti e sono dichiarati;
- il sidecar flat è risolto in remoto, ma il sync ``per-dataset`` non lo
  pubblica (copia solo i ``*.parquet`` flat): oggi nessun repo che usa quel
  sync produce un mart multi-anno.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from toolkit.core.paths import parse_clean_filename

FULL = "full"
PARTIAL = "partial"
UNKNOWN = "unknown"


@dataclass(frozen=True)
class FileRef:
    """Un file dichiarato in un sidecar."""

    file: str
    sha256: str | None = None
    bytes: int | None = None
    origin: str | None = None


@dataclass(frozen=True)
class Chain:
    """Un anello della catena fonte → raw → clean → mart."""

    slug: str
    layer: str
    year: int | None
    outputs: tuple[FileRef, ...]
    inputs: tuple[FileRef, ...]
    run_id: str | None
    source_urls: tuple[str, ...]
    config_hash: str | None
    toolkit_version: str | None
    sql_rendered: str | None
    parent: Chain | None = None
    parent_link_ok: bool | None = None
    completeness: str = UNKNOWN
    missing: tuple[str, ...] = ()


def _file_refs(raw: Any) -> tuple[FileRef, ...]:
    refs: list[FileRef] = []
    for entry in raw or []:
        if not isinstance(entry, Mapping):
            continue
        name = entry.get("file")
        if not name:
            continue
        size = entry.get("bytes")
        refs.append(
            FileRef(
                file=str(name),
                sha256=entry.get("sha256"),
                bytes=int(size) if isinstance(size, (int, float)) else None,
                origin=str(entry["origin"]) if entry.get("origin") else None,
            )
        )
    return tuple(refs)


def parent_slug_from_clean(filename: str, year: int) -> str | None:
    """Slug del produttore clean a partire dal nome del file consumato dal mart.

    ``ispra_rs_export_2024_clean.parquet`` + 2024 → ``ispra_rs_export``.
    Delega a ``parse_clean_filename`` (contratto unico del nome) e rifiuta un
    anno diverso da quello atteso: un mart 2024 che dichiara un clean 2023 è
    un'anomalia, non un padre.
    """
    parsed = parse_clean_filename(filename)
    if parsed is None or parsed[1] != year:
        return None
    return parsed[0]


def _missing_fields(
    metadata: Mapping[str, Any],
    run: Mapping[str, Any] | None,
    *,
    layer: str,
    inputs: tuple[FileRef, ...],
    outputs: tuple[FileRef, ...],
) -> list[str]:
    """Cosa impedisce alla catena di essere completa, in ordine di gravità."""
    missing: list[str] = []

    if not outputs:
        missing.append("outputs[] assente in metadata.json")
    elif any(ref.sha256 is None for ref in outputs):
        missing.append("sha256 dell'output")

    # Un input esterno (URL) non è scaricato: non c'è un contenuto locale da
    # hashare. Dirlo come "sha256 mancante" è vero ma opaco; il punto è che
    # l'integrità non è verificabile senza fetch.
    without_sha = [ref for ref in inputs if ref.sha256 is None]
    external = [ref.file for ref in without_sha if ref.origin]
    local = [ref.file for ref in without_sha if not ref.origin]
    if external:
        missing.append(
            f"sha256 di {len(external)} input esterni (URL non scaricati: integrità non verificata)"
        )
    if local:
        missing.append(f"sha256 di {len(local)} input ({', '.join(local[:3])})")

    if not metadata.get("config_hash"):
        missing.append("config_hash")

    has_origin = any(ref.origin for ref in inputs)
    # L'URL della fonte si può pretendere solo dal clean, che legge il raw.
    # Un mart legge parquet clean e la fonte la eredita dall'anello a monte.
    needs_source = layer == "clean"

    # Il run record è un dettaglio utile, non una condizione: se l'URL della
    # fonte viaggia già negli input, la catena si chiude dal solo sidecar.
    # Oggi nessun repo corrente pubblica `pipeline_run.json` (la sync copre
    # solo clean/ e mart/), quindi pretenderlo renderebbe tutto "partial".
    if run is None:
        if needs_source and not has_origin:
            missing.append("source_urls (origin assente negli input e run record non pubblicato)")
        return missing

    meta_run_id = metadata.get("run_id")
    run_run_id = run.get("run_id")
    if not meta_run_id:
        missing.append("run_id in metadata.json (i due sidecar non sono collegati)")
    elif run_run_id and str(meta_run_id) != str(run_run_id):
        missing.append(f"run_id incoerente: metadata {meta_run_id} ≠ pipeline_run {run_run_id}")

    if needs_source and not run.get("source_urls") and not has_origin:
        missing.append("source_urls")

    return missing


def build_chain(
    *,
    slug: str,
    layer: str,
    year: int | None = None,
    metadata: Mapping[str, Any] | None,
    pipeline_run: Mapping[str, Any] | None = None,
    parent: Chain | None = None,
) -> Chain:
    """Ricompone un anello della catena dai sidecar già letti.

    ``completeness`` è esplicito per costruzione: un anello senza metadati è
    ``unknown`` (non "completo a metà"), uno con un buco dichiarato è
    ``partial`` con la lista di ciò che manca.
    """
    metadata = metadata or {}
    if not metadata:
        return Chain(
            slug=slug,
            layer=layer,
            year=year,
            outputs=(),
            inputs=(),
            run_id=None,
            source_urls=(),
            config_hash=None,
            toolkit_version=None,
            sql_rendered=None,
            parent=parent,
            completeness=UNKNOWN,
            missing=("metadata.json assente o vuoto",),
        )

    inputs = _file_refs(metadata.get("inputs"))
    outputs = _file_refs(metadata.get("outputs"))
    missing = _missing_fields(metadata, pipeline_run, layer=layer, inputs=inputs, outputs=outputs)

    # Un mart nasce da un clean: se ne dichiara uno e non lo seguiamo, la
    # catena NON è completa. Senza questa regola un compose con parent non
    # risolto (o con più input clean di quanti ne seguiamo) risultava `full`.
    if layer == "mart":
        clean_inputs = [ref.file for ref in inputs if parse_clean_filename(ref.file)]
        # Il marcatore è il layer scritto nel sidecar, non `year is None`:
        # un chiamante può passare un sidecar per-anno senza anno.
        is_multi_year = str(metadata.get("layer") or "") == "mart_multi_year"
        if is_multi_year and clean_inputs:
            # Sidecar flat: artefatto a livello dataset, più anni in un colpo.
            missing.append(f"mart multi-anno: {len(clean_inputs)} input clean non seguiti")
        elif clean_inputs and parent is None:
            missing.append("clean di origine non risolto: " + ", ".join(clean_inputs))
        elif len(clean_inputs) > 1:
            missing.append(
                f"compose con {len(clean_inputs)} input clean: "
                f"seguito solo {parent.slug if parent else '—'}"
            )
        elif inputs and not clean_inputs:
            # Es. `source_layer: mart`: gli input esistono ma non sono clean,
            # quindi non c'è un anello da seguire con le regole attuali.
            missing.append(f"{len(inputs)} input non clean non seguiti (source_layer non clean)")

    parent_link_ok: bool | None = None
    if parent is not None:
        # Integrità del ponte mart→clean: il clean che il mart dichiara di
        # leggere deve essere quello pubblicato, non solo uno con lo stesso nome.
        declared = {ref.sha256 for ref in inputs if ref.sha256}
        published = {ref.sha256 for ref in parent.outputs if ref.sha256}
        if declared and published:
            parent_link_ok = bool(declared & published)
            if not parent_link_ok:
                missing.append("sha256 del clean dichiarato ≠ clean pubblicato")
        # Una catena è completa solo se lo sono tutti i suoi anelli: un clean
        # a monte senza fonte rende incompleta anche la catena del mart.
        if parent.completeness != FULL:
            missing.append(f"anello a monte incompleto: {parent.slug} ({parent.completeness})")

    completeness = PARTIAL if missing else FULL

    run = pipeline_run or {}
    # Le fonti si leggono dall'input (origin) e, solo se il run è **collegato**,
    # dal run record: un `pipeline_run.json` senza `run_id` nei metadati è un
    # residuo legacy di un altro run (misurato: farmacie/2026 ha un run record
    # 1.38.0 che punta a un CSV diverso da quello del clean 1.53.0). Mostrarne
    # gli URL attribuirebbe all'artefatto una fonte che non è la sua.
    meta_run_id = metadata.get("run_id")
    run_run_id = run.get("run_id")
    linked = bool(meta_run_id) and (not run_run_id or str(meta_run_id) == str(run_run_id))
    source_urls = list(
        dict.fromkeys(
            [ref.origin for ref in inputs if ref.origin]
            + ([str(u) for u in (run.get("source_urls") or ())] if linked else [])
        )
    )
    return Chain(
        slug=slug,
        layer=layer,
        year=year,
        outputs=outputs,
        inputs=inputs,
        run_id=metadata.get("run_id"),
        source_urls=tuple(source_urls),
        config_hash=metadata.get("config_hash"),
        toolkit_version=metadata.get("toolkit_version"),
        sql_rendered=metadata.get("sql_rendered"),
        parent=parent,
        parent_link_ok=parent_link_ok,
        completeness=completeness,
        missing=tuple(missing),
    )
