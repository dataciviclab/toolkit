from __future__ import annotations

import shutil
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from toolkit.clean.read_config import clean_cfg_with_year_read_override
from toolkit.core.config import ensure_dict, parse_bool
from toolkit.core.exceptions import DownloadError, EmptyResultError
from toolkit.core.metadata import (
    config_hash_for_year,
    operational_config_hash,
    read_layer_metadata,
    sha256_bytes,
    write_metadata,
)
from toolkit.core.publication import (
    PUBLICATION_SCHEMA_VERSION,
    StagedLayer,
    discard_staging,
    prepare_staging,
    publish_staged,
    staged_from_dir,
)
from toolkit.core.paths import RAW_PROFILE, layer_year_dir, to_root_relative
from toolkit.core.logging import short_path
from toolkit.core.registry import register_builtin_plugins
from toolkit.domain.source_utils import source_applies_to_year
from toolkit.profile.raw import (
    sniff_source_file,
    profile_raw,
    write_raw_profile,
)
from toolkit.core.source_types import fetch_payload_detailed
from toolkit.raw._fetch_utils import (
    _choose_primary_output,
    _fetch_payload,
    _format_args,
    _generate_run_id,
    _infer_ext,
    _resolve_output_path,
)
from toolkit.raw.extractors import get_extractor
from toolkit.raw.freshness import (
    build_state,
    fingerprints_match,
    probe_fingerprint,
    reusable_files,
    source_hash,
    source_state,
)
from toolkit.raw.incremental import (
    append_delta,
    build_since_clause,
)
from toolkit.version import __version__

# Se un test monkeypatcha ``raw_run._fetch_payload`` la chiamata deve restare
# quella (2 valori): il percorso dettagliato si usa solo col dispatcher reale.
_FETCH_PAYLOAD_DEFAULT = _fetch_payload


def _source_provenance_urls(source_provenance: dict[str, Any]) -> list[str]:
    """URL esterni dichiarati dai manifest degli script (per il run record)."""
    urls: list[str] = []
    for provenance in source_provenance.values():
        if not isinstance(provenance, dict):
            continue
        manifest = provenance.get("manifest")
        if not isinstance(manifest, dict):
            continue
        for item in manifest.get("inputs") or []:
            if not isinstance(item, dict):
                continue
            url = item.get("url")
            if isinstance(url, str) and url.startswith(("http://", "https://")):
                urls.append(url)
    return urls


def _baseline_filename(stype: str, name: str, formatted_args: dict, field_name: str) -> str:
    """Nome del file raw che fa da baseline per il fetch incrementale.

    Deve essere deterministico e **identico** al path di scrittura (che usa
    ``formatted_args``): ``filename`` esplicito (con ``{year}`` già sostituito),
    altrimenti ``{name}{ext}``. Con ``output_policy: overwrite`` è la stessa
    path che il run riscrive.

    Le sorgenti con estensione non deterministica (``from_origin``, es.
    ``script``) sono rifiutate: la baseline non sarebbe individuale.
    """
    explicit = formatted_args.get("filename")
    if explicit:
        return str(explicit)
    from toolkit.core.source_types import SOURCE_TYPES

    spec = SOURCE_TYPES.get(stype)
    if spec is not None and spec.ext_mode == "from_origin":
        raise ValueError(
            f"{field_name}.incremental: il source type '{stype}' ha estensione "
            "non deterministica (from_origin); serve args.filename esplicito"
        )
    return f"{name}{_infer_ext(stype, formatted_args)}"


# Formati che il profiler raw sa leggere.
PROFILE_EXTENSIONS = frozenset({".csv", ".tsv", ".txt", ".xlsx", ".xls", ".ods"})


def _profile_reusable(
    *,
    primary_output_file: str,
    reused_files: set[str],
    previous_profile: object,
    previous_toolkit_version: object,
    config_hash: str | None,
    profile_path: Path,
) -> bool:
    """True se il profilo del run precedente descrive ancora questo file.

    Guardie, tutte necessarie:

    - il file primario è fra quelli riusati (contenuto identico e config della
      fonte invariata);
    - il profilo precedente è ``ok`` (un ``failed`` non si eredita) e prodotto
      dalla stessa versione del toolkit (il profiler può cambiare output);
    - il ``dataset.yml`` è identico (``config_hash``): il profilo dipende anche
      da ``clean.read``/``read_mode``, non solo dai byte;
    - il file di profilo esiste ancora (può essere stato pulito a mano).
    """
    if primary_output_file not in reused_files:
        return False
    if not isinstance(previous_profile, dict) or previous_profile.get("status") != "ok":
        return False
    if previous_toolkit_version != __version__:
        return False
    if previous_profile.get("config_hash") != config_hash:
        return False
    return profile_path.is_file()


def _generate_profile(
    *,
    out_dir: Path,
    dataset: str,
    year: int,
    primary_output_path: Path,
    files_written: list[dict],
    clean_cfg: dict,
    logger,
    memory_limit: str | None = None,
) -> tuple[dict | None, dict[str, object] | None]:
    """Sniff + profilo del file primario → ``(profile_hints, profile_meta)``.

    Un profilo vuoto non è un successo: il clean leggerebbe con i soli hint
    dello sniff leggero (o senza hint). Lo stato va nel metadata, altrimenti il
    run resta verde con un profilo inutilizzabile.
    """
    profile_hints = None
    profile_meta: dict[str, object] | None = None
    raw_profile = None
    try:
        profile_hints = sniff_source_file(primary_output_path)
        # I file di *questo* run: il metadata.json sul disco è ancora quello
        # del run precedente, quindi non è una fonte affidabile per la
        # selezione multi-file (mode all/explicit/largest).
        profile_source_files = [
            out_dir / str(entry["file"]) for entry in files_written if entry.get("file")
        ]
        year_clean_cfg, _ = clean_cfg_with_year_read_override(clean_cfg or {}, year)
        raw_profile = profile_raw(
            out_dir,
            dataset,
            year,
            read_cfg=year_clean_cfg.get("read", {}),
            primary_file=primary_output_path,
            read_mode=str(year_clean_cfg.get("read_mode") or "fallback"),
            source_files=profile_source_files,
            logger=logger,
            memory_limit=memory_limit,
        )
        write_raw_profile(out_dir / "_profile", raw_profile)
    except Exception as exc:
        logger.warning("RAW profile generation failed: %s: %s", type(exc).__name__, exc)

    if raw_profile is None:
        return profile_hints, None

    profile_meta = {
        "status": "ok" if raw_profile.columns_raw else "failed",
        "file": raw_profile.file_used,
        "row_count": raw_profile.row_count,
        "columns": len(raw_profile.columns_raw),
        "warnings": [str(w) for w in raw_profile.warnings],
    }
    if not raw_profile.columns_raw:
        logger.warning(
            "RAW profile EMPTY for %s/%s: clean hints ridotti allo sniff leggero (%s)",
            dataset,
            year,
            "; ".join(w.splitlines()[0] for w in raw_profile.warnings if "profile_failed" in w),
        )
    return profile_hints, profile_meta


def _run_raw_impl(
    dataset: str,
    year: int,
    root: str | None,
    raw_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    run_id: str | None = None,
    output_cfg: dict | None = None,
    clean_cfg: dict | None = None,
    sample_bytes: int | None = None,
    source_id: str | None = None,
    work_dir: Path | None = None,
    logical_dir: Path | None = None,
    memory_limit: str | None = None,
):
    """
    Supporta:
    raw:
      extractor: {type, args}   # default extractor
      sources:
        - name: ...
          type: ...
          client: ...
          args: ...
          extractor: {type, args}  # override per source
    """

    # Normalize from _CompatModel to dict if needed
    raw_cfg = ensure_dict(raw_cfg)
    output_cfg = ensure_dict(output_cfg)
    clean_cfg = ensure_dict(clean_cfg)

    register_builtin_plugins()

    final_dir = logical_dir or layer_year_dir(root, "raw", dataset, year)
    out_dir = work_dir or final_dir
    out_dir.mkdir(parents=True, exist_ok=True)
    run_id = run_id or _generate_run_id()
    config_hash = config_hash_for_year(base_dir, year)
    operational_hash = operational_config_hash("raw", dataset=dataset, year=year, raw_cfg=raw_cfg)

    # Stato del run precedente: i fingerprint vivono nel metadata del layer
    # (lo stesso file che riscriviamo a fine run), quindi la lettura va qui.
    # Una config diversa (per anno) invalida lo stato: un cambio di args,
    # filename o extractor deve produrre un fetch nuovo.
    previous_metadata = read_layer_metadata(final_dir)
    previous_fingerprints = previous_metadata.get("fingerprints")
    if not isinstance(previous_fingerprints, dict):
        previous_fingerprints = {}
    fingerprints: dict[str, dict] = {}
    reused_sources: list[dict] = []
    reused_file_paths: set[str] = set()

    default_extractor_spec = raw_cfg.get("extractor")
    default_extractor_fn, default_extractor_args = get_extractor(default_extractor_spec)
    output_policy = str(raw_cfg.get("output_policy", "versioned"))

    sources = raw_cfg.get("sources")
    if not sources:
        raise ValueError("raw.sources missing or empty in dataset.yml")

    files_written: list[dict] = []
    inputs: list[dict] = []
    manifest_sources: list[dict] = []
    skipped_sources: list[dict] = []
    source_provenance: dict[str, dict[str, Any]] = {}
    previous_provenance = previous_metadata.get("source_provenance")
    if not isinstance(previous_provenance, dict):
        previous_provenance = {}

    for i, source in enumerate(sources):
        stype = source.get("type") or source.get("plugin") or "http_file"
        client = source.get("client", {}) or {}
        args = source.get("args", {}) or {}
        name = source.get("name") or source.get("id") or f"source_{i + 1}"
        source_written: list[str] = []
        script_provenance: dict[str, Any] | None = None
        previous_script_provenance = previous_provenance.get(name)

        # Skip source if year is specified and doesn't match the requested year
        if not source_applies_to_year(source, year):
            logger.info(
                f"SKIP source '{name}' (year={source.get('year')} != requested year={year})"
            )
            continue

        # ── Fetch incrementale (append-only) ────────────────────────────
        # La baseline è il raw del run precedente allo stesso path; il
        # watermark ne ricava il filtro {since}. Su checkout fresco (nessuna
        # baseline) il run resta full: corretto, solo più lento.
        incremental = source.get("incremental")
        baseline_path: Path | None = None
        since_clause = ""
        if incremental:
            if output_policy != "overwrite":
                raise ValueError(
                    f"raw.sources[{i}].incremental richiede raw.output_policy: overwrite "
                    f"(baseline stabile allo stesso path); trovato '{output_policy}'"
                )
            # La baseline va risolta sullo STESSO path di scrittura: gli args
            # vanno formattati ({year}) prima di cercarla, altrimenti un
            # filename tipo "voti_{year}.csv" non verrebbe mai trovato e il
            # run sovrascriverebbe la storia col delta.
            baseline_name = _baseline_filename(
                stype, name, _format_args(args, year), f"raw.sources[{i}]"
            )
            baseline_path = final_dir / baseline_name
            since_clause = build_since_clause(baseline_path, incremental)

        formatted_args = _format_args(args, year, extra={"since": since_clause})
        if sample_bytes is not None:
            formatted_args["sample_bytes"] = sample_bytes

        # ── Fingerprint della fonte ──────────────────────────────────────
        # Un delta incrementale e un campione non sono confrontabili con il
        # run precedente: il primo è un pezzo di stream, il secondo è troncato.
        # L'extractor effettivo (override per-source o default del dataset)
        # entra nell'impronta: cambiarlo cambia i file prodotti.
        effective_extractor = source.get("extractor") or default_extractor_spec
        fingerprint_ok = not incremental and sample_bytes is None
        fingerprint_hash = source_hash(
            stype=stype,
            args=formatted_args,
            extractor=effective_extractor,
            client=client,
            output_policy=output_policy,
        )
        previous_state = source_state(previous_fingerprints, name) if fingerprint_ok else None
        if previous_state is not None and previous_state.get("source_hash") != fingerprint_hash:
            previous_state = None
        previous_files = reusable_files(previous_state, final_dir) if previous_state else None
        probe = (
            probe_fingerprint(stype, client, formatted_args)
            if fingerprint_ok and source.get("freshness")
            else None
        )

        reuse_basis: str | None = None
        if (
            probe is not None
            and previous_files is not None
            and fingerprints_match((previous_state or {}).get("probe"), probe)
        ):
            # I validatori della fonte dicono "stesso contenuto": niente download.
            reuse_basis = "probe"

        payload: bytes | None = None
        origin = ""
        content_sha256: str | None = None
        if reuse_basis is None:
            try:
                fetch_details: dict[str, Any] = {}
                if stype == "script" and _fetch_payload is _FETCH_PAYLOAD_DEFAULT:
                    payload, origin, fetch_details = fetch_payload_detailed(
                        stype, client, formatted_args, base_dir=base_dir
                    )
                else:
                    payload, origin = _fetch_payload(
                        stype, client, formatted_args, base_dir=base_dir
                    )
                if fetch_details:
                    script_provenance = fetch_details
            except EmptyResultError:
                # "Niente di nuovo" è uno stato legittimo per un delta, non un
                # errore: con una baseline esistente il run è un no-op.
                if baseline_path is None or not since_clause:
                    raise
                payload = b""
                origin = str(formatted_args.get("endpoint") or "")
                logger.info("RAW incrementale -> nessun dato nuovo (delta vuoto)")
            except DownloadError as exc:
                # Sorgente opzionale: il pacchetto può non esistere per questo anno
                # (es. dataset annuale ANAC che parte solo fino all'anno precedente,
                # coperto da una sorgente delta). Il run prosegue senza quella fonte,
                # ma la perdita resta scritta nel run record e nel metadata del layer.
                if source.get("optional"):
                    reason = f"{type(exc).__name__}: {exc}"
                    skipped_sources.append({"source": name, "type": stype, "reason": reason})
                    manifest_sources.append(
                        {"name": name, "output_file": "", "primary": False, "skipped": True}
                    )
                    logger.warning(
                        "RAW source '%s' opzionale saltata per year=%s (il run prosegue): %s",
                        name,
                        year,
                        reason,
                    )
                    continue
                raise

            if baseline_path is not None and since_clause:
                payload = append_delta(baseline_path, payload)
                logger.info(
                    "RAW incrementale -> %s (delta accodato al baseline)",
                    short_path(baseline_path, root),
                )
            content_sha256 = sha256_bytes(payload)

            # Stessi byte del run precedente → il file non si riscrive.
            # Con `output_policy: versioned` era una copia `file_1`, `file_2`, … a run.
            if previous_files is not None and content_sha256 == (previous_state or {}).get(
                "content_sha256"
            ):
                reuse_basis = "content"

        if reuse_basis is not None:
            state = previous_state or {}
            assert previous_files is not None  # garantito dai rami sopra
            origin = str(state.get("origin") or formatted_args.get("url") or "")
            for entry in previous_files:
                rel_file = str(entry["file"])
                src = final_dir / rel_file
                dst = out_dir / rel_file
                if src.is_file():
                    dst.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copy2(src, dst)
                reused_file_paths.add(rel_file)
                source_written.append(rel_file)
                files_written.append(
                    {
                        "file": rel_file,
                        "bytes": entry.get("bytes"),
                        "sha256": entry.get("sha256"),
                        "source_name": name,
                        "source_type": stype,
                        "origin": origin,
                        "reused": True,
                    }
                )
            inputs.append(
                {
                    "file": formatted_args.get("filename") or name,
                    "bytes": state.get("content_bytes"),
                    "sha256": state.get("content_sha256"),
                    "origin": origin,
                }
            )
            fingerprints[name] = build_state(
                status="unchanged",
                basis=reuse_basis,
                origin=origin,
                content_sha256=state.get("content_sha256"),
                content_bytes=state.get("content_bytes"),
                files=previous_files,
                probe=probe or state.get("probe"),
                source_hash=fingerprint_hash,
            )
            manifest_sources.append(
                {
                    "name": name,
                    "output_file": source_written[0] if source_written else "",
                    "primary": parse_bool(
                        source.get("primary", False), f"raw.sources[{i}].primary"
                    ),
                }
            )
            if script_provenance is not None:
                source_provenance[name] = script_provenance
            elif isinstance(previous_script_provenance, dict):
                source_provenance[name] = previous_script_provenance
            reused_sources.append({"source": name, "basis": reuse_basis})
            logger.info(
                "RAW fingerprint: '%s' invariato (%s) — riuso di %d file senza download",
                name,
                reuse_basis,
                len(previous_files),
            )
            continue

        assert payload is not None  # senza riuso il fetch è avvenuto
        inputs.append(
            {
                "file": formatted_args.get("filename") or name,
                "bytes": len(payload),
                "sha256": content_sha256,
                "origin": origin,
            }
        )

        # extractor: l'override per-source se presente, altrimenti il default
        # del dataset (già risolto sopra in ``effective_extractor``).
        if source.get("extractor"):
            extractor_fn, extractor_args = get_extractor(effective_extractor)
        else:
            extractor_fn, extractor_args = default_extractor_fn, default_extractor_args

        extracted = extractor_fn(payload, extractor_args)  # dict filename->bytes

        # se identity: filename è "file.bin" -> rinomina con nome+estensione inferita
        if list(extracted.keys()) == ["file.bin"]:
            # se specifico filename, uso quello (stabile!)
            explicit = formatted_args.get("filename")
            if explicit:
                extracted = {explicit: payload}
            else:
                ext = _infer_ext(stype, formatted_args, origin=origin)
                extracted = {f"{name}{ext}": payload}

        # scrittura file
        source_file_records: list[dict] = []
        for fname, content in extracted.items():
            final_target = _resolve_output_path(final_dir, fname, output_policy)
            rel_path = Path(to_root_relative(final_target, final_dir))
            fpath = out_dir / rel_path
            fpath.parent.mkdir(parents=True, exist_ok=True)
            fpath.write_bytes(content)
            rel_file = rel_path.as_posix()
            source_written.append(rel_file)

            record = {
                "file": rel_file,
                "bytes": len(content),
                "sha256": sha256_bytes(content),
            }
            source_file_records.append(record)
            files_written.append(
                {
                    **record,
                    "source_name": name,
                    "source_type": stype,
                    "origin": origin,
                }
            )

            logger.info("RAW -> %s", short_path(final_dir / rel_path, root))

        fingerprints[name] = build_state(
            status="fetched",
            basis=None,
            origin=origin,
            content_sha256=content_sha256,
            content_bytes=len(payload),
            files=source_file_records,
            probe=probe,
            source_hash=fingerprint_hash,
        )

        manifest_sources.append(
            {
                "name": name,
                "output_file": source_written[0] if source_written else "",
                "primary": parse_bool(source.get("primary", False), f"raw.sources[{i}].primary"),
            }
        )
        if script_provenance is not None:
            source_provenance[name] = script_provenance

    primary_output_file = _choose_primary_output(manifest_sources, logger)
    primary_output_path = out_dir / primary_output_file
    profile_hints = None
    profile_meta: dict[str, object] | None = None
    if primary_output_path.exists() and primary_output_path.suffix.lower() in PROFILE_EXTENSIONS:
        # Il profilo è deterministico da file primario + `clean.read`: se il
        # file è quello riusato e la config del dataset non è cambiata, il
        # profilo sarebbe identico. Rigenerarlo era il costo dominante di una
        # run senza download (misurato: 2,5 s su 3,1 s su un CSV di 11 MB).
        previous_profile = previous_metadata.get("profile")
        if _profile_reusable(
            primary_output_file=primary_output_file,
            reused_files=reused_file_paths,
            previous_profile=previous_profile,
            previous_toolkit_version=previous_metadata.get("toolkit_version"),
            config_hash=config_hash,
            profile_path=final_dir / "_profile" / RAW_PROFILE,
        ):
            assert isinstance(previous_profile, dict)
            previous_profile_path = final_dir / "_profile" / RAW_PROFILE
            staged_profile_path = out_dir / "_profile" / RAW_PROFILE
            staged_profile_path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(previous_profile_path, staged_profile_path)
            profile_hints = previous_metadata.get("profile_hints")
            profile_meta = {**previous_profile, "reused": True}
            logger.info(
                "RAW profile riusato: contenuto e config invariati (%s)",
                short_path(final_dir / primary_output_file, root),
            )
        else:
            profile_hints, profile_meta = _generate_profile(
                out_dir=out_dir,
                dataset=dataset,
                year=year,
                primary_output_path=primary_output_path,
                files_written=files_written,
                clean_cfg=clean_cfg or {},
                logger=logger,
                memory_limit=memory_limit,
            )
            if profile_meta is not None:
                # Chiave del riuso: il profilo dipende dal dataset.yml
                # (clean.read, read_mode), non solo dai byte.
                profile_meta["config_hash"] = config_hash

    metadata_payload = {
        "layer": "raw",
        "dataset": dataset,
        "year": year,
        "run_id": run_id,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "config_hash": config_hash,
        "operational_config_hash": operational_hash,
        "publication_schema_version": PUBLICATION_SCHEMA_VERSION,
        "primary_output_file": primary_output_file,
        "sources": [
            {"name": entry["name"], "output_file": entry["output_file"]}
            for entry in manifest_sources
        ],
        "inputs": inputs,
        "outputs": [
            {"file": f["file"], "sha256": f["sha256"], "bytes": f["bytes"]} for f in files_written
        ],
        "files": files_written,
        "fingerprints": fingerprints,
        "profile_hints": profile_hints,
        "profile": profile_meta,
    }
    if source_id:
        metadata_payload["source_id"] = source_id
    if skipped_sources:
        metadata_payload["skipped_sources"] = skipped_sources
    if source_provenance:
        metadata_payload["source_provenance"] = source_provenance
    write_metadata(out_dir, metadata_payload)

    output_bytes = sum(f.get("bytes", 0) for f in files_written) if files_written else None
    source_urls = list(
        dict.fromkeys(
            [
                inp["origin"]
                for inp in inputs
                if inp.get("origin") and str(inp["origin"]).startswith("http")
            ]
            + _source_provenance_urls(source_provenance)
        )
    )

    # Righe/colonne dal profilo (appena prodotto o riusato): nessuna rilettura
    # dell'artefatto per contarle.
    output_rows: int | None = None
    col_count: int | None = None
    if profile_meta is not None and profile_meta.get("status") == "ok":
        output_rows = profile_meta.get("row_count")  # type: ignore[assignment]
        col_count = profile_meta.get("columns")  # type: ignore[assignment]

    return {
        "output_bytes": output_bytes,
        "source_urls": source_urls,
        "output_rows": output_rows,
        "col_count": col_count,
        "skipped_sources": skipped_sources,
        "reused_sources": reused_sources,
    }


def run_raw(
    dataset: str,
    year: int,
    root: str | None,
    raw_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    run_id: str | None = None,
    output_cfg: dict | None = None,
    clean_cfg: dict | None = None,
    sample_bytes: int | None = None,
    source_id: str | None = None,
    stage_dir: Path | None = None,
    publish: bool = True,
    memory_limit: str | None = None,
):
    own_staging = stage_dir is None
    if stage_dir is None:
        staged: StagedLayer = prepare_staging(root, "raw", dataset, year, stage_id=run_id)
    else:
        staged = staged_from_dir(root, "raw", dataset, year, Path(stage_dir))
    try:
        result = _run_raw_impl(
            dataset,
            year,
            root,
            raw_cfg,
            logger,
            base_dir=base_dir,
            run_id=run_id,
            output_cfg=output_cfg,
            clean_cfg=clean_cfg,
            sample_bytes=sample_bytes,
            source_id=source_id,
            work_dir=staged.stage_dir,
            logical_dir=staged.final_dir,
            memory_limit=memory_limit,
        )
    except BaseException:
        if own_staging:
            discard_staging(staged)
        raise
    if own_staging and publish:
        publish_staged(staged, logger=logger)
    return result
