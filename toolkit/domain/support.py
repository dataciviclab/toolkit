"""Orchestrazione support dataset — materializzazione e run.

Separa la parte di orchestration (subprocess, SDMX fetch, run callback)
dalla payload resolution pura in ``toolkit.core.support``. Questo modulo
è chiamato solo dall'orchestrazione CLI (cmd_run), non dai layer runtime
(clean/mart).
"""

from __future__ import annotations

import hashlib
import os
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from lab_connectors.duckdb import safe_connect
from lab_connectors.http import HttpClient

from toolkit.core.redaction import redact_text

from toolkit.core.clean_signing import sign_clean_url, signing_enabled
from toolkit.core.config import ensure_dict
from toolkit.core.exceptions import DownloadError
from toolkit.core.io import read_json_or_none, write_json_atomic
from toolkit.core.pipeline_run import (
    PipelineRunContext,
    finalize_pipeline_on_error,
    record_year_run_in_pipeline,
)
from toolkit.core.support import (
    _codelist_output_path,
    _entry_type,
    canonical_external_uri,
    external_cache_path,
    external_cache_state_path,
    external_uri_generation,
    external_uris,
    materialize_requested,
    resolve_support_payloads,
)
from toolkit.raw.freshness import (
    DEFAULT_USER_AGENT,
    build_state,
    fingerprints_match,
    probe_fingerprint,
    source_hash,
)


def materialize_support(
    entry: dict[str, Any], *, root: Path | None = None, smoke: bool = False
) -> Path | None:
    """Materializza un support non-dataset (codelist/file) sul disco.

    `type: dataset` NON è materializzabile qui: il run del support avviene
    nell'orchestrazione (cmd_run), che ha il config completo.

    Ritorna il path materializzato (o None per il tipo file, che scrive dove
    dichiarato dal command).
    """
    name = str(entry["name"])
    stype = _entry_type(entry)
    if stype == "dataset":
        raise ValueError(f"support dataset '{name}' si materializza via run, non qui")
    if stype == "external":
        raise ValueError(
            f"support external '{name}': usa resolve_and_run_support (cache in "
            "out/data/support/_external), non materialize_support"
        )
    if stype == "codelist":
        if root is None:
            raise ValueError(f"support codelist '{name}' requires root (candidate)")
        return materialize_codelist_to(entry, root, smoke=smoke)
    _materialize_file(entry, name)
    return None


def _materialize_file(entry: dict[str, Any], name: str) -> None:
    command = entry.get("command")
    if not command:
        raise DownloadError(f"support file '{name}' mancante e senza 'command' per rigenerarlo")
    if os.environ.get("TOOLKIT_ALLOW_SCRIPT_SOURCE") != "1":
        raise DownloadError(
            "support file materialization requires TOOLKIT_ALLOW_SCRIPT_SOURCE=1 "
            f"(command per '{name}')"
        )
    result = subprocess.run(command, shell=True, capture_output=True, text=True, timeout=600)
    if result.returncode != 0:
        stderr_preview = result.stderr[:500] if result.stderr else "(no stderr)"
        raise DownloadError(
            f"Support file command failed (exit {result.returncode}): {stderr_preview}"
        )


def materialize_external(
    entry: dict[str, Any],
    *,
    root: Path | None,
    refresh: bool = False,
    logger: Any,
) -> list[Path]:
    """Materializza un support ``external`` in ``out/data/support/_external/``.

    Riusa la logica di freschezza del RAW (ADR-007): una HEAD legge i
    validatori, il file locale si riusa se coincidono, altrimenti si scarica
    una volta. La chiave è l'URI canonico (``gs://bucket/key`` per GCS, l'URL
    completo per le altre fonti): due compose dello stesso repo che leggono lo
    stesso artefatto condividono un file solo, anche con URL firmati diversi.

    Non è un layer: la directory non viene sincronizzata su GCS (il workflow
    pubblica solo clean/ e mart/) e ``--refresh-support`` forza il download.
    """
    if root is None:
        raise ValueError("support external richiede root per la cache")
    name = str(entry["name"])
    urls = external_uris(entry, name)
    if not urls:
        raise DownloadError(f"support external '{name}': nessun URL risolto")
    written: list[Path] = []
    for url in urls:
        target, reused = _materialize_external_url(
            entry, url, root=root, refresh=refresh, logger=logger, name=name
        )
        if reused:
            logger.info("  external %s: cache hit %s", name, target.name)
        else:
            size_mb = target.stat().st_size / 1e6
            logger.info("  external %s: scaricato %s (%.1f MB)", name, target.name, size_mb)
        written.append(target)
    return written


def _source_hash_for_url(entry: dict[str, Any], url: str, generation: str | None = None) -> str:
    args: dict[str, Any] = {"url": url}
    if generation is not None:
        args["generation"] = generation
    return source_hash(
        stype="http_file",
        args=args,
        extractor=None,
        client=entry.get("client") or {},
        output_policy="overwrite",
    )


def _materialize_external_url(
    entry: dict[str, Any],
    url: str,
    *,
    root: Path,
    refresh: bool,
    logger: Any,
    name: str,
) -> tuple[Path, bool]:
    """Riusa o scarica un singolo artefatto. Ritorna ``(path, reused)``.

    La cache è keyed sull'URI canonico (``gs://bucket/key``); HEAD e download
    usano l'URL effettivo passato (eventualmente firmato). ``probe`` e
    ``origin`` vengono normalizzati all'URI canonico così il ``metadata.json``
    resta stabile tra URL firmati diversi dello stesso oggetto.
    """
    origin = canonical_external_uri(url)
    generation = external_uri_generation(url)
    target = external_cache_path(root, url)
    state_path = external_cache_state_path(root, url)
    previous = read_json_or_none(state_path) or {}
    previous_probe = previous.get("probe")
    if not isinstance(previous_probe, dict):
        previous_probe = None
    previous_bytes = previous.get("content_bytes")

    probe_url = sign_clean_url(url, method="HEAD")
    probe = probe_fingerprint("http_file", entry.get("client"), {"url": probe_url})
    if probe:
        probe = dict(probe)
        probe["url"] = origin
        if probe.get("final_url"):
            probe["final_url"] = canonical_external_uri(str(probe["final_url"]))
    file_ok = target.is_file() and target.stat().st_size > 0
    size_ok = file_ok and (
        not isinstance(previous_bytes, int) or target.stat().st_size == previous_bytes
    )
    if not refresh and file_ok and size_ok and fingerprints_match(previous_probe, probe):
        expected_sha = previous.get("content_sha256")
        if isinstance(expected_sha, str) and _sha256_file(target) != expected_sha:
            # File corrotto con la stessa size: i validatori della fonte non lo
            # vedono, il checksum locale sì.
            logger.warning("  external %s: cache corrotta (%s), riscarico", name, target.name)
        else:
            state = build_state(
                status="unchanged",
                basis="probe",
                origin=origin,
                content_sha256=expected_sha,
                content_bytes=previous_bytes if isinstance(previous_bytes, int) else None,
                files=[{"file": target.name}],
                probe=probe,
                source_hash=str(
                    previous.get("source_hash") or _source_hash_for_url(entry, origin, generation)
                ),
            )
            if generation is not None:
                state["generation"] = generation
            write_json_atomic(state_path, state)
            return target, True

    logger.info("  external %s: HEAD %s", name, "ok" if probe else "assente")
    target.parent.mkdir(parents=True, exist_ok=True)
    # Nome unico: due run concorrenti nella stessa cache non devono
    # sovrascriversi il tmp (poi replace è atomico sul target).
    tmp = target.with_name(f".{target.name}.{uuid4().hex}.tmp")
    sha256, size = _download_to_file(sign_clean_url(url, method="GET"), tmp)
    tmp.replace(target)
    state = build_state(
        status="fetched",
        basis="probe" if probe else None,
        origin=origin,
        content_sha256=sha256,
        content_bytes=size,
        files=[{"file": target.name, "bytes": size}],
        probe=probe,
        source_hash=_source_hash_for_url(entry, origin, generation),
    )
    if generation is not None:
        state["generation"] = generation
    write_json_atomic(state_path, state)
    return target, False


def _sha256_file(path: Path) -> str:
    """sha256 locale del file (streaming), per validare la cache al riuso."""
    hasher = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def _response_chunks(response: Any) -> Any:
    """Chunk del body quando il client li espone, altrimenti il body intero.

    ``ResponseLike`` (lab-connectors) non dichiara ``iter_content`` anche se
    sia ``requests.Response`` sia il fallback minimo lo espongono. Il
    ``getattr`` evita di dipendere dal protocollo: senza streaming si legge
    ``.content`` (raro, solo per risposte già in memoria).
    """
    iter_content = getattr(response, "iter_content", None)
    if callable(iter_content):
        return iter_content(chunk_size=1 << 20)
    return [response.content]


def _download_to_file(url: str, target: Path) -> tuple[str, int]:
    """Scarica ``url`` a chunk in ``target``. Ritorna ``(sha256, bytes)``.

    Streaming, non ``download() -> bytes``: gli artefatti possono essere
    decine di MB e non serve tenerli due volte in memoria.
    """
    client = HttpClient(timeout=120, user_agent=DEFAULT_USER_AGENT, max_retries=2)
    result = client.get(url, stream=True)
    response = result.response
    if not result.is_ok or response is None or response.status_code >= 400:
        status = response.status_code if response is not None else "no response"
        if status == 403:
            detail = (
                "403 Forbidden — firma scaduta o permessi IAM/signer insufficienti"
                if signing_enabled()
                else "403 Forbidden — CLEAN privato? attiva DCL_CLEAN_SIGNING=on e DCL_GCS_SIGNER"
            )
        elif status == 404:
            detail = "404 Not Found — oggetto assente o path errato"
        else:
            detail = str(status)
        raise DownloadError(f"external cache download failed ({detail}): {redact_text(url)}")

    hasher = hashlib.sha256()
    size = 0
    try:
        with target.open("wb") as fh:
            for chunk in _response_chunks(response):
                if not chunk:
                    continue
                data = chunk.encode("utf-8") if isinstance(chunk, str) else chunk
                fh.write(data)
                hasher.update(data)
                size += len(data)
    except Exception:
        target.unlink(missing_ok=True)
        raise
    if size == 0:
        target.unlink(missing_ok=True)
        raise DownloadError(f"external cache download vuoto: {redact_text(url)}")
    return hasher.hexdigest(), size


def _codelist_metadata_path(entry: dict[str, Any], root: Path) -> Path:
    """Sidecar di freshness accanto al parquet della codelist."""
    target = _codelist_output_path(root, str(entry["name"]))
    return target.parent / "metadata.json"


def _codelist_max_age(entry: dict[str, Any]) -> int | None:
    """Valida e restituisce ``max_age_days`` (``None`` = disabilitato)."""
    raw = entry.get("max_age_days")
    if raw is None:
        return None
    try:
        max_age = int(raw)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"support codelist '{entry.get('name')}': max_age_days deve essere un intero positivo"
        ) from exc
    if max_age <= 0:
        raise ValueError(f"support codelist '{entry.get('name')}': max_age_days deve essere > 0")
    return max_age


def _codelist_is_stale(entry: dict[str, Any], root: Path) -> bool:
    """True se la codelist ha superato ``max_age_days`` (o non ha sidecar).

    ``max_age_days`` è opt-in: senza il campo il comportamento resta
    "riusa se esiste", backward compatible.
    """
    max_age = _codelist_max_age(entry)
    if max_age is None:
        return False

    state = read_json_or_none(_codelist_metadata_path(entry, root)) or {}
    fetched_at = state.get("fetched_at")
    if not fetched_at:
        return True
    try:
        fetched = datetime.fromisoformat(str(fetched_at).replace("Z", "+00:00"))
    except ValueError:
        return True
    if fetched.tzinfo is None:
        fetched = fetched.replace(tzinfo=UTC)
    age_days = (datetime.now(UTC) - fetched).total_seconds() / 86400
    return age_days > max_age


def materialize_codelist_to(entry: dict[str, Any], root: Path, *, smoke: bool = False) -> Path:
    """Fetch codelist (SDMX) e scrive il parquet canonico nel support layer."""
    from toolkit.plugins.sdmx import SdmxSource

    provider = str(entry.get("provider") or "sdmx")
    if provider != "sdmx":
        raise DownloadError(
            f"support codelist '{entry.get('name')}': provider {provider!r} non supportato"
        )
    agency = str(entry.get("agency") or "ESTAT")
    codelist_id = str(entry["id"])
    name = str(entry["name"])

    src = SdmxSource(timeout=60, retries=2)
    result = src.fetch_codelist(codelist_id, agency=agency)

    target = _codelist_output_path(root, name)
    target.parent.mkdir(parents=True, exist_ok=True)
    _write_codelist_parquet(result, target)
    write_json_atomic(
        _codelist_metadata_path(entry, root),
        {
            "name": name,
            "codelist_id": codelist_id,
            "agency": agency,
            "provider": provider,
            "origin": result.get("origin"),
            "fetched_at": datetime.now(UTC).isoformat(),
            "rows": len(cast(dict[str, str], result.get("codes") or {})),
        },
    )
    return target


def _write_codelist_parquet(result: dict[str, object], target: Path) -> None:
    """Serializza {codes, annotations} in parquet: code, label_en + annotation types."""
    codes = cast(dict[str, str], result.get("codes") or {})
    annotations = cast(dict[str, dict[str, str]], result.get("annotations") or {})

    ann_types: list[str] = []
    for ann in annotations.values():
        for key in ann:
            if key not in ann_types:
                ann_types.append(key)

    rows: list[tuple[str, str, tuple[str, ...]]] = []
    for code, label in sorted(codes.items()):
        ann = annotations.get(code, {})
        rows.append((code, label, tuple(ann.get(t, "") for t in ann_types)))

    import tempfile

    with tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8") as fh:
        import csv

        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["code", "label_en", *ann_types])
        for code, label, ann_values in rows:
            writer.writerow([code, label, *ann_values])
        tmp_csv = fh.name

    try:
        # Connessione dedicata via safe_connect: `duckdb.sql()` userebbe la
        # connessione globale condivisa lasciando in sospeso il risultato del
        # COPY, e il chiamante successivo riceve `ResourceInUseException:
        # connection has an unfinished result`. Il fetch consuma la relazione.
        with safe_connect() as con:
            con.execute(
                f"COPY (SELECT * FROM read_csv('{tmp_csv}', auto_detect=true, all_varchar=true)) "
                f"TO '{target}' (FORMAT PARQUET)"
            ).fetchall()
    finally:
        Path(tmp_csv).unlink(missing_ok=True)


def ensure_external_supports(
    cfg: Any, *, refresh: bool = False, smoke: bool = False, logger: Any
) -> None:
    """Materializza gli external con ``materialize`` prima del layer.

    Chiamata dall'orchestrazione (pipeline e comandi di step): i runner non
    fanno rete, la decisione resta in un punto solo. ``smoke``/sample non
    aggiornano la cache.
    """
    for entry in getattr(cfg, "support", None) or []:
        entry_dict = ensure_dict(entry)
        if str(entry_dict.get("type") or "dataset") != "external":
            continue
        if not materialize_requested(entry_dict):
            continue
        if smoke:
            logger.info("  external %s: cache saltata (smoke/sample)", entry_dict.get("name"))
            continue
        materialize_external(entry_dict, root=cfg.root, refresh=refresh, logger=logger)


def resolve_and_run_support(
    cfg: Any,
    *,
    logger: Any,
    dry_run: bool,
    smoke: bool,
    sample_rows: int | None,
    sample_bytes: int | None,
    sample_mode: bool,
    refresh: bool,
    run_year_fn: Callable[..., Any],
    load_cfg_fn: Callable[..., tuple[Any, Any]],
    pipeline: Any | None = None,
) -> str:
    """Process all support entries: resolve, run, validate.

    Extracted from ``_run_pipeline`` to decouple support orchestration from
    the CLI pipeline. Returns ``"passed"`` or ``"failed"``.

    Args:
        cfg: PipelineConfig for the candidate dataset.
        logger: Logger instance.
        dry_run: If True, only log support entries without executing.
        smoke: If True, support runs use smoke root override.
        sample_rows: Row limit for clean layer.
        sample_bytes: Byte limit for raw layer.
        sample_mode: True if any sampling is active.
        refresh: If True, re-run support even if outputs exist.
        run_year_fn: Callback ``(cfg, year, step, logger, ...) -> RunContext``.
        load_cfg_fn: Callback ``(config_path, root_override=...) -> (cfg, logger)``.
    """
    support_entries = cfg.support or []
    if not support_entries:
        return "passed"

    if not dry_run:
        # Cache degli external: una volta sola, prima di qualunque layer.
        try:
            ensure_external_supports(
                cfg, refresh=refresh, smoke=smoke or sample_mode, logger=logger
            )
        except Exception as exc:
            logger.error("Support external cache failed: %s", exc)
            return "failed"

    logger.info(
        "RUN — processing %d support dataset(s) before candidate",
        len(support_entries),
    )
    for entry in support_entries:
        entry_dict = ensure_dict(entry)
        stype = str(entry_dict.get("type") or "dataset")

        # La validazione del TTL deve avvenire anche al primo run (output
        # mancante), non solo quando la codelist esiste già.
        if stype == "codelist":
            try:
                _codelist_max_age(entry_dict)
            except ValueError as exc:
                logger.error("Support: %s", exc)
                return "failed"

        if dry_run:
            logger.info(
                "  [dry-run] support: %s — type=%s years=%s",
                entry.name,
                stype,
                getattr(entry, "years", []),
            )
            continue

        try:
            payloads = resolve_support_payloads(
                [entry_dict],
                require_exists=False,
                smoke=smoke,
                root=cfg.root,
            )
            payload = payloads[0]
        except Exception as exc:
            logger.error("Support: cannot resolve %s: %s", entry.name, exc)
            return "failed"

        if payload["all_outputs_exist"] and not refresh:
            if stype == "codelist":
                try:
                    stale = _codelist_is_stale(entry_dict, cfg.root)
                except ValueError as exc:
                    logger.error("Support: %s", exc)
                    return "failed"
                if stale:
                    logger.info(
                        "  support %s: codelist oltre max_age_days, refresh",
                        entry.name,
                    )
                else:
                    logger.info("  reuse support %s (output presenti)", entry.name)
                    continue
            else:
                logger.info("  reuse support %s (output presenti)", entry.name)
                continue

        if stype == "dataset":
            try:
                if sample_mode:
                    _sup0, _ = load_cfg_fn(str(entry.config))
                    support_cfg, support_logger = load_cfg_fn(
                        str(entry.config),
                        root_override=str(_sup0.root / "smoke"),
                    )
                else:
                    support_cfg, support_logger = load_cfg_fn(str(entry.config))
            except Exception as exc:
                logger.error("Support: cannot load config %s: %s", entry.config, exc)
                return "failed"

            support_pipeline = PipelineRunContext(
                support_cfg.dataset,
                root=support_cfg.root,
                steps=["all"],
                smoke=smoke,
                parent_pipeline_run_id=getattr(pipeline, "pipeline_run_id", None),
                parent_dataset=getattr(pipeline, "dataset", None),
            )
            if pipeline is not None:
                pipeline.add_pipeline_child(
                    dataset=support_pipeline.dataset,
                    pipeline_run_id=support_pipeline.pipeline_run_id,
                    status="RUNNING",
                    path=support_pipeline.path,
                )

            def _sync_parent() -> None:
                if pipeline is not None:
                    pipeline.add_pipeline_child(
                        dataset=support_pipeline.dataset,
                        pipeline_run_id=support_pipeline.pipeline_run_id,
                        status=support_pipeline.status,
                        path=support_pipeline.path,
                    )

            try:
                for sy in entry.years:
                    logger.info("Support: running %s year=%s", entry.name, sy)
                    try:
                        ctx = run_year_fn(
                            support_cfg,
                            sy,
                            step="all",
                            logger=support_logger,
                            sample_rows=sample_rows,
                            sample_bytes=sample_bytes,
                            smoke=smoke,
                            pipeline=support_pipeline,
                        )
                    except Exception as exc:
                        failed_ctx = getattr(exc, "context", None)
                        if failed_ctx is not None:
                            try:
                                record_year_run_in_pipeline(
                                    support_pipeline,
                                    root=support_cfg.root,
                                    year=sy,
                                    run_context=failed_ctx,
                                )
                            except Exception as persist_exc:
                                logger.warning(
                                    "Persistenza esito support fallita (%s): %s",
                                    sy,
                                    persist_exc,
                                )
                        finalize_pipeline_on_error(support_pipeline, exc)
                        _sync_parent()
                        logger.error("Support run failed: %s year=%s — %s", entry.name, sy, exc)
                        return "failed"

                    if ctx is not None:
                        record_year_run_in_pipeline(
                            support_pipeline,
                            root=support_cfg.root,
                            year=sy,
                            run_context=ctx,
                        )
                    validations = getattr(ctx, "validations", None) or {}
                    all_support_passed = all(
                        validations.get(layer, {}).get("passed", False)
                        for layer in ("raw", "clean", "mart")
                    )
                    if not all_support_passed:
                        support_pipeline.finish(
                            status="FAILED",
                            error=f"support validation failed year={sy}",
                        )
                        _sync_parent()
                        logger.error("Support validation failed: %s year=%s", entry.name, sy)
                        return "failed"
                support_pipeline.finish()
                _sync_parent()
            except BaseException as exc:
                failed_ctx = getattr(exc, "context", None)
                if failed_ctx is not None and support_pipeline.status == "RUNNING":
                    failed_year = getattr(failed_ctx, "year", None)
                    if isinstance(failed_year, int):
                        try:
                            record_year_run_in_pipeline(
                                support_pipeline,
                                root=support_cfg.root,
                                year=failed_year,
                                run_context=failed_ctx,
                            )
                        except Exception as persist_exc:
                            logger.warning(
                                "Persistenza esito support fallita (%s): %s",
                                failed_year,
                                persist_exc,
                            )
                finalize_pipeline_on_error(support_pipeline, exc)
                _sync_parent()
                raise
        elif stype == "external":
            cached = materialize_requested(entry_dict)
            logger.info(
                "Support: external %s (%s)", entry.name, "cache locale" if cached else "GCS"
            )
        else:
            # codelist / file: materializza (fetch / command) — output verificato mancante
            logger.info("Support: materializing %s (%s)", entry.name, stype)
            try:
                materialize_support(entry_dict, root=cfg.root, smoke=smoke)
            except Exception as exc:
                logger.error("Support materialization failed: %s — %s", entry.name, exc)
                return "failed"
            try:
                payloads = resolve_support_payloads(
                    [entry_dict], require_exists=False, smoke=smoke, root=cfg.root
                )
                if not payloads[0]["all_outputs_exist"]:
                    logger.error("Support materialization produced no output: %s", entry.name)
                    return "failed"
            except Exception as exc:
                logger.error("Support: cannot re-resolve %s: %s", entry.name, exc)
                return "failed"

    return "passed"
