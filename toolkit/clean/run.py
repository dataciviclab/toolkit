from __future__ import annotations

import re
from pathlib import Path
from typing import Any

from toolkit.core.constants import RAW_INPUT_DF_VIEW, RAW_INPUT_SOURCE_VIEW, RAW_INPUT_VIEW
from toolkit.core.duckdb_read import SUPPORTED_INPUT_EXTS
from toolkit.clean.read_config import (
    clean_cfg_with_year_read_override,
    resolve_clean_read_cfg,
)
from toolkit.core.input_selection import select_raw_input
from toolkit.core.config import ensure_dict
from toolkit.core.input_file import RawInputFile, enrich_input_files
from toolkit.core.metadata import (
    config_hash_for_year,
    file_record,
    operational_config_hash,
    read_layer_metadata,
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
from toolkit.core.paths import (
    layer_year_dir,
    resolve_root,
    resolve_sql_path,
    serialize_metadata_path,
)
from toolkit.core.logging import short_path
from toolkit.core.support import (
    canonical_external_uri,
    external_uri_generation,
    resolve_support_payloads,
)
from toolkit.core.template import (
    _strip_sql_comments,
    build_runtime_template_ctx,
    public_template_ctx,
    render_template,
)
from toolkit.clean.sql_execute import _normalize_output_profile, _run_sql

_RAW_INPUT_TOKEN_RE = re.compile(
    r"\b(?:"
    + "|".join(
        re.escape(name)
        for name in sorted(
            {RAW_INPUT_VIEW, RAW_INPUT_SOURCE_VIEW, RAW_INPUT_DF_VIEW}, key=len, reverse=True
        )
    )
    + r")\b",
    re.IGNORECASE,
)

_STRING_LITERAL_RE = re.compile(r"'(?:[^']|'')*'")


def _sql_without_comments_and_literals(sql: str) -> str:
    """SQL con commenti e contenuto dei letterali neutralizzati.

    Il check su ``raw_input`` deve vedere gli identificatori: un commento
    (``-- non usiamo raw_input``) o una stringa (``'raw_input'``) non sono
    un riferimento alla view. I letterali restano come ``''`` per non
    spostare le posizioni.
    """
    return _STRING_LITERAL_RE.sub("''", _strip_sql_comments(sql))


def _reject_raw_input_reference(sql: str) -> None:
    """Un compose senza RAW non può leggere le view RAW.

    Fail esplicito invece di un ``Catalog Error`` di DuckDB: il messaggio deve
    dire cosa cambiare, non solo che la tabella non esiste.
    """
    match = _RAW_INPUT_TOKEN_RE.search(_sql_without_comments_and_literals(sql))
    if match:
        raise ValueError(
            f"clean.sql references {match.group(0)!r} but raw.enabled=false: "
            "this compose has no RAW layer. Read the published artifacts with "
            "{support.NAME.*} instead."
        )


def _support_input_records(
    support_cfg: list[dict[str, Any]] | None,
    *,
    root: Path,
    year: int,
    smoke: bool,
) -> list[dict[str, Any]]:
    """Input del CLEAN di un compose: i support, con origine e checksum.

    ``external``: ``file`` + ``origin`` (per GCS l'URI canonico
    ``gs://bucket/key``, anche se l'URL effettivo è firmato; per le altre fonti
    l'URL completo) e ``generation`` quando l'URL GCS la specifica, senza
    ``sha256`` se non materializzato.
    ``dataset``/``file``/``codelist``: path locale con lo ``sha256`` preso dal
    metadata del support quando c'è, altrimenti calcolato. Senza questa voce la
    provenienza del compose si fermerebbe al clean, con ``inputs`` vuoto.
    """
    if not support_cfg:
        return []
    records: list[dict[str, Any]] = []
    for payload in resolve_support_payloads(
        support_cfg, require_exists=False, smoke=smoke, root=root
    ):
        name = str(payload["name"])
        stype = str(payload["type"])
        if stype == "external":
            remote = list(payload.get("remote_outputs") or payload.get("outputs") or [])
            local = list(payload.get("outputs") or [])
            for index, uri in enumerate(remote):
                origin = canonical_external_uri(str(uri))
                generation = external_uri_generation(str(uri))
                local_path = local[index] if index < len(local) else uri
                # `origin` resta l'URI canonico della fonte (`gs://bucket/key`
                # anche se l'URL effettivo è firmato); `file` è il nome del file
                # locale quando la cache lo ha materializzato (portabile), con
                # lo sha256 e i byte dal sidecar. Senza cache: URI canonico,
                # niente sha.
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


def load_clean_sql(
    clean_cfg: dict[str, Any],
    *,
    dataset: str,
    year: int,
    root: str | Path | None,
    base_dir: Path | None,
    support_cfg: list[dict[str, Any]] | None = None,
    smoke: bool = False,
) -> tuple[Path, str, dict[str, Any]]:
    sql_ref = clean_cfg.get("sql")
    if not sql_ref:
        raise ValueError(
            "clean.sql missing in dataset.yml (expected: clean: { sql: 'sql/clean.sql' })"
        )

    sql_path_obj = resolve_sql_path(sql_ref, base_dir=base_dir)
    if not sql_path_obj.exists():
        raise FileNotFoundError(f"CLEAN SQL file not found: {sql_path_obj}")

    # Risolvi support payloads per rendere disponibili {support.*} nel template
    support_ctx: dict[str, Any] | None = None
    if support_cfg:
        from toolkit.core.support import flatten_support_template_ctx, resolve_support_payloads

        try:
            payloads = resolve_support_payloads(
                support_cfg,
                require_exists=False,
                smoke=smoke,
                root=Path(root) if root else None,
            )
            support_ctx = flatten_support_template_ctx(payloads, year=year)
        except Exception:
            # Se il support non è disponibile (non ancora eseguito), il template
            # fallirà con placeholder {support.*} non risolti — messaggio chiaro
            pass

    template_ctx = build_runtime_template_ctx(
        dataset=dataset,
        year=year,
        root=root,
        base_dir=base_dir,
        support=support_ctx,
    )
    sql = render_template(sql_path_obj.read_text(encoding="utf-8"), template_ctx)
    return sql_path_obj, sql, template_ctx


def _write_rendered_sql(
    out_dir: Path,
    sql: str,
    *,
    output_cfg: dict[str, Any] | None,
) -> Path | None:
    run_dir = out_dir / "_run"
    run_dir.mkdir(parents=True, exist_ok=True)
    rendered_sql_path = run_dir / "clean_rendered.sql"
    rendered_sql_path.write_text(sql, encoding="utf-8")
    return rendered_sql_path


def _selection_params(read_cfg: dict[str, Any], logger) -> tuple[str, str, bool, bool]:
    selection_mode = read_cfg.get("mode")
    glob_pattern = read_cfg.get("glob", "*")
    prefer_from_raw_run = bool(read_cfg.get("prefer_from_raw_run", True))
    allow_ambiguous = bool(read_cfg.get("allow_ambiguous", False))

    if selection_mode is None and read_cfg.get("include") is not None:
        selection_mode = "explicit"
        allow_ambiguous = True
    elif selection_mode is None:
        selection_mode = "latest"

    return str(selection_mode), glob_pattern, prefer_from_raw_run, allow_ambiguous


def _select_clean_inputs(
    raw_dir: Path,
    *,
    logger,
    mode: str,
    root: str | None,
    dataset: str,
    year: int,
    glob: str,
    prefer_from_raw_run: bool,
    include,
    allow_ambiguous: bool,
) -> list[Path]:
    input_files = select_raw_input(
        raw_dir,
        logger,
        mode=mode,
        root=root,
        dataset=dataset,
        year=year,
        glob=glob,
        prefer_from_raw_run=prefer_from_raw_run,
        include=include,
        allow_ambiguous=allow_ambiguous,
    )
    if not input_files:
        raise FileNotFoundError(
            f"No usable RAW files found in {raw_dir}. "
            f"Expected one of: {sorted(SUPPORTED_INPUT_EXTS)}"
        )

    if len(input_files) > 1 and mode != "all":
        raise ValueError(
            "CLEAN input selection returned multiple files for a single-file mode. "
            "Use clean.read.mode=all to read multiple inputs."
        )

    if len(input_files) == 1:
        logger.debug("CLEAN selected RAW input -> %s", input_files[0])
    else:
        logger.debug("CLEAN selected RAW inputs -> %s", [str(path) for path in input_files])

    return input_files


def _source_origins(raw_dir: Path) -> dict[str, str]:
    """Mappa file raw → URL di origine, letto dal ``metadata.json`` del raw.

    Il raw conosce l'URL effettivo (``inputs[].origin``, scritto dal fetch);
    il clean deve propagarlo, altrimenti la catena pubblicata si ferma al
    checksum e non dice da dove arrivano i byte.

    Solo URL ``http(s)``: per le fonti locali il raw scrive un path assoluto,
    che nel metadata pubblicato rompe la portabilità e non è un'origine
    citabile. In quel caso l'input resta con il suo sha256, senza ``origin``.
    """
    meta = read_layer_metadata(raw_dir)
    origins: dict[str, str] = {}
    for entry in meta.get("inputs") or []:
        if not isinstance(entry, dict):
            continue
        name = entry.get("file")
        origin = entry.get("origin")
        if name and origin and str(origin).startswith(("http://", "https://")):
            origins[str(name)] = str(origin)
    return origins


def _clean_metadata_payload(
    *,
    dataset: str,
    source_id: str | None = None,
    year: int,
    base_dir: Path | None,
    root_dir: Path,
    clean_cfg: dict[str, Any],
    sql_path_obj: Path,
    rendered_sql_path: Path | None,
    template_ctx: dict[str, Any],
    read_mode: str,
    read_params_source: list[str],
    read_source_used: str,
    read_params_used: dict[str, Any],
    input_files: list[Path] | list[RawInputFile],
    outputs: list[dict[str, Any]],
    run_id: str | None = None,
    origins: dict[str, str] | None = None,
    support_inputs: list[dict[str, Any]] | None = None,
    operational_hash: str | None = None,
) -> dict[str, Any]:
    # Estrai i path effettivi, supportando sia RawInputFile che Path
    if input_files and hasattr(input_files[0], "path"):
        file_paths: list[Path] = [f.path for f in input_files]  # type: ignore
    else:
        file_paths = input_files  # type: ignore

    origins = origins or {}

    metadata_payload: dict[str, Any] = {
        "layer": "clean",
        "dataset": dataset,
        "year": year,
        "sql": serialize_metadata_path(sql_path_obj, base_dir),
        "sql_rendered": serialize_metadata_path(rendered_sql_path, root_dir),
        "template_ctx": public_template_ctx(template_ctx),
        "read": clean_cfg.get("read"),
        "read_mode": read_mode,
        "read_params_source": read_params_source,
        "read_source_used": read_source_used,
        "read_params_used": read_params_used,
        "config_hash": config_hash_for_year(base_dir, year),
        # `origin` è l'URL effettivo della fonte, già noto al raw. Senza,
        # il clean pubblicato perde il primo anello della catena: si
        # conoscono gli sha256 ma non da dove arrivano i byte.
        "inputs": [file_record(p, origin=origins.get(p.name)) for p in file_paths]
        # Compose senza RAW: gli input veri sono i support. Senza questa voce
        # la catena di provenienza si fermerebbe al clean (inputs vuoto).
        + list(support_inputs or []),
        "outputs": outputs,
        "input_files": [p.name for p in file_paths],
    }
    if operational_hash:
        metadata_payload["operational_config_hash"] = operational_hash
    if source_id:
        metadata_payload["source_id"] = source_id
    # Ponte verso pipeline_run.json: senza run_id il sidecar del clean non si
    # aggancia al suo run record, e la catena fonte→dato resta orfana.
    if run_id:
        metadata_payload["run_id"] = run_id
    return metadata_payload


def _run_clean_impl(
    dataset: str,
    year: int,
    root: str | None,
    clean_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    output_cfg: dict[str, Any] | None = None,
    sample_rows: int | None = None,
    source_id: str | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    smoke: bool = False,
    raw_sources: list[dict[str, Any]] | None = None,
    raw_enabled: bool = True,
    memory_limit: str | None = None,
    run_id: str | None = None,
    work_dir: Path | None = None,
    logical_dir: Path | None = None,
):
    clean_cfg = ensure_dict(clean_cfg)
    operational_hash = operational_config_hash(
        "clean",
        dataset=dataset,
        year=year,
        base_dir=base_dir,
        clean_cfg=clean_cfg,
        support_cfg=ensure_dict(support_cfg) if support_cfg else [],
    )
    clean_cfg, read_by_year_override = clean_cfg_with_year_read_override(clean_cfg, year)
    if read_by_year_override:
        # Override di lettura per anno (es. un dataset multi-anno in cui solo
        # l'anno corrente ha file con newline dentro le virgolette).
        logger.info("CLEAN read override per year=%s: %s", year, sorted(read_by_year_override))
    output_cfg = ensure_dict(output_cfg)
    root_dir = resolve_root(root)
    raw_dir = layer_year_dir(root, "raw", dataset, year)
    out_dir = work_dir or layer_year_dir(root, "clean", dataset, year)
    logical_out_dir = logical_dir or layer_year_dir(root, "clean", dataset, year)
    out_dir.mkdir(parents=True, exist_ok=True)

    support_inputs: list[dict[str, Any]] | None = None
    if not raw_enabled:
        # Compose senza RAW: nessuna directory RAW, nessuna selezione input.
        # I support esterni restano risolti da load_clean_sql ({support.*}).
        read_mode = str(clean_cfg.get("read_mode", "fallback"))
        read_cfg: dict[str, Any] = {}
        relation_read_cfg: dict[str, Any] = {}
        read_params_source: list[str] = ["none"]
        selection_mode: str | None = None
        glob_pattern = "*"
        prefer_from_raw_run = True
        allow_ambiguous = False
        if clean_cfg.get("read"):
            logger.warning("clean.read ignorato: raw.enabled=false (nessun raw_input da leggere)")
        support_inputs = _support_input_records(support_cfg, root=root_dir, year=year, smoke=smoke)
    else:
        if not raw_dir.exists():
            raise FileNotFoundError(
                f"RAW dir not found: {raw_dir}. Run: toolkit run raw -c dataset.yml"
            )

        read_mode = str(clean_cfg.get("read_mode", "fallback"))
        read_cfg, relation_read_cfg, read_params_source = resolve_clean_read_cfg(
            raw_dir, clean_cfg, logger
        )
        selection_mode, glob_pattern, prefer_from_raw_run, allow_ambiguous = _selection_params(
            read_cfg,
            logger,
        )
    sql_path_obj, sql, template_ctx = load_clean_sql(
        clean_cfg,
        dataset=dataset,
        year=year,
        root=root_dir,
        base_dir=base_dir,
        support_cfg=support_cfg,
        smoke=smoke,
    )
    _write_rendered_sql(
        out_dir,
        sql,
        output_cfg=output_cfg,
    )
    if not raw_enabled:
        _reject_raw_input_reference(sql)
        rich_inputs: list[RawInputFile] = []
    else:
        input_files = _select_clean_inputs(
            raw_dir,
            logger=logger,
            mode=str(selection_mode),
            root=root,
            dataset=dataset,
            year=year,
            glob=glob_pattern,
            prefer_from_raw_run=prefer_from_raw_run,
            include=read_cfg.get("include"),
            allow_ambiguous=allow_ambiguous,
        )

        # Arricchisci gli input con metadata delle source (inject_column)
        rich_inputs = enrich_input_files(input_files, raw_sources, year)

    output_path = out_dir / f"{dataset}_{year}_clean.parquet"
    read_source_used, read_params_used, output_profile = _run_sql(
        rich_inputs,
        sql,
        output_path,
        read_cfg=relation_read_cfg,
        read_mode=read_mode,
        logger=logger,
        sample_rows=sample_rows,
        memory_limit=memory_limit,
        bind_raw_input=raw_enabled,
    )
    output_profile = _normalize_output_profile(output_profile)
    output_bytes: int | None = output_path.stat().st_size if output_path.exists() else None

    outputs = [file_record(output_path)]
    metadata_payload = _clean_metadata_payload(
        dataset=dataset,
        source_id=source_id,
        year=year,
        base_dir=base_dir,
        root_dir=root_dir,
        clean_cfg=clean_cfg,
        sql_path_obj=sql_path_obj,
        rendered_sql_path=logical_out_dir / "_run" / "clean_rendered.sql",
        template_ctx=template_ctx,
        read_mode=read_mode,
        read_params_source=read_params_source,
        read_source_used=read_source_used,
        read_params_used=read_params_used,
        input_files=rich_inputs,
        outputs=outputs,
        run_id=run_id,
        origins=_source_origins(raw_dir),
        support_inputs=support_inputs,
        operational_hash=operational_hash,
    )
    metadata_payload["output_profile"] = output_profile
    metadata_payload["publication_schema_version"] = PUBLICATION_SCHEMA_VERSION
    write_metadata(out_dir, metadata_payload)
    output_rows = int(output_profile.get("row_count") or 0)
    col_count = len(output_profile.get("columns") or [])
    logger.info(
        "CLEAN -> %s (%d rows, %d cols)",
        short_path(logical_out_dir / output_path.name, root),
        output_rows,
        col_count or 0,
    )
    return {
        "output_rows": output_rows,
        "output_bytes": output_bytes,
        "col_count": col_count or None,
    }


def run_clean(
    dataset: str,
    year: int,
    root: str | None,
    clean_cfg: dict,
    logger,
    *,
    base_dir: Path | None = None,
    output_cfg: dict[str, Any] | None = None,
    sample_rows: int | None = None,
    source_id: str | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
    smoke: bool = False,
    raw_sources: list[dict[str, Any]] | None = None,
    raw_enabled: bool = True,
    memory_limit: str | None = None,
    run_id: str | None = None,
    stage_dir: Path | None = None,
    publish: bool = True,
):
    # `run_clean` diretto (API/test) scrive in staging e pubblica in modo
    # atomico; il runtime passa una staging esplicita con `publish=False` per
    # validare prima del commit.
    own_staging = stage_dir is None
    if stage_dir is None:
        staged: StagedLayer = prepare_staging(root, "clean", dataset, year, stage_id=run_id)
    else:
        staged = staged_from_dir(root, "clean", dataset, year, Path(stage_dir))
    try:
        result = _run_clean_impl(
            dataset,
            year,
            root,
            clean_cfg,
            logger,
            base_dir=base_dir,
            output_cfg=output_cfg,
            sample_rows=sample_rows,
            source_id=source_id,
            support_cfg=support_cfg,
            smoke=smoke,
            raw_sources=raw_sources,
            raw_enabled=raw_enabled,
            memory_limit=memory_limit,
            run_id=run_id,
            work_dir=staged.stage_dir,
            logical_dir=staged.final_dir,
        )
    except BaseException:
        if own_staging:
            discard_staging(staged)
        raise
    if own_staging and publish:
        publish_staged(staged, logger=logger)
    return result
