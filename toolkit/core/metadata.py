from __future__ import annotations

import json
from dataclasses import asdict, is_dataclass
from typing import cast
from datetime import datetime, timezone
import hashlib
from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none, write_json_atomic
from toolkit.core.paths import METADATA
from toolkit.version import __version__


def _jsonable(x: Any) -> Any:
    if is_dataclass(x):
        return asdict(cast(Any, x))
    if isinstance(x, Path):
        return str(x)
    return x


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def file_record(path: Path, *, origin: str | None = None) -> dict[str, Any]:
    payload = path.read_bytes()
    record: dict[str, Any] = {
        "file": path.name,
        "sha256": sha256_bytes(payload),
        "bytes": len(payload),
    }
    if origin is not None:
        record["origin"] = origin
    return record


def config_hash_for_year(base_dir: Path | None, year: int) -> str | None:
    if base_dir is None:
        return None

    path = Path(base_dir).resolve() / "dataset.yml"
    if path.exists():
        rendered = path.read_text(encoding="utf-8").replace("{year}", str(year))
        return sha256_bytes(rendered.encode("utf-8"))
    return None


def sha256_file(path: Path) -> str:
    """SHA256 streaming di un file (senza caricarlo tutto in memoria)."""
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _sql_file_sha(sql_ref: Any, base_dir: Path | None) -> str | None:
    if not sql_ref:
        return None
    path = Path(str(sql_ref))
    if not path.is_absolute() and base_dir is not None:
        path = Path(base_dir) / path
    if not path.is_file():
        return None
    return sha256_file(path)


def _canonical_payload_hash(payload: Any) -> str:
    raw = json.dumps(
        payload,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )
    return sha256_bytes(raw.encode("utf-8"))


def operational_config_hash(
    layer: str,
    *,
    dataset: str,
    year: int | None,
    base_dir: Path | None = None,
    raw_cfg: dict[str, Any] | None = None,
    clean_cfg: dict[str, Any] | None = None,
    mart_cfg: dict[str, Any] | None = None,
    support_cfg: list[dict[str, Any]] | None = None,
) -> str:
    """Hash della sola configurazione operativa che influenza l'output del layer.

    - RAW: sezione ``raw``.
    - CLEAN: sezione ``clean`` senza regole di validazione + contenuto SQL.
    - MART: sezione ``mart`` senza regole di validazione + contenuto SQL delle
      tabelle pertinenti (annuali per output per-anno, multi-anno per flat).
    Metadati descrittivi (description, tags, category, notes) non entrano.
    """
    layer_norm = str(layer).strip().lower()
    if layer_norm == "raw":
        return _canonical_payload_hash(
            {
                "layer": "raw",
                "dataset": dataset,
                "year": year,
                "raw": raw_cfg or {},
            }
        )
    if layer_norm == "clean":
        clean_ops = dict(clean_cfg or {})
        clean_ops.pop("validate", None)
        clean_ops.pop("required_columns", None)
        read_by_year = clean_ops.pop("read_by_year", None)
        if isinstance(read_by_year, dict) and str(year) in read_by_year:
            clean_ops["read_by_year_for_year"] = read_by_year[str(year)]
        sql_sha = _sql_file_sha(clean_ops.get("sql"), base_dir)
        return _canonical_payload_hash(
            {
                "layer": "clean",
                "dataset": dataset,
                "year": year,
                "clean": clean_ops,
                "clean_sql_sha256": sql_sha,
                "support": support_cfg or [],
            }
        )
    if layer_norm == "mart":
        mart_ops = {
            key: value
            for key, value in (mart_cfg or {}).items()
            if key not in {"validate", "required_tables", "tables"}
        }
        tables = (mart_cfg or {}).get("tables") or []
        flat = year is None
        selected: list[dict[str, Any]] = []
        sql_hashes: dict[str, str | None] = {}
        for index, table in enumerate(tables):
            if not isinstance(table, dict):
                continue
            is_multi_year = bool(table.get("years"))
            if is_multi_year != flat:
                continue
            name = str(table.get("name") or f"#{index}")
            selected.append(dict(table))
            sql_hashes[name] = _sql_file_sha(table.get("sql"), base_dir)
        mart_ops["tables"] = selected
        mart_ops["sql_sha256"] = sql_hashes
        return _canonical_payload_hash(
            {
                "layer": "mart",
                "dataset": dataset,
                "year": year,
                "mart": mart_ops,
                "support": support_cfg or [],
            }
        )
    raise ValueError(f"layer sconosciuto per operational_config_hash: {layer}")


def write_metadata(
    folder: Path,
    data: dict[str, Any],
    filename: str = METADATA,
) -> Path:
    meta = {
        "metadata_schema_version": 1,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "toolkit_version": __version__,
        **data,
    }

    out = folder / filename
    payload = json.loads(json.dumps(meta, ensure_ascii=False, default=_jsonable))
    write_json_atomic(out, payload)
    return out


def _read_metadata(folder: Path, filename: str = METADATA) -> dict[str, Any] | None:
    path = folder / filename
    if not path.exists():
        return None
    return read_json_or_none(path)


def read_layer_metadata(layer_dir: Path) -> dict[str, Any]:
    """Read ``metadata.json`` from a layer directory.

    ``metadata.json`` is the single source of truth — it contains runtime
    metadata from the pipeline run and validation fields written by
    ``merge_layer_manifest()``.
    """
    return _read_metadata(layer_dir) or {}


# ---------------------------------------------------------------------------
# merge_layer_manifest — merge output file info into metadata.json
# ---------------------------------------------------------------------------


def merge_layer_manifest(
    folder: Path,
    *,
    metadata_path: str = METADATA,
    outputs: list[dict[str, Any]] | None = None,
    primary_output_file: str | None = None,
    sources: list[Any] | None = None,
) -> Path:
    meta = _read_metadata(folder, metadata_path) or {}
    if outputs is not None:
        meta["outputs"] = outputs
    if primary_output_file and not meta.get("primary_output_file"):
        meta["primary_output_file"] = primary_output_file
    if sources and not meta.get("sources"):
        meta["sources"] = sources
    out = folder / metadata_path
    write_json_atomic(out, meta)
    return out
