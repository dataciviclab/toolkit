"""Persistenza C: staging, pubblicazione atomica e verifica hash.

Protocollo (ARCHITECTURE_CONTRACT §C):

1. ogni layer escrede in ``<root>/data/.staging/<layer>/<dataset>/<year>/<stage_id>/``;
2. i validator leggono la staging (senza path staging nei report);
3. solo dopo validazione verde i file vengono pubblicati con ``os.replace`` per
   singolo file, con ``metadata.json`` come ultimo file (commit marker);
4. cleanup degli output obsoleti solo dopo il commit;
5. su errore/validazione fallita la staging viene scartata e la pubblicazione
   precedente resta intatta.

I metadata nuovi portano ``publication_schema_version: 1`` e l'elenco
autorevole ``outputs[]`` con ``file``/``sha256``/``bytes``. I metadata legacy
senza questi campi restano leggibili in modalità ``legacy`` (non verificati).
"""

from __future__ import annotations

import os
import re
import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from toolkit.core.io import read_json_or_none
from toolkit.core.metadata import sha256_file
from toolkit.core.paths import (
    METADATA,
    layer_dataset_dir,
    layer_year_dir,
    resolve_root,
)

STAGING_ROOT_DIRNAME = ".staging"
PUBLICATION_SCHEMA_VERSION = 1
PUBLICATION_MARKER = "publication_schema_version"
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


class PublicationIntegrityError(RuntimeError):
    """Output pubblicato incoerente (hash/bytes mancanti o non corrispondenti)."""


@dataclass(frozen=True)
class StagedLayer:
    """Directory di staging per una pubblicazione di layer."""

    root: Path
    layer: str
    dataset: str
    year: int | None
    stage_id: str
    stage_dir: Path
    final_dir: Path


@dataclass(frozen=True)
class PublicationCheck:
    """Esito della verifica di una pubblicazione."""

    status: str  # valid | legacy | incoherent | missing_metadata
    errors: tuple[str, ...] = ()
    warnings: tuple[str, ...] = ()
    checked: int = 0
    outputs: tuple[dict[str, Any], ...] = ()

    @property
    def ok(self) -> bool:
        return self.status != "incoherent"

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "errors": list(self.errors),
            "warnings": list(self.warnings),
            "checked": self.checked,
            "outputs": [dict(entry) for entry in self.outputs],
        }


def _year_token(year: int | None) -> str:
    return str(year) if year is not None else "_multi_year"


def final_layer_dir(
    root: str | Path | None,
    layer: str,
    dataset: str,
    year: int | None,
) -> Path:
    root_dir = resolve_root(root)
    if year is None:
        return layer_dataset_dir(root_dir, layer, dataset)
    return layer_year_dir(root_dir, layer, dataset, year)


def staging_base_dir(
    root: str | Path | None,
    layer: str,
    dataset: str,
    year: int | None,
) -> Path:
    root_dir = resolve_root(root)
    return root_dir / "data" / STAGING_ROOT_DIRNAME / layer / dataset / _year_token(year)


def _prune_empty_staging_dirs(start: Path, stop: Path) -> None:
    current = start
    while True:
        try:
            if current == stop or not current.is_dir():
                break
            if any(current.iterdir()):
                break
            current.rmdir()
        except OSError:
            break
        if current.name == STAGING_ROOT_DIRNAME:
            break
        current = current.parent


def prepare_staging(
    root: str | Path | None,
    layer: str,
    dataset: str,
    year: int | None,
    *,
    stage_id: str | None = None,
) -> StagedLayer:
    """Prepara una staging pulita per layer/dataset/year.

    Le staging orfane dello stesso layer/dataset/year rimaste da run
    interrotti vengono rimosse prima di iniziare (recupero al run successivo).
    """
    root_dir = resolve_root(root)
    base = staging_base_dir(root_dir, layer, dataset, year)
    if base.is_dir():
        for child in list(base.iterdir()):
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink()
                except OSError:
                    pass
    sid = stage_id or uuid.uuid4().hex[:12]
    stage_dir = base / sid
    stage_dir.mkdir(parents=True, exist_ok=True)
    return StagedLayer(
        root=root_dir,
        layer=layer,
        dataset=dataset,
        year=year,
        stage_id=sid,
        stage_dir=stage_dir,
        final_dir=final_layer_dir(root_dir, layer, dataset, year),
    )


def staged_from_dir(
    root: str | Path | None,
    layer: str,
    dataset: str,
    year: int | None,
    stage_dir: Path,
) -> StagedLayer:
    """Costruisce un ``StagedLayer`` per una staging già creata dal runtime."""
    root_dir = resolve_root(root)
    stage_path = Path(stage_dir)
    return StagedLayer(
        root=root_dir,
        layer=layer,
        dataset=dataset,
        year=year,
        stage_id=stage_path.name,
        stage_dir=stage_path,
        final_dir=final_layer_dir(root_dir, layer, dataset, year),
    )


def discard_staging(staged: StagedLayer) -> None:
    """Scarta la staging senza toccare la pubblicazione finale."""
    if staged.stage_dir.exists():
        shutil.rmtree(staged.stage_dir, ignore_errors=True)
    _prune_empty_staging_dirs(staged.stage_dir.parent, staged.root / "data")


def _declared_mart_stems(metadata_path: Path) -> set[str] | None:
    payload = read_json_or_none(metadata_path)
    if not isinstance(payload, dict):
        return None
    outputs = payload.get("outputs")
    if not isinstance(outputs, list):
        return None
    stems: set[str] = set()
    for entry in outputs:
        if isinstance(entry, dict):
            name = entry.get("file") or entry.get("name")
            if name:
                stems.add(Path(str(name)).stem)
        elif isinstance(entry, str):
            stems.add(Path(entry).stem)
    return stems


def publish_staged(
    staged: StagedLayer,
    *,
    cleanup_stale_parquet: bool = False,
    logger=None,
) -> list[Path]:
    """Pubblica i file della staging con replace atomico per file.

    Ordine: tutti gli output prima, ``metadata.json`` come ultimo file
    (commit marker). Se ``cleanup_stale_parquet`` è True rimuove i ``*.parquet``
    top-level non dichiarati nel metadata appena pubblicato (solo dopo il
    commit).
    """
    if not staged.stage_dir.is_dir():
        return []

    files = [path for path in staged.stage_dir.rglob("*") if path.is_file()]
    metadata_rel = Path(METADATA)

    def _sort_key(path: Path) -> tuple[int, str]:
        rel = path.relative_to(staged.stage_dir)
        return (1 if rel == metadata_rel else 0, rel.as_posix())

    files.sort(key=_sort_key)
    published: list[Path] = []
    staged.final_dir.mkdir(parents=True, exist_ok=True)
    for source in files:
        rel = source.relative_to(staged.stage_dir)
        target = staged.final_dir / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(source, target)
        published.append(target)

    if cleanup_stale_parquet:
        declared = _declared_mart_stems(staged.final_dir / METADATA)
        if declared:
            for path in sorted(staged.final_dir.glob("*.parquet")):
                if path.stem in declared:
                    continue
                try:
                    path.unlink()
                except OSError:
                    continue
                if logger is not None:
                    logger.warning("MART: rimosso output non dichiarato %s", path)

    shutil.rmtree(staged.stage_dir, ignore_errors=True)
    _prune_empty_staging_dirs(staged.stage_dir.parent, staged.root / "data")
    return published


def _entry_error(entry: Any, *, strict: bool) -> tuple[dict[str, Any] | None, str | None]:
    if not isinstance(entry, dict):
        if strict:
            return None, "outputs[] contiene una voce non valida (atteso oggetto)"
        return None, None
    name = entry.get("file")
    sha = entry.get("sha256")
    size = entry.get("bytes")
    if not isinstance(name, str) or not name.strip():
        if strict:
            return None, "voce outputs[] senza campo 'file'"
        return None, None
    if not isinstance(sha, str) or not _SHA256_RE.match(sha):
        if strict:
            return None, f"sha256 mancante o non valido per output '{name}'"
        return None, None
    if isinstance(size, bool) or not isinstance(size, int) or size < 0:
        if strict:
            return None, f"bytes mancante o non valido per output '{name}'"
        return None, None
    return {"file": name, "sha256": sha, "bytes": size}, None


def verify_publication(
    layer_dir: str | Path,
    *,
    target_file: str | None = None,
) -> PublicationCheck:
    """Verifica coerenza di una pubblicazione (metadata + file + hash/bytes)."""
    directory = Path(layer_dir)
    metadata_path = directory / METADATA
    if not metadata_path.is_file():
        return PublicationCheck(
            status="missing_metadata",
            warnings=("metadata.json assente",),
        )
    payload = read_json_or_none(metadata_path)
    if not isinstance(payload, dict):
        return PublicationCheck(
            status="incoherent",
            errors=("metadata.json illeggibile o non JSON",),
        )

    marker = payload.get(PUBLICATION_MARKER)
    strict = isinstance(marker, int) and not isinstance(marker, bool) and marker >= 1
    raw_outputs = payload.get("outputs")
    if not isinstance(raw_outputs, list) or not raw_outputs:
        message = "outputs[] mancante o vuoto in metadata.json"
        if strict:
            return PublicationCheck(status="incoherent", errors=(message,))
        return PublicationCheck(
            status="legacy",
            warnings=(message + " (metadata legacy: verifica non disponibile)",),
        )

    errors: list[str] = []
    warnings: list[str] = []
    verified: list[dict[str, Any]] = []
    checked = 0
    incomplete_legacy = False
    declared_names: set[str] = set()

    for entry in raw_outputs:
        normalized, entry_err = _entry_error(entry, strict=strict)
        if entry_err:
            errors.append(entry_err)
            continue
        if normalized is None:
            incomplete_legacy = True
            if isinstance(entry, dict) and isinstance(entry.get("file"), str):
                declared_names.add(str(entry["file"]))
            continue
        declared_names.add(normalized["file"])
        verified.append(normalized)
        path = directory / normalized["file"]
        if not path.is_file():
            errors.append(f"output mancante su disco: {normalized['file']}")
            continue
        try:
            actual_size = path.stat().st_size
        except OSError as exc:
            errors.append(f"output non leggibile: {normalized['file']} ({exc})")
            continue
        if actual_size != normalized["bytes"]:
            errors.append(
                f"bytes diversi per {normalized['file']}: "
                f"dichiarati {normalized['bytes']}, trovati {actual_size}"
            )
            continue
        try:
            actual_sha = sha256_file(path)
        except OSError as exc:
            errors.append(f"output non leggibile: {normalized['file']} ({exc})")
            continue
        checked += 1
        if actual_sha != normalized["sha256"]:
            errors.append(
                f"sha256 diverso per {normalized['file']}: "
                f"dichiarato {normalized['sha256'][:12]}…, trovato {actual_sha[:12]}…"
            )

    if target_file:
        if target_file not in declared_names:
            if strict:
                errors.append(f"output non dichiarato in metadata.json: {target_file}")
            else:
                incomplete_legacy = True
        elif strict and not any(entry["file"] == target_file for entry in verified):
            # already reported as entry error above
            pass

    if errors:
        return PublicationCheck(
            status="incoherent",
            errors=tuple(errors),
            warnings=tuple(warnings),
            checked=checked,
            outputs=tuple(verified),
        )
    if strict:
        return PublicationCheck(
            status="valid",
            checked=checked,
            outputs=tuple(verified),
        )
    if incomplete_legacy:
        warnings.append("metadata legacy: outputs senza sha256/bytes (verifica non disponibile)")
    return PublicationCheck(
        status="legacy",
        warnings=tuple(warnings),
        checked=checked,
        outputs=tuple(verified),
    )


def assert_published_file(path: Path | str, *, layer_dir: Path | None = None) -> PublicationCheck:
    """Regola consumer: un file locale pubblicato deve essere coerente col metadata.

    Metadata assente o legacy senza marker: lettura compatibile (``legacy`` /
    ``missing_metadata``). Metadata nuovo (``publication_schema_version``) con
    hash/bytes diversi, file mancante o output non dichiarato: solleva
    ``PublicationIntegrityError``.
    """
    text = str(path)
    if text.startswith(("s3://", "http://", "https://", "gs://")):
        return PublicationCheck(status="legacy")
    p = Path(path)
    directory = Path(layer_dir) if layer_dir is not None else p.parent
    metadata_path = directory / METADATA
    if not metadata_path.is_file():
        return PublicationCheck(status="missing_metadata", warnings=("metadata.json assente",))
    check = verify_publication(directory, target_file=p.name)
    if check.status == "incoherent":
        details = "; ".join(check.errors) or "pubblicazione incoerente"
        raise PublicationIntegrityError(f"Pubblicazione incoerente per {p}: {details}")
    return check
