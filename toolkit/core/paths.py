# toolkit/core/paths.py
from __future__ import annotations

import os
import re
from pathlib import Path, PurePath, PurePosixPath, PureWindowsPath


# ---------------------------------------------------------------------------
# Workspace root — singola fonte di verità
# ---------------------------------------------------------------------------

_TOOLKIT_ROOT = Path(__file__).resolve().parents[2]
_WORKSPACE_MARKER = Path("infra") / "dataciviclab" / "workspace" / "workspace.toml"


def _workspace_root_from(start: Path) -> Path | None:
    try:
        resolved = start.resolve()
    except OSError:
        return None
    for candidate in (resolved, *resolved.parents):
        if (candidate / _WORKSPACE_MARKER).is_file():
            return candidate
    return None


def resolve_workspace_root(workspace: str | os.PathLike[str] | None = None) -> Path:
    """Risolve la root del workspace Lab indipendentemente dal layout del package.

    Ordine di precedenza:
    1. argomento esplicito;
    2. ``DATACIVICLAB_WORKSPACE``;
    3. marker del workspace (``infra/dataciviclab/workspace/workspace.toml``)
       negli antenati della CWD, poi del package;
    4. fallback storico ``_TOOLKIT_ROOT.parent`` (package dentro ``<ws>/toolkit``).
    """
    if workspace:
        return Path(workspace).expanduser()
    env_value = os.environ.get("DATACIVICLAB_WORKSPACE")
    if env_value:
        return Path(env_value).expanduser()
    starts: list[Path] = []
    try:
        starts.append(Path.cwd())
    except OSError:
        pass
    starts.append(_TOOLKIT_ROOT)
    for start in starts:
        found = _workspace_root_from(start)
        if found is not None:
            return found
    return _TOOLKIT_ROOT.parent


# Snapshot calcolato all'import per retrocompatibilità: i consumer runtime
# devono chiamare resolve_workspace_root() per seguire CWD/env correnti.
WORKSPACE_ROOT = resolve_workspace_root()
TOOLKIT_ROOT = _TOOLKIT_ROOT


def _to_pure_path(path: str | os.PathLike[str]) -> PurePath:
    raw = os.fspath(path)
    if "\\" in raw or re.match(r"^[A-Za-z]:[\\/]", raw):
        return PureWindowsPath(raw)
    return PurePosixPath(raw)


def to_root_relative(path: Path, root: Path) -> str:
    path_pure = _to_pure_path(path)
    root_pure = _to_pure_path(root)
    rel = path_pure.relative_to(root_pure)
    return rel.as_posix()


def from_root_relative(rel: str, root: Path) -> Path:
    root_pure = _to_pure_path(root)
    rel_pure = _to_pure_path(rel.replace("\\", "/"))
    return Path(str(root_pure / rel_pure))


def resolve_root(root: str | os.PathLike[str] | None) -> Path:
    return Path(root or ".").expanduser().resolve()


def dataset_dir(root: str | os.PathLike[str] | None, layer: str, dataset: str) -> Path:
    return resolve_root(root) / "data" / layer / dataset


def layer_year_dir(
    root: str | os.PathLike[str] | None, layer: str, dataset: str, year: int | str
) -> Path:
    return dataset_dir(root, layer, dataset) / str(year)


def layer_dataset_dir(root: str | os.PathLike[str] | None, layer: str, dataset: str) -> Path:
    return dataset_dir(root, layer, dataset)


def serialize_metadata_path(path: Path | None, rel_root: Path | None) -> str | None:
    """Serialize a Path relative to rel_root for storage in metadata JSON.

    Returns None if path is None.
    Returns the path as posix string if rel_root is None (absolute path).
    Returns the path relative to rel_root otherwise.
    """
    if path is None:
        return None
    if rel_root is None:
        return path.as_posix()
    return to_root_relative(path, rel_root)


# ---------------------------------------------------------------------------
# Artifact filenames (relative to layer year directory)
# Single source of truth — every writer/reader must use these constants.
# ---------------------------------------------------------------------------

# Validation

# Profile (raw only)
RAW_PROFILE_DIR = "_profile"


RAW_PROFILE = "raw_profile.json"  # sotto _profile/
RAW_SUGGESTED_READ = "suggested_read.yml"  # sotto _profile/

# Metadata
METADATA = "metadata.json"


def resolve_sql_path(sql_ref: str | Path, *, base_dir: Path | None) -> Path:
    """Resolve a SQL file reference to an absolute Path.

    - Absolute Path: returned as-is.
    - Relative Path: resolved relative to base_dir (if provided).
    """
    path = Path(sql_ref)
    if path.is_absolute():
        return path
    if base_dir is None:
        return path
    return base_dir / path


def parse_clean_filename(filename: str) -> tuple[str, int] | None:
    """Estrae ``(slug, anno)`` da ``{slug}_{year}_clean.parquet``.

    Convenzione unica del Lab per il parquet del layer clean. Unica fonte:
    la usano il catalog resolver (discovery dei parquet locali) e il lettore
    di provenienza (per risalire dal mart al clean di origine).

    Returns:
        ``(slug, year)`` oppure ``None`` se il nome non segue la convenzione
        o l'anno non è di quattro cifre.
    """
    if not filename.endswith("_clean.parquet"):
        return None
    stem = filename[: -len(".parquet")]
    if not stem.endswith("_clean"):
        return None
    prefix = stem[: -len("_clean")]
    *slug_parts, year_str = prefix.rsplit("_", 1)
    if not slug_parts or not slug_parts[0]:
        return None
    if year_str.isdigit() and len(year_str) == 4:
        return ("_".join(slug_parts), int(year_str))
    return None
