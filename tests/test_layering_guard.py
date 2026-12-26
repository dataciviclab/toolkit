"""Guard di layering: piani logici Core / Operations / Interfaces.

Il contratto architetturale (ARCHITECTURE_CONTRACT.md §0) definisce tre
responsabilità logiche senza spostare i package:

- Core (data plane): config, runtime, layer RAW/CLEAN/MART, validazione,
  persistenza, provenance, run lifecycle.
- Operations (operational plane): discovery multi-repo, registry, catalog,
  readiness, support cross-repo, profili batch workspace.
- Interfaces: CLI, futura API e agent skills.

Regole di dipendenza: Core non importa Operations né Interfaces; Operations
può importare Core ma non Interfaces; Interfaces può importare entrambi.
Le inversioni Core→Operations esistenti sono eccezioni legacy esplicite,
da rimuovere una alla volta. Nessuna nuova dipendenza inversa è ammessa.

Il vecchio guard core→layer superiori resta attivo sotto. Sostituisce lo
script manuale scripts/audit-imports.py.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

pytestmark = pytest.mark.policy

_PKG = Path(__file__).resolve().parent.parent / "toolkit"
_UPPER = (
    "toolkit.clean",
    "toolkit.mart",
    "toolkit.raw",
    "toolkit.domain",
    "toolkit.scout",
    "toolkit.scaffold",
    "toolkit.plugins",
    "toolkit.cli",
)

# ── Piani logici (ARCHITECTURE_CONTRACT.md §0) ────────────────────────────────
_CORE_MODULES = (
    "toolkit.version",
    "toolkit.runtime",
    "toolkit.core",
    "toolkit.raw",
    "toolkit.clean",
    "toolkit.mart",
    "toolkit.contracts",
    "toolkit.profile",
    "toolkit.scaffold",
    "toolkit.plugins",
    "toolkit.domain.common",
    "toolkit.domain.inspect_utils",
    "toolkit.domain.layer",
    "toolkit.domain.path_resolver",
    "toolkit.domain.preflight",
    "toolkit.domain.profile",
    "toolkit.domain.profiling",
    "toolkit.domain.provenance",
    "toolkit.domain.schema",
    "toolkit.domain.schema_diff",
    "toolkit.domain.source_utils",
    "toolkit.domain.sql_validation",
)
_OPERATIONS_MODULES = (
    "toolkit.registry",
    "toolkit.scout",
    "toolkit.domain.catalog",
    "toolkit.domain.column_values",
    "toolkit.domain.readiness",
    "toolkit.domain.support",
)
_INTERFACE_MODULES = ("toolkit.cli",)

_PLANES: dict[str, tuple[str, ...]] = {
    "Core": _CORE_MODULES,
    "Operations": _OPERATIONS_MODULES,
    "Interfaces": _INTERFACE_MODULES,
}
_PLANE_RANK = {"Core": 0, "Operations": 1, "Interfaces": 2}

# Package "ombrello" senza una singola responsabilità propria: i moduli
# concreti sotto di essi sono classificati singolarmente.
_UMBRELLA_PACKAGES = frozenset({"toolkit.domain"})

# Eccezioni legacy verificate al rebase (Fase 2.6). Ogni coppia è
# (modulo sorgente, modulo importato); rimuovere quando l'inversione sparisce.
_CROSS_PLANE_LEGACY = {
    ("toolkit.core.discovery", "toolkit.registry.layout"),
    ("toolkit.core.support", "toolkit.registry.layout"),
    ("toolkit.domain.layer", "toolkit.domain.catalog"),
    ("toolkit.domain.preflight", "toolkit.scout.http"),
    ("toolkit.profile.preview", "toolkit.scout.http"),
    ("toolkit.raw.freshness", "toolkit.scout.http"),
}


def _package_plane(module: str) -> str | None:
    """Piano logico di un modulo toolkit, o None se non classificato."""
    if module == "toolkit" or module == "toolkit.__init__":
        return "Core"
    for plane, prefixes in _PLANES.items():
        for prefix in prefixes:
            if module == prefix or module.startswith(prefix + "."):
                return plane
    return None


def _module_name(path: Path, package_root: Path) -> str:
    """Nome dotted del modulo (``__init__.py`` → package)."""
    rel = path.relative_to(package_root.parent).with_suffix("")
    parts = list(rel.parts)
    if parts and parts[-1] == "__init__":
        parts = parts[:-1]
    return ".".join(parts)


def _cross_plane_violations(package_root: Path) -> list[str]:
    """Violazioni della matrice di dipendenza tra piani logici."""
    violations: list[str] = []
    for f in sorted(package_root.rglob("*.py")):
        mod = _module_name(f, package_root)
        if f.name == "__init__.py" and mod in _UMBRELLA_PACKAGES:
            continue
        src_plane = _package_plane(mod)
        if src_plane is None:
            violations.append(f"modulo non classificato in un piano: {mod}")
            continue
        for imported, lineno in _imported_modules(ast.parse(f.read_text(encoding="utf-8"))):
            if not (imported == "toolkit" or imported.startswith("toolkit.")):
                continue
            dst_plane = _package_plane(imported)
            if dst_plane is None:
                violations.append(f"{mod}:{lineno} -> {imported} (modulo target non classificato)")
                continue
            # Consentito: stesso piano o dipendenza verso un piano inferiore
            # (Interfaces→Operations/Core, Operations→Core).
            if _PLANE_RANK[src_plane] >= _PLANE_RANK[dst_plane]:
                continue
            if (mod, imported) in _CROSS_PLANE_LEGACY:
                continue
            violations.append(
                f"{mod}:{lineno} -> {imported} "
                f"(inversione {src_plane}→{dst_plane}, non in allowlist legacy)"
            )
    return violations


def _imported_modules(tree: ast.AST) -> list[tuple[str, int]]:
    mods: list[tuple[str, int]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            mods.append((node.module, node.lineno))
        elif isinstance(node, ast.Import):
            mods.extend((alias.name, node.lineno) for alias in node.names)
    return mods


def test_core_does_not_import_upper_layers() -> None:
    """Nessun modulo toolkit.core.* importa layer superiori."""
    violations: list[str] = []
    for f in sorted((_PKG / "core").rglob("*.py")):
        mod = ".".join(f.with_suffix("").parts)
        for imported, lineno in _imported_modules(ast.parse(f.read_text(encoding="utf-8"))):
            for upper in _UPPER:
                if imported == upper or imported.startswith(upper + "."):
                    violations.append(f"{mod}:{lineno} -> {imported}")
    assert not violations, (
        "Inversioni di layering core→superiore:\n"
        + "\n".join(violations)
        + "\n(Muovere il modulo nel layer giusto, come in PR #504.)"
    )


def test_no_new_cross_plane_inversions() -> None:
    """Nessuna nuova dipendenza inversa Core/Operations/Interfaces."""
    violations = _cross_plane_violations(_PKG)
    assert not violations, (
        "Violazioni della matrice Core/Operations/Interfaces "
        "(ARCHITECTURE_CONTRACT.md §0):\n"
        + "\n".join(violations)
        + "\nLe eccezioni legacy esistenti sono in _CROSS_PLANE_LEGACY: "
        "non aggiungerne di nuove; rimuovi quelle risolte."
    )


@pytest.mark.parametrize(
    ("rel_path", "source"),
    [
        ("core/bad.py", "from toolkit.cli.app import app\n"),
        ("registry/bad.py", "from toolkit.cli.app import app\n"),
    ],
)
def test_guard_catches_new_inversions(tmp_path: Path, rel_path: str, source: str) -> None:
    """Il guard fallisce davvero se compare una nuova dipendenza inversa."""
    root = tmp_path / "toolkit"
    bad = root / rel_path
    bad.parent.mkdir(parents=True)
    bad.write_text(source, encoding="utf-8")
    violations = _cross_plane_violations(root)
    assert any("toolkit.cli.app" in v and "non in allowlist legacy" in v for v in violations)


def test_guard_requires_module_plane_classification(tmp_path: Path) -> None:
    """Un nuovo package toolkit deve essere classificato in un piano."""
    root = tmp_path / "toolkit"
    bad = root / "nuovo_piano" / "x.py"
    bad.parent.mkdir(parents=True)
    bad.write_text("x = 1\n", encoding="utf-8")
    violations = _cross_plane_violations(root)
    assert any("modulo non classificato" in v and "toolkit.nuovo_piano.x" in v for v in violations)
