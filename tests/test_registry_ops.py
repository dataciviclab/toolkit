"""Test del lettore artifact registry (CLI/MCP: toolkit registry).

Fixture: mini-workspace con due repo, uno con registry/committati.

Marker: contract (lettura cross-repo), pure_unit (conteggio entries).
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from toolkit.registry.reader import list_registries, show_registry


@pytest.fixture
def mini_workspace(tmp_path: Path) -> Path:
    """Workspace con due repo: uno con registry, uno senza."""
    euro = tmp_path / "eurostat"
    (euro / "registry").mkdir(parents=True)
    (euro / "registry" / "registry.json").write_text(
        json.dumps(
            {
                "schema_version": 1,
                "datasets": [{"slug": "eurostat_gdp_nuts3", "name": "GDP"}],
                "signals": [{"id": "x"}, {"id": "y"}],
            }
        ),
        encoding="utf-8",
    )

    (tmp_path / "no-registry-repo").mkdir()
    return tmp_path


@pytest.mark.contract
def test_list_registries(mini_workspace: Path) -> None:
    """Lista i repo con artifact (contract)."""
    data = list_registries(mini_workspace)
    assert data["total_repos"] == 1
    repo = data["repos"][0]
    assert repo["repo"] == "eurostat"
    assert len(repo["artifacts"]) == 1
    reg = repo["artifacts"][0]
    assert reg["name"] == "registry"
    assert reg["sections"]["datasets"] == 1
    assert reg["sections"]["checks"] == 0


@pytest.mark.contract
def test_show_registry_full(mini_workspace: Path) -> None:
    """show senza slug ritorna il payload completo (contract)."""
    data = show_registry("eurostat", "datasets", workspace=mini_workspace)
    assert data["artifact"] == "datasets"
    assert len(data["data"]) == 1


@pytest.mark.contract
def test_show_registry_filter_slug(mini_workspace: Path) -> None:
    """show con slug filtra l'entry richiesta (contract)."""
    data = show_registry(
        "eurostat", "datasets", slug="eurostat_gdp_nuts3", workspace=mini_workspace
    )
    assert data["entry"]["slug"] == "eurostat_gdp_nuts3"


@pytest.mark.contract
def test_show_registry_not_found(mini_workspace: Path) -> None:
    """Artifact o repo inesistente → FileNotFoundError (contract)."""
    with pytest.raises(FileNotFoundError):
        show_registry("eurostat", "marts", workspace=mini_workspace)
    with pytest.raises(FileNotFoundError):
        show_registry("no-registry-repo", "datasets", workspace=mini_workspace)


@pytest.mark.contract
def test_show_registry_slug_missing(mini_workspace: Path) -> None:
    """Slug inesistente → FileNotFoundError (pure_unit)."""
    with pytest.raises(FileNotFoundError):
        show_registry("eurostat", "signals", slug="missing", workspace=mini_workspace)


@pytest.mark.contract
def test_show_registry_nested_repo(tmp_path: Path) -> None:
    """Repo annidato ({dominio}/{repo}): il nome è la chiave, non il path (v2)."""
    nested = tmp_path / "pubblica-amministrazione" / "open-siope" / "registry"
    nested.mkdir(parents=True)
    (nested / "registry.json").write_text(
        json.dumps(
            {
                "schema_version": 2,
                "datasets": [{"slug": "siope_entrate", "partitions": {"2024": 10}}],
                "marts": [],
                "gcs": {"prefix": "siope/", "clean": "year"},
            }
        ),
        encoding="utf-8",
    )
    data = show_registry("open-siope", "datasets", workspace=tmp_path)
    assert data["data"][0]["slug"] == "siope_entrate"


@pytest.mark.pure_unit
def test_section_count_pure() -> None:
    """Conteggio entries per sezione del registry unico (pure_unit)."""
    from lab_connectors.registry.models import Registry

    from toolkit.registry.reader import _section_count

    reg = Registry(
        datasets=[object(), object()],
        marts=[object()],
        signals=[object(), object(), object()],
        codelists=["geo", "units"],
        entities={"entities": {}},
    )
    assert _section_count("datasets", reg) == 2
    assert _section_count("marts", reg) == 1
    assert _section_count("codelists", reg) == 2
    assert _section_count("checks", reg) == 0
    # vista v1 sintetizzata: una voce per dataset (non più i signals del file)
    assert _section_count("signals", reg) == 2
    assert _section_count("entities", reg) == 0


@pytest.mark.contract
def test_show_registry_empty_checks_is_healthy(mini_workspace: Path) -> None:
    """`checks: []` = nessuna anomalia, non sezione assente."""
    data = show_registry("eurostat", "checks", workspace=mini_workspace)
    assert data["artifact"] == "checks"
    assert data["data"] == []
