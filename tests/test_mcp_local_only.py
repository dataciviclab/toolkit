"""Il server MCP toolkit vede solo il workspace locale.

Contratto: nessun percorso del MCP deve leggere i bucket. Una query su uno
slug pubblicato scaricava i parquet da GCS senza dichiararlo (misurato: 642 MB
in sei ore da `toolkit.mcp.server`), confondendo due perimetri: il workspace
locale e i dati pubblicati (che sono di `dcl-mcp`/`gcs_query`).
"""

from __future__ import annotations

from typing import Any

import pytest

from lab_connectors.mcp.errors import ErrorCode
from toolkit.domain.catalog import LOCAL_BUCKET, CatalogResolver
from toolkit.mcp import aggregate_ops
from toolkit.mcp.errors import ToolkitClientError
from toolkit.mcp.server import toolkit_dataset

pytestmark = pytest.mark.contract


def test_resolve_slug_workspace_non_tocca_gcs(monkeypatch: pytest.MonkeyPatch) -> None:
    """source='workspace' non deve nemmeno chiedere il manifest GCS."""
    resolver = CatalogResolver()

    def boom() -> list[dict[str, Any]]:
        raise AssertionError("il manifest GCS non deve essere richiesto")

    fake = {
        "slug": "ds",
        "year": 2026,
        "path": "/tmp/ds/2026/ds_2026_clean.parquet",
        "bucket": LOCAL_BUCKET,
        "layer": "clean",
    }
    monkeypatch.setattr(resolver, "_gcs_files", boom)
    monkeypatch.setattr(resolver, "_load_local_parquets", lambda: [fake])

    files = resolver.resolve_slug("ds", layer="clean", source="workspace")

    assert [f["path"] for f in files] == ["/tmp/ds/2026/ds_2026_clean.parquet"]


def test_describe_slug_workspace_non_tocca_gcs(monkeypatch: pytest.MonkeyPatch) -> None:
    """`overview` ha lo stesso contratto di `query`: source propagato.

    Regressione: `describe_slug` faceva il pre-check locale ma poi chiamava
    `resolve_slug` senza `source` → default "all" → manifest GCS. Con un
    parquet locale assente per layer/anno, quel fallback scaricava.
    """
    from toolkit.domain import catalog as catalog_mod

    resolver = CatalogResolver()
    fake = {
        "slug": "ds",
        "year": 2026,
        "path": "/tmp/ds/2026/ds_2026_clean.parquet",
        "url": "/tmp/ds/2026/ds_2026_clean.parquet",
        "bucket": LOCAL_BUCKET,
        "layer": "clean",
    }

    def boom() -> list[dict[str, Any]]:
        raise AssertionError("il manifest GCS non deve essere richiesto")

    monkeypatch.setattr(resolver, "_gcs_files", boom)
    monkeypatch.setattr(resolver, "_load_local_parquets", lambda: [fake])
    monkeypatch.setattr(resolver, "_load_workspace_configs", lambda: {"ds"})
    # Non leggiamo il parquet: qui conta solo da dove viene risolto.
    monkeypatch.setattr(catalog_mod, "parquet_preview", lambda *a, **k: {})

    out = resolver.describe_slug("ds", layer="clean", year=2026, source="workspace")

    assert out["_local"] is True


def test_status_non_rifiuta_source_legacy(monkeypatch: pytest.MonkeyPatch) -> None:
    """`source` non è usato da `status`: un valore legacy non deve romperlo."""
    from toolkit.mcp import server as server_mod

    monkeypatch.setattr(server_mod, "dataset_status_impl", lambda *a, **k: {})

    assert toolkit_dataset(action="status", config_path="x", source="all") == {}


def test_layer_query_mcp_passa_workspace(monkeypatch: pytest.MonkeyPatch) -> None:
    """Il wrapper MCP chiede sempre source='workspace' al backend."""
    catturato: dict[str, Any] = {}

    def fake_core(**kwargs: Any) -> dict[str, Any]:
        catturato.update(kwargs)
        return {"ok": True}

    monkeypatch.setattr(aggregate_ops, "_layer_query_core", fake_core)

    aggregate_ops.layer_query(datasets=["ds"], mode="sql", sql="SELECT 1")

    assert catturato.get("source") == "workspace"


def test_toolkit_dataset_rifiuta_gcs() -> None:
    """`toolkit_dataset` non è una porta verso i bucket: errore esplicito."""
    with pytest.raises(ToolkitClientError) as exc:
        toolkit_dataset(action="find", query="rna", source="gcs")

    assert exc.value.code == ErrorCode.INVALID_PARAMS
    assert "dcl-mcp" in str(exc.value)


def test_toolkit_dataset_default_locale(monkeypatch: pytest.MonkeyPatch) -> None:
    """Senza `source` esplicito, la ricerca resta nel workspace."""
    catturato: dict[str, Any] = {}

    def fake_find(**kwargs: Any) -> dict[str, Any]:
        catturato.update(kwargs)
        return {"datasets": []}

    monkeypatch.setattr("toolkit.mcp.server.find_impl", fake_find)

    toolkit_dataset(action="find", query="rna")

    assert catturato.get("source") == "workspace"
