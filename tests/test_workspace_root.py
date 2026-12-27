"""F5 — discovery della root del workspace indipendente dal layout del package."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from toolkit.cli.app import app
from toolkit.core.paths import resolve_workspace_root

runner = CliRunner()


def _make_workspace(root: Path) -> Path:
    marker = root / "infra" / "dataciviclab" / "workspace" / "workspace.toml"
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text("# workspace di test\n", encoding="utf-8")
    return root


def _write_registry(repo_root: Path) -> Path:
    path = repo_root / "registry" / "registry.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "schema_version": 2,
                "repo": repo_root.name,
                "source_repo": f"dataciviclab/{repo_root.name}",
                "updated_at": "2026-12-27",
                "gcs": {"prefix": f"{repo_root.name}/", "clean": "year"},
                "datasets": [],
                "marts": [],
                "checks": [],
            }
        ),
        encoding="utf-8",
    )
    return path


@pytest.mark.policy
def test_resolve_workspace_root_env_overrides_cwd_marker(tmp_path: Path, monkeypatch) -> None:
    cwd_workspace = _make_workspace(tmp_path / "cwd-lab")
    env_workspace = tmp_path / "env-lab"
    env_workspace.mkdir()
    nested = cwd_workspace / "diritto-legge" / "repo" / "datasets" / "demo"
    nested.mkdir(parents=True)

    monkeypatch.chdir(nested)
    monkeypatch.setenv("DATACIVICLAB_WORKSPACE", str(env_workspace))

    assert resolve_workspace_root() == env_workspace
    explicit = tmp_path / "explicit-lab"
    assert resolve_workspace_root(explicit) == explicit


@pytest.mark.policy
def test_resolve_workspace_root_discovers_marker_from_cwd_ancestors(
    tmp_path: Path, monkeypatch
) -> None:
    workspace = _make_workspace(tmp_path / "lab")
    nested = workspace / "economia-finanza" / "repo" / "datasets" / "demo"
    nested.mkdir(parents=True)

    monkeypatch.chdir(nested)
    monkeypatch.delenv("DATACIVICLAB_WORKSPACE", raising=False)
    # Package fuori dal workspace (snapshot/install): il marker da CWD basta.
    monkeypatch.setattr("toolkit.core.paths._TOOLKIT_ROOT", tmp_path / "snapshot" / "toolkit")

    assert resolve_workspace_root() == workspace.resolve()


@pytest.mark.policy
def test_resolve_workspace_root_falls_back_to_package_parent(tmp_path: Path, monkeypatch) -> None:
    package_root = tmp_path / "legacy" / "toolkit"
    package_root.mkdir(parents=True)
    outside = tmp_path / "outside" / "nested"
    outside.mkdir(parents=True)

    monkeypatch.chdir(outside)
    monkeypatch.delenv("DATACIVICLAB_WORKSPACE", raising=False)
    monkeypatch.setattr("toolkit.core.paths._TOOLKIT_ROOT", package_root)

    assert resolve_workspace_root() == package_root.parent


@pytest.mark.contract
def test_registry_cli_discovers_workspace_from_cwd_marker(tmp_path: Path, monkeypatch) -> None:
    workspace = _make_workspace(tmp_path / "lab")
    repo = workspace / "economia-finanza" / "demo"
    _write_registry(repo)
    cwd = workspace / "work" / "nested"
    cwd.mkdir(parents=True)

    monkeypatch.chdir(cwd)
    monkeypatch.delenv("DATACIVICLAB_WORKSPACE", raising=False)
    monkeypatch.setattr("toolkit.core.paths._TOOLKIT_ROOT", tmp_path / "snapshot" / "toolkit")

    listed = runner.invoke(app, ["registry", "list", "--json"])
    assert listed.exit_code == 0, listed.output
    payload = json.loads(listed.stdout)
    assert [item["repo"] for item in payload["repos"]] == ["demo"]

    shown = runner.invoke(app, ["registry", "show", "demo", "registry", "--json"])
    assert shown.exit_code == 0, shown.output
    detail = json.loads(shown.stdout)
    assert detail["repo"] == "demo"
    assert detail["artifact"] == "registry"


@pytest.mark.contract
def test_registry_cli_uses_env_workspace_outside_marker(tmp_path: Path, monkeypatch) -> None:
    workspace = _make_workspace(tmp_path / "lab")
    _write_registry(workspace / "demo")
    cwd = tmp_path / "sandbox" / "nested"
    cwd.mkdir(parents=True)

    monkeypatch.chdir(cwd)
    monkeypatch.setenv("DATACIVICLAB_WORKSPACE", str(workspace))
    monkeypatch.setattr("toolkit.core.paths._TOOLKIT_ROOT", tmp_path / "snapshot" / "toolkit")

    result = runner.invoke(app, ["registry", "list", "--json"])
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert [item["repo"] for item in payload["repos"]] == ["demo"]
