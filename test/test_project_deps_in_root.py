"""Every project's dependencies are also root dependencies.

The images install `uv export` of the root project, so a package a project
declares but the root does not is simply absent from the image -- unless some
other root dependency happens to pull it in. cachetools was in exactly that
state: the site imports it, only projects/ccdexplorer_site listed it, and it
reached the image through fastmcp. Removing fastmcp would have shipped a site
that fails at import.
"""

import tomllib
from pathlib import Path

import pytest
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name

REPO = Path(__file__).resolve().parent.parent


def _names(pyproject: Path) -> set[str]:
    deps = tomllib.loads(pyproject.read_text()).get("project", {}).get("dependencies", [])
    return {canonicalize_name(Requirement(d).name) for d in deps}


ROOT = _names(REPO / "pyproject.toml")
PROJECTS = sorted((REPO / "projects").glob("*/pyproject.toml"))


def test_there_are_projects_to_check():
    assert len(PROJECTS) > 10


@pytest.mark.parametrize("pyproject", PROJECTS, ids=lambda p: p.parent.name)
def test_project_dependencies_are_root_dependencies(pyproject):
    assert sorted(_names(pyproject) - ROOT) == []
