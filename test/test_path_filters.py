"""A change to the root lock rebuilds every image.

The images install `uv export` of the root project, so the root
pyproject.toml and uv.lock decide what every image contains. The build's path
filters listed only each project's own bricks, so on 2026-12-26 a lock change
that moved starlette 0.48 -> 1.11 rebuilt the site and api (their own
pyproject.toml changed too) and left the other eighteen images on 0.48.
"""

import importlib.util
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

#: Files outside any project that decide what every image is.
ROOT_INPUTS = ("pyproject.toml", "uv.lock", "scripts/generate_path_filters.py")


def _filters() -> dict[str, list[str]]:
    spec = importlib.util.spec_from_file_location(
        "generate_path_filters", REPO / "scripts" / "generate_path_filters.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.generate_filters(REPO)


def test_every_project_has_a_filter():
    projects = {p.name for p in (REPO / "projects").iterdir() if (p / "pyproject.toml").exists()}

    assert set(_filters()) == projects


def test_every_project_rebuilds_when_the_root_lock_changes():
    missing = {
        name: [f for f in ROOT_INPUTS if f not in paths]
        for name, paths in _filters().items()
    }

    assert {name: m for name, m in missing.items() if m} == {}


def test_the_build_runs_when_any_of_those_change():
    workflow = (REPO / ".github" / "workflows" / "build-projects.yml").read_text()

    assert [f for f in ROOT_INPUTS if f"- '{f}'" not in workflow] == []
