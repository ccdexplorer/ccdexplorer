"""The project page shows what the project is, not only its name and url."""

from pathlib import Path

import jinja2

TEMPLATES = Path(__file__).parents[4] / "projects" / "ccdexplorer_site" / "templates"


def _render(project):
    env = jinja2.Environment(loader=jinja2.FileSystemLoader(TEMPLATES), autoescape=True)
    template = env.from_string(
        (TEMPLATES / "projects" / "project_overview.html")
        .read_text()
        .replace('{% extends "base/base.html" %}', "")
        .replace("{% include 'base/search_bar_non_home_inclusion.html' %}", "")
    )
    return template.render(project=project, mainnet_accounts=[], mainnet_contracts=[])


PROJECT = {
    "display_name": "Fizzl",
    "url": "https://fizzl.eu/concordium",
    "description": "Fizzl runs an x402 facilitator on Concordium mainnet.",
}


def test_the_description_is_shown():
    assert PROJECT["description"] in _render(PROJECT)


def test_an_empty_description_leaves_no_empty_paragraph():
    """Most projects in projects.json have description ""."""
    html = _render(dict(PROJECT, description=""))

    assert "<p></p>" not in html.replace(" ", "")


def test_the_description_is_escaped():
    html = _render(dict(PROJECT, description="<script>x</script>"))

    assert "<script>" not in html
