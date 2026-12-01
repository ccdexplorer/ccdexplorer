"""Every documentation link a chart page can show leads to a page that exists.

Found on a pass over the chart docs links: Daily limits pointed at the Fee
stabilization page while its own page sat unlinked, and two hand-written
templates pointed at docs.ccdexplorer.io/services/end_of_day/..., which has not
existed for some time and answers 404.
"""

import re
from pathlib import Path

import pytest

from ccdexplorer.charts import registry

ROOT = Path(__file__).resolve().parents[4]
DOCS = ROOT / "docs"
TEMPLATES = ROOT / "projects" / "ccdexplorer_site" / "templates"


def _page(docs_path: str) -> Path:
    """docs_path is a site url (charts/holders/); the source is charts/holders.md."""
    return DOCS / (docs_path.strip("/") + ".md")


@pytest.mark.parametrize("spec", registry.ALL_SPECS, ids=lambda s: s.slug)
def test_a_chart_links_to_a_page_that_exists(spec):
    assert spec.docs_path, f"{spec.slug} has no documentation link"
    assert _page(spec.docs_path).is_file(), spec.docs_path


def test_every_chart_page_is_linked_from_a_chart():
    linked = {_page(s.docs_path).name for s in registry.ALL_SPECS if s.docs_path}
    pages = {p.name for p in (DOCS / "charts").glob("*.md")}

    assert pages - linked == set()


def test_every_chart_page_is_in_the_navigation():
    nav = (ROOT / "mkdocs.yml").read_text()

    for page in (DOCS / "charts").glob("*.md"):
        assert f"charts/{page.name}" in nav, page.name


def test_links_written_into_templates_lead_to_pages_that_exist():
    wrote = []
    for template in TEMPLATES.rglob("*.html"):
        for path in re.findall(r"set docs = '([^']+)'", template.read_text()):
            wrote.append((template.name, path))

    for name, path in wrote:
        assert _page(path).is_file(), f"{name}: {path}"


def test_every_chart_page_says_how_the_numbers_are_made():
    """A link that leads to a page which only names the source is not enough.

    Each page has an Aggregation section -- what grouping by week or month
    does to the numbers -- and, where something is computed rather than read
    off a field, a Calculation section.
    """
    for page in (DOCS / "charts").glob("*.md"):
        assert "\n## Aggregation" in page.read_text(), page.name
