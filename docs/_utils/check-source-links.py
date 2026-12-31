#!/usr/bin/env python3
"""Check rendered links to representative tracked documentation sources."""

import argparse
from html.parser import HTMLParser
from pathlib import Path


class SourceLinks(HTMLParser):
    def __init__(self):
        super().__init__()
        self.edit_links = []
        self.view_links = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and "/edit/scylla-4.x/" in attrs.get("href", ""):
            self.edit_links.append(attrs["href"])
        if attrs.get("data-view-source-url"):
            self.view_links.append(attrs["data-view-source-url"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("html_dir", type=Path)
    args = parser.parse_args()
    cases = {
        "index.html": "README.md",
        "manual/index.html": "manual/README.md",
        "manual/core/configuration/reference/index.html":
            "manual/core/configuration/reference/README.rst",
        "faq/index.html": "faq/README.md",
        "upgrade_guide/index.html": "upgrade_guide/README.md",
        "contents/index.html": "docs/source/contents.rst",
    }
    for html, source in cases.items():
        path = args.html_dir / html
        links = SourceLinks()
        links.feed(path.read_text(encoding="utf-8"))
        repo = "https://github.com/scylladb/java-driver"
        expected_edit = f"{repo}/edit/scylla-4.x/{source}"
        expected_view = f"{repo}/blob/scylla-4.x/{source}"
        if links.edit_links != [expected_edit] or links.view_links != [expected_view]:
            raise AssertionError(f"{html}: unexpected edit/view links: "
                                 f"{links.edit_links}, {links.view_links}")
    print(f"Verified edit and view-source links for {len(cases)} documentation pages.")


if __name__ == "__main__":
    main()
