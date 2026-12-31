#!/usr/bin/env python3
"""Record repository paths before preparing Sphinx's renamed document sources."""

import argparse
import json
import os
from pathlib import Path

def source_paths(repo, source):
    repo = repo.resolve()
    paths = {}
    renamed = set()
    for directory, _, filenames in os.walk(source, followlinks=True):
        for filename in filenames:
            path = Path(directory) / filename
            if path.suffix not in (".md", ".rst"):
                continue
            if not path.is_file():
                continue
            staged = path.relative_to(source)
            # The staging commands rename README to index. If both files exist,
            # the README replaces the index, so retain that file's provenance.
            is_readme = path.stem == "README"
            if is_readme:
                staged = staged.with_name("index" + path.suffix)
            staged = staged.as_posix()
            if staged in renamed:
                continue
            paths[staged] = path.resolve(strict=True).relative_to(repo).as_posix()
            if is_readme:
                renamed.add(staged)
    return paths


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repo", type=Path)
    parser.add_argument("source", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.write_text(json.dumps(source_paths(args.repo, args.source), sort_keys=True),
                           encoding="utf-8")


if __name__ == "__main__":
    main()
