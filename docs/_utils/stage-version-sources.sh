#!/bin/bash
# Runs in the extracted version's repository before Sphinx reads its sources.
set -e
# Old release snapshots retain their original build behavior.
if [ -f docs/_utils/record-source-paths.py ]; then
    python3 docs/_utils/record-source-paths.py . docs/source docs/source/.source-paths.json
fi
find . -mindepth 2 -name README.md -execdir mv '{}' index.md ';'
find . -mindepth 2 -name README.rst -execdir mv '{}' index.rst ';'
