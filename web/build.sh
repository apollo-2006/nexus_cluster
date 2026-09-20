#!/usr/bin/env bash
# Assembles the demo site in web/dist: the page plus the unmodified Python sources,
# which Pyodide loads and runs in the browser. No compile step.
set -euo pipefail
cd "$(dirname "$0")"
rm -rf dist && mkdir -p dist/py/core
cp index.html app.js demo.css og.jpg dist/
cp sim.py dist/py/
cp ../core/__init__.py ../core/raft.py ../core/raft_rpc.py ../core/state_machine.py ../core/storage.py dist/py/core/
echo "built web/dist"
