#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
mkdir -p artifacts

python3 -m py_compile block_io_tag_validator/*.py tests/*.py run_acceptance.py validate.py
python3 -m unittest discover -s tests -p 'test_*.py' -v
python3 run_acceptance.py --seeds 7,42,101,20261210 --output artifacts/acceptance-summary.json --strict
python3 -m block_io_tag_validator demo > artifacts/demo-output.txt

printf 'checks passed; report=%s\n' artifacts/acceptance-summary.json
