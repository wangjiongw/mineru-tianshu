#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec "${PYTHON_BIN:-/data/miniconda3/envs/mineru/bin/python}" "$SCRIPT_DIR/batch_parse_pdfs.py" "$@"
