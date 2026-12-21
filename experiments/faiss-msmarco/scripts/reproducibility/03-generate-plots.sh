#!/usr/bin/env bash
# Regenerate all 4 publication-quality figures (PNG 300 DPI + PDF) into ../figures/
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENV_DIR="${SCRIPT_DIR}/.plot-venv"

if [[ ! -d "${VENV_DIR}" ]]; then
  python3 -m venv "${VENV_DIR}"
  "${VENV_DIR}/bin/pip" install --quiet --upgrade pip
  "${VENV_DIR}/bin/pip" install --quiet matplotlib numpy
fi

export MPLCONFIGDIR="${SCRIPT_DIR}/.mplconfig"
mkdir -p "${MPLCONFIGDIR}"
"${VENV_DIR}/bin/python" "${SCRIPT_DIR}/generate_plots.py"
"${VENV_DIR}/bin/python" "${SCRIPT_DIR}/generate_single_plots.py"
ls -lh "${SCRIPT_DIR}/../figures/" "${SCRIPT_DIR}/../figures/single/" 2>/dev/null || true
