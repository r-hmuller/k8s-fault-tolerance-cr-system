#!/usr/bin/env bash
set -euo pipefail
bash /tmp/run_heavy_s1_s2_s4.sh s1 opta-lvl2 32 64
bash /tmp/run_heavy_s1_s2_s4.sh s2 opta-lvl2 32 64
bash /tmp/run_heavy_s1_s2_s4.sh s4 opta-lvl2 32 64 500
echo '=== OPTA_CAMPAIGN_ALL_DONE ==='
