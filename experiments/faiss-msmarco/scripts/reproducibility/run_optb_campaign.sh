#!/usr/bin/env bash
set -euo pipefail
bash /tmp/run_heavy_s1_s2_s4.sh s1 optb-e5large 32 64
bash /tmp/run_heavy_s1_s2_s4.sh s2 optb-e5large 32 64
bash /tmp/run_heavy_s1_s2_s4.sh s4 optb-e5large 32 64 700
echo '=== OPTB_CAMPAIGN_ALL_DONE ==='
