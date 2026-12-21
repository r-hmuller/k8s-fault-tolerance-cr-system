#!/usr/bin/env bash
# Complete 8.84M MS MARCO Passage (intfloat/e5-large-v2 1024d, HNSW M=32, efC=64)
# campaign using the clean, decoupled v2 stack:
#   - Target app: 10.10.1.20:5000/faiss-http:v2 (no /verify, no canary; only /health, /status, /add_batch, /search)
#   - Recovery detector: RECOVERY_DETECTOR_MODE=k8s (K8sPodDetector via ServiceAccount RBAC)
#   - HTTP client: standalone client.py (batch ingestion + external POST /search SHA-256 verification)
#   - CR daemon: k8s-cr-daemon-lvl2 (opt/oci-streaming-go merged into main)
set -euo pipefail

LABEL="${1:-optb-v2-k8s}"
HNSW_M="${2:-32}"
HNSW_EFC="${3:-64}"
CKPT_INTERVAL="${4:-900}"

FAISS_DIRECT="http://10.10.1.31:30808"
INTERCEPTOR="http://10.10.1.10:30080"
BASE_IMAGE="10.10.1.20:5000/faiss-http:v2"
CKPT_IMAGE="10.10.1.20:5000/faiss-http:${LABEL}"
CLIENT="/tmp/client.py"
QUERIES="/tmp/queries_100.npy"
DEPLOY_YAML="/tmp/deploy_option2_full_k8s.yaml"

apply_faiss_pod() {
  local img="$1"
  cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: faiss-http
  namespace: default
  labels:
    app: faiss-http
spec:
  restartPolicy: Never
  containers:
  - name: faiss
    image: ${img}
    imagePullPolicy: Always
    ports:
    - containerPort: 8080
    env:
    - name: HNSW_M
      value: "${HNSW_M}"
    - name: HNSW_EFC
      value: "${HNSW_EFC}"
    - name: FAISS_THREADS
      value: "16"
    volumeMounts:
    - name: datasets
      mountPath: /data
      readOnly: true
  volumes:
  - name: datasets
    hostPath:
      path: /mnt/nvme/datasets
      type: Directory
EOF
}

cleanup_pods() {
  kubectl delete pod faiss-http interceptor-grpc --ignore-not-found=true --wait=true >/dev/null
}

# =========================================================================
# S1: No Failure Baseline
# =========================================================================
echo "========================================================================="
echo "=== [${LABEL} | s1 | v2 + client.py] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
cleanup_pods
T0=$(date +%s.%N)
apply_faiss_pod "${BASE_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
sleep 2
S1_CLIENT=$(python3 "${CLIENT}" --url "${FAISS_DIRECT}" --batches 1..89 --queries "${QUERIES}" --verify --timeout 300)
T1=$(date +%s.%N)
T_S1=$(python3 -c "print(round(${T1} - ${T0}, 2))")
jq -n --arg label "${LABEL}" --argjson wall "${T_S1}" --argjson client "${S1_CLIENT}" \
  '{label: $label, scenario: "s1_no_failure_v2", total_wall_sec: $wall, latency_sec: $client.latency_sec, verify: $client.verify}' \
  | tee "/tmp/res_${LABEL}_s1.json"
cleanup_pods

# =========================================================================
# S2: Failure at 50.89% (4.5M), Restart from Scratch (No C/R)
# =========================================================================
echo "========================================================================="
echo "=== [${LABEL} | s2 | v2 + client.py] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
T0=$(date +%s.%N)
apply_faiss_pod "${BASE_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
sleep 2
python3 "${CLIENT}" --url "${FAISS_DIRECT}" --batches 1..45 --timeout 300 >/dev/null
T_FAIL=$(date +%s.%N)
T_LOST=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
echo "=== [${LABEL}:s2] INJECTING HARD FAILURE at 50.89% (lost=${T_LOST}s) ==="
kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
sleep 2
apply_faiss_pod "${BASE_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
sleep 2
S2_CLIENT=$(python3 "${CLIENT}" --url "${FAISS_DIRECT}" --batches 1..89 --queries "${QUERIES}" --verify --timeout 300)
T1=$(date +%s.%N)
T_S2=$(python3 -c "print(round(${T1} - ${T0}, 2))")
T_REC=$(python3 -c "print(round(${T1} - ${T_FAIL}, 2))")
jq -n --arg label "${LABEL}" --argjson wall "${T_S2}" --argjson lost "${T_LOST}" --argjson rec "${T_REC}" --argjson client "${S2_CLIENT}" \
  '{label: $label, scenario: "s2_fail_50pct_no_cr_v2", total_wall_sec: $wall, time_before_failure_sec: $lost, recovery_to_completion_sec: $rec, latency_sec: $client.latency_sec, verify: $client.verify}' \
  | tee "/tmp/res_${LABEL}_s2.json"
cleanup_pods

# =========================================================================
# S4: Failure at 50.89% (4.5M), interceptor-grpc (k8s detector) + oci-streaming-go
# =========================================================================
echo "========================================================================="
echo "=== [${LABEL} | s4 | v2 + K8sPodDetector + client.py | CKPT=${CKPT_INTERVAL}s] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
T0=$(date +%s.%N)
sed "s/value: \"700\"/value: \"${CKPT_INTERVAL}\"/" "${DEPLOY_YAML}" | kubectl apply -f -
apply_faiss_pod "${BASE_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http pod/interceptor-grpc --timeout=120s
sleep 3

python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches 1..45 --timeout 300 >/dev/null
T_REACH_50=$(date +%s.%N)
WALL_50=$(python3 -c "print(round(${T_REACH_50} - ${T0}, 2))")
STATS_50=$(curl -fsS "${INTERCEPTOR}/_internal/stats")
WM_50=$(echo "${STATS_50}" | jq -r '.buffer.snapshot_watermark // 0')
PUB_READY_50="false"
if [ "${WM_50}" -gt 0 ] 2>/dev/null; then PUB_READY_50="true"; fi
echo "=== [${LABEL}:s4] Reached 50.89% at wall=${WALL_50}s | publish_ready_at_50pct=${PUB_READY_50} (wm=${WM_50}) ==="

T_WP0=$(date +%s.%N)
while true; do
  STATS=$(curl -fsS "${INTERCEPTOR}/_internal/stats")
  WM=$(echo "${STATS}" | jq -r '.buffer.snapshot_watermark // 0')
  DONE_SNAP=$(echo "${STATS}" | jq -r '.counters.snapshots_completed // 0')
  if [ "${DONE_SNAP}" -ge 1 ] 2>/dev/null && [ "${WM}" -gt 0 ] 2>/dev/null; then
    echo "=== [${LABEL}:s4] Snapshot confirmed (wm=${WM}): ${STATS} ==="
    break
  fi
  sleep 5
done
T_WP1=$(date +%s.%N)
EXTRA_WAIT=$(python3 -c "print(round(${T_WP1} - ${T_WP0}, 2))")

T_FAIL=$(date +%s.%N)
echo "=== [${LABEL}:s4] INJECTING HARD FAILURE at 50.89% (extra_wait=${EXTRA_WAIT}s) ==="
kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
sleep 2

T_R0=$(date +%s.%N)
apply_faiss_pod "${CKPT_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http --timeout=600s
T_R1=$(date +%s.%N)
T_RESTORE=$(python3 -c "print(round(${T_R1} - ${T_R0}, 2))")
echo "=== [${LABEL}:s4] Restored Pod Ready in ${T_RESTORE}s! Waiting for K8sPodDetector + replay to 4,500,000 ==="

for s in $(seq 1 180); do
  ST=$(curl -fsS --max-time 30 "${INTERCEPTOR}/status" 2>/dev/null || echo '{}')
  NT=$(echo "${ST}" | jq -r '.ntotal // 0' 2>/dev/null || echo 0)
  if [ $((s % 5)) -eq 1 ] || [ "${NT}" = "4500000" ]; then
    echo "  [wait replay ${s}] status=${ST}"
  fi
  if [ "${NT}" = "4500000" ]; then break; fi
  sleep 5
done
T_REP=$(date +%s.%N)
T_REPLAY=$(python3 -c "print(round(${T_REP} - ${T_R1}, 2))")

S4_CLIENT=$(python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches 46..89 --queries "${QUERIES}" --verify --timeout 300)
T_END=$(date +%s.%N)
T_TOTAL=$(python3 -c "print(round(${T_END} - ${T0}, 2))")
T_POST_FAIL=$(python3 -c "print(round(${T_END} - ${T_FAIL}, 2))")
T_REM=$(python3 -c "print(round(${T_END} - ${T_REP}, 2))")
FINAL_STATS=$(curl -fsS --max-time 30 "${INTERCEPTOR}/_internal/stats")

jq -n \
  --arg label "${LABEL}" \
  --argjson wall "${T_TOTAL}" \
  --argjson wall50 "${WALL_50}" \
  --arg pub50 "${PUB_READY_50}" \
  --argjson extraw "${EXTRA_WAIT}" \
  --argjson restore "${T_RESTORE}" \
  --argjson replay "${T_REPLAY}" \
  --argjson rem "${T_REM}" \
  --argjson postf "${T_POST_FAIL}" \
  --argjson client "${S4_CLIENT}" \
  --argjson stats "${FINAL_STATS}" \
  '{
    label: $label,
    scenario: "s4_fail_50pct_k8s_detector_oci_streaming_v2",
    recovery_detector: "k8s",
    total_wall_sec: $wall,
    wall_to_50pct_sec: $wall50,
    publish_ready_at_50pct: ($pub50 == "true"),
    extra_wait_for_publish_sec: $extraw,
    pull_and_restore_sec: $restore,
    k8s_detect_and_replay_sec: $replay,
    remaining_50_to_100_sec: $rem,
    post_failure_to_100pct_sec: $postf,
    latency_sec_post_fail: $client.latency_sec,
    verify: $client.verify,
    interceptor_counters: $stats.counters,
    interceptor_buffer: $stats.buffer
  }' | tee "/tmp/res_${LABEL}_s4.json"

echo "=== INTERCEPTOR K8S DETECTOR LOGS ==="
kubectl logs interceptor-grpc | grep -iE 'K8s|regression|replay|detector' | tail -n 20 || true
cleanup_pods
echo "=== V2_K8S_CAMPAIGN_ALL_DONE ==="
