#!/usr/bin/env bash
# Single-run FAISS v2 S4 @ 50.9% (batch 45/89) with I = 778 s and IMMEDIATE failure
# (0.0 s artificial wait for in-flight publish), closing the audit consistency item.
set -euo pipefail

LABEL="optb-v2-y778-50-imm"
CKPT_INTERVAL=778
FAIL_BATCH=45
HNSW_M=32
HNSW_EFC=64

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

echo "========================================================================="
echo "=== [${LABEL} | S4 @ 50.9% IMMEDIATE | I=${CKPT_INTERVAL}s] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
kubectl delete svc llama-server --ignore-not-found=true >/dev/null 2>&1 || true
kubectl delete pod faiss-http interceptor-grpc llama-server --force --grace-period=0 --ignore-not-found=true >/dev/null 2>&1 || true
sleep 3

T0=$(date +%s.%N)
sed "s/value: \"700\"/value: \"${CKPT_INTERVAL}\"/" "${DEPLOY_YAML}" | kubectl apply -f - >/dev/null
apply_faiss_pod "${BASE_IMAGE}"
kubectl wait --for=condition=Ready pod/faiss-http pod/interceptor-grpc --timeout=180s
sleep 3

python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches "1..${FAIL_BATCH}" --timeout 300 >/dev/null
T_FAIL=$(date +%s.%N)
WALL_TO_FAIL=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
STATS_PRE=$(curl -fsS "${INTERCEPTOR}/_internal/stats")
DONE_SNAP=$(echo "${STATS_PRE}" | jq -r '.counters.snapshots_completed // 0')
WM_PRE=$(echo "${STATS_PRE}" | jq -r '.buffer.snapshot_watermark // 0')
echo "=== [${LABEL}] IMMEDIATE HARD FAILURE at batch ${FAIL_BATCH}/89 (wall=${WALL_TO_FAIL}s | snapshots_completed=${DONE_SNAP} | wm=${WM_PRE}) ==="
echo "=== [${LABEL}] Pre-fail stats: ${STATS_PRE} ==="

kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
sleep 2

USED_CKPT="false"
if [ "${DONE_SNAP}" -ge 1 ] 2>/dev/null && [ "${WM_PRE}" -gt 0 ] 2>/dev/null; then
  USED_CKPT="true"
  apply_faiss_pod "${CKPT_IMAGE}"
else
  apply_faiss_pod "${BASE_IMAGE}"
fi
kubectl wait --for=condition=Ready pod/faiss-http --timeout=900s
T_RESTORED=$(date +%s.%N)
PULL_RESTORE=$(python3 -c "print(round(${T_RESTORED} - ${T_FAIL}, 2))")

# Wait for K8sPodDetector regression & replay to finish
for i in $(seq 1 600); do
  ST=$(curl -fsS "${INTERCEPTOR}/_internal/stats" || echo "{}")
  REG=$(echo "${ST}" | jq -r '.counters.state_regressions // 0')
  PEND=$(echo "${ST}" | jq -r '.buffer.pending // 0')
  NTOT=$(curl -fsS "http://10.10.1.31:30808/status" 2>/dev/null | jq -r '.ntotal // 0' || echo 0)
  if [ "${REG}" -ge 1 ] 2>/dev/null && [ "${PEND}" -eq 0 ] 2>/dev/null && [ "${NTOT}" -ge $((FAIL_BATCH * 100000)) ] 2>/dev/null; then
    echo "=== [${LABEL}] Replay complete (ntotal=${NTOT}): ${ST} ==="
    break
  fi
  sleep 3
done
T_REPLAYED=$(date +%s.%N)
DETECT_REPLAY=$(python3 -c "print(round(${T_REPLAYED} - ${T_RESTORED}, 2))")

REM_START=$((FAIL_BATCH + 1))
S4_CLIENT=$(python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches "${REM_START}..89" --queries "${QUERIES}" --verify --timeout 300)
T1=$(date +%s.%N)
WALL_TOT=$(python3 -c "print(round(${T1} - ${T0}, 2))")
REM_SEC=$(python3 -c "print(round(${T1} - ${T_REPLAYED}, 2))")
POST_FAIL=$(python3 -c "print(round(${T1} - ${T_FAIL}, 2))")
STATS_END=$(curl -fsS "${INTERCEPTOR}/_internal/stats")

jq -n \
  --arg label "${LABEL}" \
  --argjson fb "${FAIL_BATCH}" \
  --argjson interval "${CKPT_INTERVAL}" \
  --argjson used_ckpt "${USED_CKPT}" \
  --argjson wall "${WALL_TOT}" \
  --argjson to_fail "${WALL_TO_FAIL}" \
  --argjson pr "${PULL_RESTORE}" \
  --argjson dr "${DETECT_REPLAY}" \
  --argjson rem "${REM_SEC}" \
  --argjson post "${POST_FAIL}" \
  --argjson client "${S4_CLIENT}" \
  --argjson pre "${STATS_PRE}" \
  --argjson end "${STATS_END}" \
  '{
    label: $label,
    fail_point: "50pct_immediate",
    fail_batch: $fb,
    ckpt_interval_sec: $interval,
    scenario: "s4_fail_50pct_immediate_k8s_v2_778s",
    recovery_detector: "k8s",
    used_checkpoint_on_restore: $used_ckpt,
    extra_wait_for_publish_sec: 0.0,
    total_wall_sec: $wall,
    wall_to_fail_sec: $to_fail,
    pull_and_restore_sec: $pr,
    k8s_detect_and_replay_sec: $dr,
    remaining_to_100_sec: $rem,
    post_failure_to_100pct_sec: $post,
    latency_sec_post_fail: $client.latency_sec,
    verify: $client.verify,
    interceptor_stats_pre_fail: $pre,
    interceptor_counters: $end.counters,
    interceptor_buffer: $end.buffer
  }' | tee "/tmp/res_${LABEL}.json"

kubectl delete pod faiss-http interceptor-grpc --ignore-not-found=true --wait=true >/dev/null
echo "=== [${LABEL}] COMPLETED $(date -u +%FT%TZ) ==="
