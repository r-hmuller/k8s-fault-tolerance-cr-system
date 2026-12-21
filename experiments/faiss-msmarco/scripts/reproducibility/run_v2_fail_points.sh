#!/usr/bin/env bash
# Failure-point sweep (80% = batch 71/89 and 30% = batch 27/89) on the clean v2 stack:
#   faiss-http:v2 + RECOVERY_DETECTOR_MODE=k8s + client.py + k8s-cr-daemon (main, ?timeout=300)
# Usage: bash run_v2_fail_points.sh
set -euo pipefail

LABEL="optb-v2-f30-80"
HNSW_M="32"
HNSW_EFC="64"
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

run_s2() {
  local pct_tag="$1"
  local fail_batch="$2"
  echo "========================================================================="
  echo "=== [${LABEL} | ${pct_tag} | s2 (fail at batch ${fail_batch}/89)] Start $(date -u +%FT%TZ) ==="
  echo "========================================================================="
  cleanup_pods
  T0=$(date +%s.%N)
  apply_faiss_pod "${BASE_IMAGE}"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
  sleep 2
  python3 "${CLIENT}" --url "${FAISS_DIRECT}" --batches "1..${fail_batch}" --timeout 300 >/dev/null
  T_FAIL=$(date +%s.%N)
  T_LOST=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
  echo "=== [${LABEL}:${pct_tag}:s2] INJECTING HARD FAILURE at batch ${fail_batch}/89 (lost=${T_LOST}s) ==="
  kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
  sleep 2
  apply_faiss_pod "${BASE_IMAGE}"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
  sleep 2
  S2_CLIENT=$(python3 "${CLIENT}" --url "${FAISS_DIRECT}" --batches 1..89 --queries "${QUERIES}" --verify --timeout 300)
  T1=$(date +%s.%N)
  T_S2=$(python3 -c "print(round(${T1} - ${T0}, 2))")
  T_REC=$(python3 -c "print(round(${T1} - ${T_FAIL}, 2))")
  jq -n --arg label "${LABEL}" --arg pct "${pct_tag}" --argjson fb "${fail_batch}" \
    --argjson wall "${T_S2}" --argjson lost "${T_LOST}" --argjson rec "${T_REC}" --argjson client "${S2_CLIENT}" \
    '{label: $label, fail_point: $pct, fail_batch: $fb, scenario: ("s2_fail_" + $pct + "_no_cr_v2"), total_wall_sec: $wall, time_before_failure_sec: $lost, recovery_to_completion_sec: $rec, latency_sec: $client.latency_sec, verify: $client.verify}' \
    | tee "/tmp/res_${LABEL}_${pct_tag}_s2.json"
  cleanup_pods
}

run_s3() {
  local pct_tag="$1"
  local fail_batch="$2"
  local ckpt_interval="$3"
  local target_ntotal=$((fail_batch * 100000))
  local next_batch=$((fail_batch + 1))

  echo "========================================================================="
  echo "=== [${LABEL} | ${pct_tag} | s3 (fail at batch ${fail_batch}/89, CKPT=${ckpt_interval}s)] Start $(date -u +%FT%TZ) ==="
  echo "========================================================================="
  cleanup_pods
  T0=$(date +%s.%N)
  sed "s/value: \"700\"/value: \"${ckpt_interval}\"/" "${DEPLOY_YAML}" | kubectl apply -f -
  apply_faiss_pod "${BASE_IMAGE}"
  kubectl wait --for=condition=Ready pod/faiss-http pod/interceptor-grpc --timeout=120s
  sleep 3

  python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches "1..${fail_batch}" --timeout 300 >/dev/null
  T_REACH=$(date +%s.%N)
  WALL_FAIL=$(python3 -c "print(round(${T_REACH} - ${T0}, 2))")
  STATS_FAIL=$(curl -fsS "${INTERCEPTOR}/_internal/stats")
  WM_FAIL=$(echo "${STATS_FAIL}" | jq -r '.buffer.snapshot_watermark // 0')
  PUB_READY="false"
  if [ "${WM_FAIL}" -gt 0 ] 2>/dev/null; then PUB_READY="true"; fi
  echo "=== [${LABEL}:${pct_tag}:s3] Reached batch ${fail_batch}/89 at wall=${WALL_FAIL}s | publish_ready=${PUB_READY} (wm=${WM_FAIL}) ==="

  T_WP0=$(date +%s.%N)
  while true; do
    STATS=$(curl -fsS "${INTERCEPTOR}/_internal/stats")
    WM=$(echo "${STATS}" | jq -r '.buffer.snapshot_watermark // 0')
    DONE_SNAP=$(echo "${STATS}" | jq -r '.counters.snapshots_completed // 0')
    if [ "${DONE_SNAP}" -ge 1 ] 2>/dev/null && [ "${WM}" -gt 0 ] 2>/dev/null; then
      echo "=== [${LABEL}:${pct_tag}:s3] Snapshot confirmed (wm=${WM}): ${STATS} ==="
      break
    fi
    sleep 5
  done
  T_WP1=$(date +%s.%N)
  EXTRA_WAIT=$(python3 -c "print(round(${T_WP1} - ${T_WP0}, 2))")

  T_FAIL=$(date +%s.%N)
  echo "=== [${LABEL}:${pct_tag}:s3] INJECTING HARD FAILURE at batch ${fail_batch}/89 (extra_wait=${EXTRA_WAIT}s) ==="
  kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
  sleep 2

  T_R0=$(date +%s.%N)
  apply_faiss_pod "${CKPT_IMAGE}"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=600s
  T_R1=$(date +%s.%N)
  T_RESTORE=$(python3 -c "print(round(${T_R1} - ${T_R0}, 2))")
  echo "=== [${LABEL}:${pct_tag}:s3] Restored Pod Ready in ${T_RESTORE}s! Waiting for K8sPodDetector + replay to ${target_ntotal} ==="

  for s in $(seq 1 240); do
    ST=$(curl -fsS --max-time 30 "${INTERCEPTOR}/status" 2>/dev/null || echo '{}')
    NT=$(echo "${ST}" | jq -r '.ntotal // 0' 2>/dev/null || echo 0)
    if [ $((s % 5)) -eq 1 ] || [ "${NT}" = "${target_ntotal}" ]; then
      echo "  [wait replay ${s}] status=${ST}"
    fi
    if [ "${NT}" = "${target_ntotal}" ]; then break; fi
    sleep 5
  done
  T_REP=$(date +%s.%N)
  T_REPLAY=$(python3 -c "print(round(${T_REP} - ${T_R1}, 2))")

  S3_CLIENT=$(python3 "${CLIENT}" --url "${INTERCEPTOR}" --batches "${next_batch}..89" --queries "${QUERIES}" --verify --timeout 300)
  T_END=$(date +%s.%N)
  T_TOTAL=$(python3 -c "print(round(${T_END} - ${T0}, 2))")
  T_POST_FAIL=$(python3 -c "print(round(${T_END} - ${T_FAIL}, 2))")
  T_REM=$(python3 -c "print(round(${T_END} - ${T_REP}, 2))")
  FINAL_STATS=$(curl -fsS --max-time 30 "${INTERCEPTOR}/_internal/stats")

  jq -n \
    --arg label "${LABEL}" --arg pct "${pct_tag}" --argjson fb "${fail_batch}" --argjson ci "${ckpt_interval}" \
    --argjson wall "${T_TOTAL}" --argjson wallf "${WALL_FAIL}" --arg pub "${PUB_READY}" \
    --argjson extraw "${EXTRA_WAIT}" --argjson restore "${T_RESTORE}" --argjson replay "${T_REPLAY}" \
    --argjson rem "${T_REM}" --argjson postf "${T_POST_FAIL}" \
    --argjson client "${S3_CLIENT}" --argjson stats "${FINAL_STATS}" \
    '{
      label: $label,
      fail_point: $pct,
      fail_batch: $fb,
      ckpt_interval_sec: $ci,
      scenario: ("s3_fail_" + $pct + "_k8s_v2"),
      recovery_detector: "k8s",
      total_wall_sec: $wall,
      wall_to_fail_sec: $wallf,
      publish_ready_at_fail: ($pub == "true"),
      extra_wait_for_publish_sec: $extraw,
      pull_and_restore_sec: $restore,
      k8s_detect_and_replay_sec: $replay,
      remaining_to_100_sec: $rem,
      post_failure_to_100pct_sec: $postf,
      latency_sec_post_fail: $client.latency_sec,
      verify: $client.verify,
      interceptor_counters: $stats.counters,
      interceptor_buffer: $stats.buffer
    }' | tee "/tmp/res_${LABEL}_${pct_tag}_s3.json"

  kubectl logs interceptor-grpc | grep -iE 'K8s|regression|replay|detector' | tail -n 15 || true
  cleanup_pods
}

# 1) 80% failure point (batch 71/89 = 7,100,000 vectors = 80.30%), CKPT=778s (Young 1h midpoint)
run_s2 "80pct" 71
run_s3 "80pct" 71 778

# 2) 30% failure point (batch 27/89 = 2,700,000 vectors = 30.54%), CKPT=380s (Daly 1h early regime)
run_s2 "30pct" 27
run_s3 "30pct" 27 380

echo "=== FAIL_POINTS_80_30_ALL_DONE ==="
