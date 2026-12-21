#!/usr/bin/env bash
# Unified S1 (No-Failure), S2 (Failure 50% No-CR), S4 (Failure 50% with interceptor-grpc + oci-streaming-go)
# Usage: bash run_heavy_s1_s2_s4.sh <scenario: s1|s2|s4> <label> <hnsw_m> <hnsw_efc> [ckpt_interval_sec]
set -euo pipefail

SCENARIO="$1"
LABEL="$2"
HNSW_M="$3"
HNSW_EFC="$4"
CKPT_INTERVAL="${5:-700}"

FAISS_DIRECT="http://10.10.1.31:30808"
INTERCEPTOR="http://10.10.1.10:30080"
CKPT_IMAGE="10.10.1.20:5000/faiss-http:${LABEL}"
TOTAL_VECS=8841823
BATCH_SIZE=100000
FAIL_AFTER_BATCH=45   # 4,500,000 vectors = 50.89%

echo "========================================================================="
echo "=== [${LABEL} | ${SCENARIO} | HNSW M=${HNSW_M} efC=${HNSW_EFC}] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="

kubectl delete pod faiss-http interceptor-grpc --ignore-not-found=true --wait=true

apply_faiss_pod() {
  local img="$1"
  cat <<EOF | kubectl apply -f -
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

apply_interceptor_pod() {
  cat <<EOF | kubectl apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: interceptor-grpc
  namespace: default
  labels:
    app: interceptor-grpc
spec:
  nodeSelector:
    node-role.kubernetes.io/control-plane: ""
  tolerations:
  - key: node-role.kubernetes.io/control-plane
    operator: Exists
    effect: NoSchedule
  containers:
  - name: interceptor
    image: 10.10.1.20:5000/interceptor-grpc:v1
    imagePullPolicy: Always
    ports:
    - containerPort: 8080
    - containerPort: 50051
    env:
    - name: APPLICATION_URL
      value: "http://10.10.1.31:30808"
    - name: INTERCEPTOR_PORT
      value: "8080"
    - name: GRPC_URL
      value: ":50051"
    - name: DAEMON_GRPC_URL
      value: "10.10.1.31:50051"
    - name: NAMESPACE
      value: "default"
    - name: SERVICE_NAME
      value: "faiss-http"
    - name: REGISTRY_NAME
      value: "10.10.1.20:5000"
    - name: HEARTBEAT_ENABLED
      value: "true"
    - name: HEARTBEAT_PATH
      value: "/health"
    - name: CHECKPOINT_ENABLED
      value: "true"
    - name: CHECKPOINT_INTERVAL
      value: "${CKPT_INTERVAL}"
    - name: SNAPSHOT_DRAIN_TIMEOUT
      value: "30"
    - name: SNAPSHOT_TIMEOUT
      value: "1200"
    - name: REQUEST_TIMEOUT
      value: "180"
EOF
}

send_batch() {
  local base_url="$1"
  local idx="$2"
  local start="$3"
  local count="$4"
  local t_b0 t_b1 dt resp ntotal rss wall
  t_b0=$(date +%s.%N)
  resp=$(curl -fsS --max-time 240 -X POST "${base_url}/add_batch" \
    -H "Content-Type: application/json" \
    -d "{\"start\": ${start}, \"count\": ${count}}")
  t_b1=$(date +%s.%N)
  dt=$(python3 -c "print(round(${t_b1} - ${t_b0}, 2))")
  ntotal=$(echo "${resp}" | jq -r '.ntotal')
  rss=$(echo "${resp}" | jq -r '.rss_mb')
  wall=$(python3 -c "print(round(${t_b1} - ${T0}, 2))")
  if [ $((idx % 10)) -eq 0 ] || [ "${idx}" -eq 1 ] || [ "${idx}" -eq "${FAIL_AFTER_BATCH}" ] || [ "${ntotal}" -eq "${TOTAL_VECS}" ] || python3 -c "exit(0 if float('${dt}') > 40.0 else 1)"; then
    echo "  [${LABEL}:${SCENARIO}] batch ${idx}/89 | wall=${wall}s | req_dt=${dt}s | ntotal=${ntotal} | rss=${rss} MiB"
  fi
}

if [ "${SCENARIO}" = "s1" ]; then
  T0=$(date +%s.%N)
  apply_faiss_pod "10.10.1.20:5000/faiss-http:v1"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
  sleep 2
  for b in $(seq 1 88); do
    send_batch "${FAISS_DIRECT}" "${b}" $(((b - 1) * BATCH_SIZE)) "${BATCH_SIZE}"
  done
  send_batch "${FAISS_DIRECT}" 89 8800000 41823
  T_END=$(date +%s.%N)
  T_TOTAL=$(python3 -c "print(round(${T_END} - ${T0}, 2))")
  VERIFY=$(curl -fsS --max-time 60 "${FAISS_DIRECT}/verify")
  jq -n --arg label "${LABEL}" --argjson wall "${T_TOTAL}" --argjson verify "${VERIFY}" \
    '{label: $label, scenario: "s1_no_failure", total_wall_sec: $wall, verify: $verify}' | tee "/tmp/res_${LABEL}_s1.json"
  kubectl delete pod faiss-http --wait=true

elif [ "${SCENARIO}" = "s2" ]; then
  T0=$(date +%s.%N)
  apply_faiss_pod "10.10.1.20:5000/faiss-http:v1"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
  sleep 2
  for b in $(seq 1 "${FAIL_AFTER_BATCH}"); do
    send_batch "${FAISS_DIRECT}" "${b}" $(((b - 1) * BATCH_SIZE)) "${BATCH_SIZE}"
  done
  T_FAIL=$(date +%s.%N)
  T_LOST=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
  echo "=== [${LABEL}:s2] INJECTING HARD FAILURE at 50.89% (wall=${T_LOST}s) ==="
  kubectl delete pod faiss-http --grace-period=0 --force >/dev/null 2>&1 || true
  sleep 2
  apply_faiss_pod "10.10.1.20:5000/faiss-http:v1"
  kubectl wait --for=condition=Ready pod/faiss-http --timeout=120s
  sleep 2
  for b in $(seq 1 88); do
    send_batch "${FAISS_DIRECT}" "${b}" $(((b - 1) * BATCH_SIZE)) "${BATCH_SIZE}"
  done
  send_batch "${FAISS_DIRECT}" 89 8800000 41823
  T_END=$(date +%s.%N)
  T_TOTAL=$(python3 -c "print(round(${T_END} - ${T0}, 2))")
  T_REC=$(python3 -c "print(round(${T_END} - ${T_FAIL}, 2))")
  VERIFY=$(curl -fsS --max-time 60 "${FAISS_DIRECT}/verify")
  jq -n --arg label "${LABEL}" --argjson wall "${T_TOTAL}" --argjson lost "${T_LOST}" --argjson rec "${T_REC}" --argjson verify "${VERIFY}" \
    '{label: $label, scenario: "s2_fail_50pct_no_cr", total_wall_sec: $wall, time_before_failure_sec: $lost, recovery_to_completion_sec: $rec, verify: $verify}' | tee "/tmp/res_${LABEL}_s2.json"
  kubectl delete pod faiss-http --wait=true

elif [ "${SCENARIO}" = "s4" ]; then
  T0=$(date +%s.%N)
  apply_interceptor_pod
  apply_faiss_pod "10.10.1.20:5000/faiss-http:v1"
  kubectl wait --for=condition=Ready pod/faiss-http pod/interceptor-grpc --timeout=120s
  sleep 3
  for b in $(seq 1 "${FAIL_AFTER_BATCH}"); do
    send_batch "${INTERCEPTOR}" "${b}" $(((b - 1) * BATCH_SIZE)) "${BATCH_SIZE}"
  done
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
  echo "=== [${LABEL}:s4] Restored Pod Ready in ${T_RESTORE}s! Waiting for canary + replay to 4,500,000 ==="

  for s in $(seq 1 180); do
    ST=$(curl -fsS --max-time 30 "${INTERCEPTOR}/status" 2>/dev/null || echo '{}')
    NT=$(echo "${ST}" | jq -r '.ntotal // 0')
    if [ $((s % 5)) -eq 1 ] || [ "${NT}" = "4500000" ]; then
      echo "  [wait replay ${s}] status=${ST}"
    fi
    if [ "${NT}" = "4500000" ]; then break; fi
    sleep 5
  done
  T_REP=$(date +%s.%N)
  T_REPLAY=$(python3 -c "print(round(${T_REP} - ${T_R1}, 2))")

  for b in $(seq 46 88); do
    send_batch "${INTERCEPTOR}" "${b}" $(((b - 1) * BATCH_SIZE)) "${BATCH_SIZE}"
  done
  send_batch "${INTERCEPTOR}" 89 8800000 41823

  T_END=$(date +%s.%N)
  T_TOTAL=$(python3 -c "print(round(${T_END} - ${T0}, 2))")
  T_POST_FAIL=$(python3 -c "print(round(${T_END} - ${T_FAIL}, 2))")
  T_REM=$(python3 -c "print(round(${T_END} - ${T_REP}, 2))")
  VERIFY=$(curl -fsS --max-time 60 "${INTERCEPTOR}/verify")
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
    --argjson verify "${VERIFY}" \
    --argjson stats "${FINAL_STATS}" \
    '{
      label: $label,
      scenario: "s4_fail_50pct_interceptor_oci_streaming",
      total_wall_sec: $wall,
      wall_to_50pct_sec: $wall50,
      publish_ready_at_50pct: ($pub50 == "true"),
      extra_wait_for_publish_sec: $extraw,
      pull_and_restore_sec: $restore,
      canary_and_replay_sec: $replay,
      remaining_50_to_100_sec: $rem,
      post_failure_to_100pct_sec: $postf,
      verify: $verify,
      interceptor_counters: $stats.counters,
      interceptor_buffer: $stats.buffer
    }' | tee "/tmp/res_${LABEL}_s4.json"

  kubectl delete pod faiss-http interceptor-grpc --wait=true
fi
