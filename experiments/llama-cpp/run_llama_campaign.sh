#!/usr/bin/env bash
# Complete 12-turn Long-Context Multi-Turn LLM Campaign (Qwen2.5-14B-Instruct Q8_0, 16k ctx)
# Scenarios (all using I = 749 s from Young's formula M = 1h, C = 77.85 s, zero artificial wait):
#   1. S1: No failure, No C/R (baseline)
#   2. S2: No failure, With C/R (failure-free overhead)
#   3. S3 & S4 @ 83.3% (fail after Turn 10)
#   4. S3 & S4 @ 58.3% (fail after Turn 7)
#   5. S3 & S4 @ 33.3% (fail after Turn 4)
set -euo pipefail

CKPT_INTERVAL="${1:-749}"
TOTAL_TURNS=12
DIRECT_URL="http://10.10.1.31:30808"
INTERCEPTOR_URL="http://10.10.1.10:30080"
BASE_IMAGE="ghcr.io/ggml-org/llama.cpp:server"
CKPT_IMAGE="10.10.1.20:5000/llama-server:llama-q8-y749"
DEPLOY_YAML="/tmp/llama_exp/deploy_llama_k8s.yaml"
CLIENT="/tmp/llama_exp/llama_client.py"
OUT_DIR="/tmp/llama_results"
mkdir -p "${OUT_DIR}"

cleanup_all() {
  kubectl delete pod llama-server interceptor-grpc llama-smoke llama-smoke-restored --force --grace-period=0 --ignore-not-found=true >/dev/null 2>&1 || true
  kubectl delete svc llama-smoke-svc --ignore-not-found=true >/dev/null 2>&1 || true
  sleep 3
}

apply_llama_pod() {
  local img="$1"
  local is_ckpt="${2:-false}"
  if [ "${is_ckpt}" = "true" ]; then
    cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: llama-server
  namespace: default
  labels:
    app: llama-server
spec:
  nodeName: worker1.hmuller-331861.scalablesmr-pg0.utah.cloudlab.us
  restartPolicy: Never
  containers:
  - name: llama-server
    image: ${img}
    imagePullPolicy: Always
    ports:
    - containerPort: 8080
    volumeMounts:
    - name: models
      mountPath: /models
      readOnly: true
  volumes:
  - name: models
    hostPath:
      path: /mnt/nvme/models
      type: Directory
EOF
  else
    cat <<EOF | kubectl apply -f - >/dev/null
apiVersion: v1
kind: Pod
metadata:
  name: llama-server
  namespace: default
  labels:
    app: llama-server
spec:
  nodeName: worker1.hmuller-331861.scalablesmr-pg0.utah.cloudlab.us
  restartPolicy: Never
  containers:
  - name: llama-server
    image: ${img}
    imagePullPolicy: IfNotPresent
    args:
      - "-m"
      - "/models/Qwen2.5-14B-Instruct-Q8_0.gguf"
      - "--host"
      - "0.0.0.0"
      - "--port"
      - "8080"
      - "--ctx-size"
      - "16384"
      - "--threads"
      - "16"
      - "--parallel"
      - "1"
      - "--load-mode"
      - "none"
    ports:
    - containerPort: 8080
    volumeMounts:
    - name: models
      mountPath: /models
      readOnly: true
  volumes:
  - name: models
    hostPath:
      path: /mnt/nvme/models
      type: Directory
EOF
  fi
}

wait_llama_health() {
  local max_sec="${1:-900}"
  local elapsed=0
  while [ "${elapsed}" -lt "${max_sec}" ]; do
    local code
    code=$(curl -s -H "Connection: close" -o /dev/null -w "%{http_code}" "${DIRECT_URL}/health" 2>/dev/null || echo "000")
    if [ "${code}" = "200" ]; then
      return 0
    fi
    sleep 2
    elapsed=$((elapsed + 2))
  done
  echo "ERROR: llama-server health timeout after ${max_sec}s" >&2
  kubectl describe pod llama-server | tail -n 20 >&2
  return 1
}

wait_interceptor_replay() {
  local max_sec="${1:-1800}"
  local elapsed=0
  while [ "${elapsed}" -lt "${max_sec}" ]; do
    local st
    st=$(curl -fsS "${INTERCEPTOR_URL}/_internal/stats" 2>/dev/null || echo "{}")
    local reg
    reg=$(echo "${st}" | jq -r '.counters.state_regressions // 0')
    local pend
    pend=$(echo "${st}" | jq -r '.buffer.pending // 0')
    if [ "${reg}" -ge 1 ] 2>/dev/null && [ "${pend}" -eq 0 ] 2>/dev/null; then
      echo "  [replay] K8sPodDetector regression handled: ${st}"
      return 0
    fi
    sleep 3
    elapsed=$((elapsed + 3))
  done
  echo "WARN: replay wait reached ${max_sec}s" >&2
  return 0
}

# =========================================================================
# 1. S1: No Failure, No C/R (Baseline)
# =========================================================================
echo "========================================================================="
echo "=== [llama | S1 | No Failure, No C/R] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
cleanup_all
kubectl apply -f "${DEPLOY_YAML}" >/dev/null
kubectl delete pod interceptor-grpc --force --grace-period=0 --ignore-not-found=true >/dev/null 2>&1 || true
rm -f /tmp/llama_state_s1.json
T0=$(date +%s.%N)
apply_llama_pod "${BASE_IMAGE}" false
wait_llama_health 300
S1_OUT=$(python3 "${CLIENT}" --url "${DIRECT_URL}" --start-turn 1 --end-turn "${TOTAL_TURNS}" --state-file /tmp/llama_state_s1.json)
T1=$(date +%s.%N)
WALL_S1=$(python3 -c "print(round(${T1} - ${T0}, 2))")
jq -n --argjson wall "${WALL_S1}" --argjson client "${S1_OUT}" \
  '{scenario: "llama_s1_no_failure_no_cr", model: "Qwen2.5-14B-Instruct-Q8_0", ctx_size: 16384, total_wall_sec: $wall, client: $client}' \
  | tee "${OUT_DIR}/res_llama_s1.json"
cleanup_all

# =========================================================================
# 2. S2: No Failure, With C/R (Failure-Free Overhead, I = 749 s)
# =========================================================================
echo "========================================================================="
echo "=== [llama | S2 | No Failure, With C/R I=${CKPT_INTERVAL}s] Start $(date -u +%FT%TZ) ==="
echo "========================================================================="
rm -f /tmp/llama_state_s2.json
T0=$(date +%s.%N)
sed "s/value: \"749\"/value: \"${CKPT_INTERVAL}\"/" "${DEPLOY_YAML}" | kubectl apply -f - >/dev/null
apply_llama_pod "${BASE_IMAGE}" false
kubectl wait --for=condition=Ready pod/interceptor-grpc --timeout=120s
wait_llama_health 300
sleep 3
S2_OUT=$(python3 "${CLIENT}" --url "${INTERCEPTOR_URL}" --start-turn 1 --end-turn "${TOTAL_TURNS}" --state-file /tmp/llama_state_s2.json)
T1=$(date +%s.%N)
WALL_S2=$(python3 -c "print(round(${T1} - ${T0}, 2))")
STATS_S2=$(curl -fsS "${INTERCEPTOR_URL}/_internal/stats" || echo "{}")
jq -n --argjson wall "${WALL_S2}" --argjson interval "${CKPT_INTERVAL}" --argjson client "${S2_OUT}" --argjson stats "${STATS_S2}" \
  '{scenario: "llama_s2_no_failure_with_cr", model: "Qwen2.5-14B-Instruct-Q8_0", ctx_size: 16384, ckpt_interval_sec: $interval, total_wall_sec: $wall, client: $client, interceptor_stats: $stats}' \
  | tee "${OUT_DIR}/res_llama_s2.json"
cleanup_all

# =========================================================================
# Helper for S3 (Failure, No C/R) and S4 (Failure, With C/R) at a given fail_turn
# =========================================================================
run_fail_pair() {
  local tag="$1"
  local fail_turn="$2"
  local next_turn=$((fail_turn + 1))

  # --- S3: Failure, No C/R ---
  echo "========================================================================="
  echo "=== [llama | S3 @ ${tag} (after Turn ${fail_turn}) | No C/R] Start $(date -u +%FT%TZ) ==="
  echo "========================================================================="
  cleanup_all
  kubectl apply -f "${DEPLOY_YAML}" >/dev/null
  kubectl delete pod interceptor-grpc --force --grace-period=0 --ignore-not-found=true >/dev/null 2>&1 || true
  local stfile="/tmp/llama_state_s3_${tag}.json"
  rm -f "${stfile}"
  T0=$(date +%s.%N)
  apply_llama_pod "${BASE_IMAGE}" false
  wait_llama_health 300
  python3 "${CLIENT}" --url "${DIRECT_URL}" --start-turn 1 --end-turn "${fail_turn}" --state-file "${stfile}" >/dev/null
  T_FAIL=$(date +%s.%N)
  WALL_TO_FAIL=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
  echo "=== [S3 @ ${tag}] INJECTING HARD FAILURE after Turn ${fail_turn} (wall=${WALL_TO_FAIL}s) ==="
  kubectl delete pod llama-server --force --grace-period=0 >/dev/null 2>&1 || true
  sleep 2
  apply_llama_pod "${BASE_IMAGE}" false
  wait_llama_health 300
  T_READY=$(date +%s.%N)
  RESTART_SEC=$(python3 -c "print(round(${T_READY} - ${T_FAIL}, 2))")
  S3_OUT=$(python3 "${CLIENT}" --url "${DIRECT_URL}" --start-turn "${next_turn}" --end-turn "${TOTAL_TURNS}" --state-file "${stfile}")
  T1=$(date +%s.%N)
  WALL_S3=$(python3 -c "print(round(${T1} - ${T0}, 2))")
  POST_FAIL_S3=$(python3 -c "print(round(${T1} - ${T_FAIL}, 2))")
  jq -n --arg tag "${tag}" --argjson ft "${fail_turn}" --argjson wall "${WALL_S3}" \
    --argjson to_fail "${WALL_TO_FAIL}" --argjson restart "${RESTART_SEC}" --argjson post "${POST_FAIL_S3}" \
    --argjson client "${S3_OUT}" \
    '{scenario: ("llama_s3_fail_" + $tag + "_no_cr"), fail_point: $tag, fail_turn: $ft, model: "Qwen2.5-14B-Instruct-Q8_0", ctx_size: 16384, total_wall_sec: $wall, wall_to_fail_sec: $to_fail, pod_restart_sec: $restart, post_failure_to_100pct_sec: $post, client: $client}' \
    | tee "${OUT_DIR}/res_llama_s3_${tag}.json"
  cleanup_all

  # --- S4: Failure, With C/R (I = 749 s, zero artificial wait) ---
  echo "========================================================================="
  echo "=== [llama | S4 @ ${tag} (after Turn ${fail_turn}) | With C/R I=${CKPT_INTERVAL}s] Start $(date -u +%FT%TZ) ==="
  echo "========================================================================="
  local stfile4="/tmp/llama_state_s4_${tag}.json"
  rm -f "${stfile4}"
  T0=$(date +%s.%N)
  sed "s/value: \"749\"/value: \"${CKPT_INTERVAL}\"/" "${DEPLOY_YAML}" | kubectl apply -f - >/dev/null
  apply_llama_pod "${BASE_IMAGE}" false
  kubectl wait --for=condition=Ready pod/interceptor-grpc --timeout=120s
  wait_llama_health 300
  sleep 3
  python3 "${CLIENT}" --url "${INTERCEPTOR_URL}" --start-turn 1 --end-turn "${fail_turn}" --state-file "${stfile4}" >/dev/null
  T_FAIL=$(date +%s.%N)
  WALL_TO_FAIL=$(python3 -c "print(round(${T_FAIL} - ${T0}, 2))")
  STATS_PRE=$(curl -fsS "${INTERCEPTOR_URL}/_internal/stats" || echo "{}")
  DONE_SNAP=$(echo "${STATS_PRE}" | jq -r '.counters.snapshots_completed // 0')
  WM_PRE=$(echo "${STATS_PRE}" | jq -r '.buffer.snapshot_watermark // 0')
  echo "=== [S4 @ ${tag}] INJECTING HARD FAILURE after Turn ${fail_turn} (wall=${WALL_TO_FAIL}s | snapshots_completed=${DONE_SNAP} | wm=${WM_PRE}) ==="
  kubectl delete pod llama-server --force --grace-period=0 >/dev/null 2>&1 || true
  sleep 2
  USED_CKPT="false"
  if [ "${DONE_SNAP}" -ge 1 ] 2>/dev/null && [ "${WM_PRE}" -gt 0 ] 2>/dev/null; then
    USED_CKPT="true"
    apply_llama_pod "${CKPT_IMAGE}" true
  else
    apply_llama_pod "${BASE_IMAGE}" false
  fi
  wait_llama_health 900
  T_RESTORED=$(date +%s.%N)
  PULL_RESTORE_SEC=$(python3 -c "print(round(${T_RESTORED} - ${T_FAIL}, 2))")
  wait_interceptor_replay 1800
  T_REPLAYED=$(date +%s.%N)
  DETECT_REPLAY_SEC=$(python3 -c "print(round(${T_REPLAYED} - ${T_RESTORED}, 2))")
  S4_OUT=$(python3 "${CLIENT}" --url "${INTERCEPTOR_URL}" --start-turn "${next_turn}" --end-turn "${TOTAL_TURNS}" --state-file "${stfile4}")
  T1=$(date +%s.%N)
  WALL_S4=$(python3 -c "print(round(${T1} - ${T0}, 2))")
  POST_FAIL_S4=$(python3 -c "print(round(${T1} - ${T_FAIL}, 2))")
  STATS_END=$(curl -fsS "${INTERCEPTOR_URL}/_internal/stats" || echo "{}")
  jq -n --arg tag "${tag}" --argjson ft "${fail_turn}" --argjson interval "${CKPT_INTERVAL}" \
    --argjson used_ckpt "${USED_CKPT}" --argjson wall "${WALL_S4}" --argjson to_fail "${WALL_TO_FAIL}" \
    --argjson pr "${PULL_RESTORE_SEC}" --argjson dr "${DETECT_REPLAY_SEC}" --argjson post "${POST_FAIL_S4}" \
    --argjson client "${S4_OUT}" --argjson stats_pre "${STATS_PRE}" --argjson stats_end "${STATS_END}" \
    '{scenario: ("llama_s4_fail_" + $tag + "_with_cr"), fail_point: $tag, fail_turn: $ft, ckpt_interval_sec: $interval, used_checkpoint_on_restore: $used_ckpt, model: "Qwen2.5-14B-Instruct-Q8_0", ctx_size: 16384, total_wall_sec: $wall, wall_to_fail_sec: $to_fail, pull_and_restore_sec: $pr, k8s_detect_and_replay_sec: $dr, post_failure_to_100pct_sec: $post, client: $client, interceptor_stats_pre_fail: $stats_pre, interceptor_stats_end: $stats_end}' \
    | tee "${OUT_DIR}/res_llama_s4_${tag}.json"
  cleanup_all
}

run_fail_pair "83pct" 10
run_fail_pair "58pct" 7
run_fail_pair "33pct" 4

echo "========================================================================="
echo "=== ALL LLAMA.CPP CAMPAIGN SCENARIOS COMPLETED $(date -u +%FT%TZ) ==="
echo "========================================================================="
ls -lh "${OUT_DIR}"
