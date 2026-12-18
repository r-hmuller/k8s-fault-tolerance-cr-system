#!/usr/bin/env python3
"""Targeted mutation test runner for interceptor-grpc and k8s-cr-daemon.

Applies one semantic mutation at a time, runs the corresponding Go unit test
package, verifies that the test suite fails (mutant killed), and restores the
original file unconditionally.
"""

from __future__ import annotations

import dataclasses
import pathlib
import subprocess
import sys


REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent


@dataclasses.dataclass(frozen=True)
class Mutant:
    id: str
    rel_path: str
    target: str
    replacement: str
    module_dir: str
    go_pkg: str
    go_run: str = ""


MUTANTS: list[Mutant] = [
    Mutant(
        id="M01_dump_frozen_advances_watermark_early",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\tReleaseFreezeGate()\n\t\tlog.Info().\n\t\t\tUint64(\"generation\", req.SnapshotGeneration).",
        replacement="\t\tconfig.UpdateRequestsToSnapshoted(req.LatestRequest)\n\t\tReleaseFreezeGate()\n\t\tlog.Info().\n\t\t\tUint64(\"generation\", req.SnapshotGeneration).",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M02_dump_frozen_releases_publish_lock_early",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\tMetrics.LastFreezeDurationMs.Store(req.FreezeDurationMs)\n\t\tReleaseFreezeGate()",
        replacement="\t\tMetrics.LastFreezeDurationMs.Store(req.FreezeDurationMs)\n\t\tReleaseSnapshotCycle()",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M03_dump_frozen_runs_canary_after_unblocking_traffic",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\trunCanaryHookOnce()\n\t\tMetrics.SnapshotsFrozen.Add(1)\n\t\tMetrics.LastFreezeDurationMs.Store(req.FreezeDurationMs)\n\t\tReleaseFreezeGate()",
        replacement="\t\tMetrics.SnapshotsFrozen.Add(1)\n\t\tMetrics.LastFreezeDurationMs.Store(req.FreezeDurationMs)\n\t\tReleaseFreezeGate()\n\t\trunCanaryHookOnce()",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M04_dump_frozen_failed_leaks_publish_lock",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\tMetrics.SnapshotsFailed.Add(1)\n\t\tReleaseSnapshotCycle()\n\t\tlog.Warn().\n\t\t\tStr(\"status\", req.Status).",
        replacement="\t\tMetrics.SnapshotsFailed.Add(1)\n\t\tReleaseFreezeGate()\n\t\tlog.Warn().\n\t\t\tStr(\"status\", req.Status).",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M05_stale_generation_check_disabled",
        rel_path="interceptor-grpc/crController/crController.go",
        target="func isStaleGeneration(gen uint64) bool {\n\tif gen == 0 {\n\t\treturn false\n\t}\n\tactive := activeSnapshotGen.Load()\n\treturn active != 0 && gen != active\n}",
        replacement="func isStaleGeneration(gen uint64) bool {\n\treturn false\n}",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M06_reply_ignores_image_digest",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\tif replySnapshot.ImageDigest != \"\" {\n\t\t\tlatestSnapshotDigest.Store(replySnapshot.ImageDigest)\n\t\t}",
        replacement="\t\t_ = replySnapshot.ImageDigest",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
    Mutant(
        id="M07_snapshotter_omits_generation_in_create",
        rel_path="interceptor-grpc/snapshotter/snapshotter.go",
        target="\t\tLatestRequest:      config.GetLatestRequestNumber(),\n\t\tSnapshotGeneration: gen,",
        replacement="\t\tLatestRequest:      config.GetLatestRequestNumber(),\n\t\tSnapshotGeneration: 0,",
        module_dir="interceptor-grpc",
        go_pkg="./snapshotter",
    ),
    Mutant(
        id="M08_freeze_safety_net_releases_publish_lock",
        rel_path="interceptor-grpc/snapshotter/snapshotter.go",
        target="\t\t\t\tMsg(\"DumpFrozen() not received in time, releasing traffic gate\")\n\t\t\tcrController.ReleaseFreezeGate()",
        replacement="\t\t\t\tMsg(\"DumpFrozen() not received in time, releasing traffic gate\")\n\t\t\treleaseSnapshotLocks()",
        module_dir="interceptor-grpc",
        go_pkg="./snapshotter",
    ),
    Mutant(
        id="M09_safety_net_drops_generation_guard",
        rel_path="interceptor-grpc/snapshotter/snapshotter.go",
        target="\t\tif crController.IsDoingSnapshot.Load() && snapshotGeneration.Load() == gen {",
        replacement="\t\tif crController.IsDoingSnapshot.Load() {",
        module_dir="interceptor-grpc",
        go_pkg="./snapshotter",
    ),
    Mutant(
        id="M10_create_failure_leaks_snapshot_locks",
        rel_path="interceptor-grpc/snapshotter/snapshotter.go",
        target="\tif err != nil {\n\t\tlog.Err(err).Msg(\"Failed to send snapshot request\")\n\t\treleaseSnapshotLocks()\n\t\treturn\n\t}",
        replacement="\tif err != nil {\n\t\tlog.Err(err).Msg(\"Failed to send snapshot request\")\n\t\treturn\n\t}",
        module_dir="interceptor-grpc",
        go_pkg="./snapshotter",
    ),
    Mutant(
        id="M11_daemon_sends_dump_frozen_after_publish",
        rel_path="k8s-cr-daemon/snapshot/snapshotter.go",
        target="\tif ops.shouldSendReply() {\n\t\tops.sendDumpFrozen(ctx, snapshotRequest, \"frozen\", freezeDurationMs)\n\t}\n\n\tvar artifactSizeBytes int64\n\tif ops.statFileSize != nil {\n\t\tartifactSizeBytes = ops.statFileSize(snapshotFilePath)\n\t}\n\n\tpublishStart := time.Now()\n\tdigest, err := ops.publishOCI(ctx, snapshotFilePath, kubeletSnapshot)",
        replacement="\tvar artifactSizeBytes int64\n\tif ops.statFileSize != nil {\n\t\tartifactSizeBytes = ops.statFileSize(snapshotFilePath)\n\t}\n\n\tpublishStart := time.Now()\n\tdigest, err := ops.publishOCI(ctx, snapshotFilePath, kubeletSnapshot)\n\tif ops.shouldSendReply() {\n\t\tops.sendDumpFrozen(ctx, snapshotRequest, \"frozen\", freezeDurationMs)\n\t}",
        module_dir="k8s-cr-daemon",
        go_pkg="./snapshot",
    ),
    Mutant(
        id="M12_daemon_disables_concurrent_pod_guard",
        rel_path="k8s-cr-daemon/snapshot/snapshotter.go",
        target="\tif _, exists := inFlightPods[key]; exists {\n\t\treturn false\n\t}",
        replacement="\tif _, exists := inFlightPods[key]; exists && false {\n\t\treturn false\n\t}",
        module_dir="k8s-cr-daemon",
        go_pkg="./snapshot",
    ),
    Mutant(
        id="M13_daemon_leaks_tar_on_publish_failure",
        rel_path="k8s-cr-daemon/snapshot/snapshotter.go",
        target="\t\tops.removeFile(snapshotFilePath)\n\t\tif ops.shouldSendReply() {\n\t\t\tops.sendCompleteReply(ctx, snapshotRequest, \"failed\", \"\", artifactSizeBytes, publishDurationMs)\n\t\t}",
        replacement="\t\tif ops.shouldSendReply() {\n\t\t\tops.sendCompleteReply(ctx, snapshotRequest, \"failed\", \"\", artifactSizeBytes, publishDurationMs)\n\t\t}",
        module_dir="k8s-cr-daemon",
        go_pkg="./snapshot",
    ),
    Mutant(
        id="M14_k8s_omits_rootfs_image_ref",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\t\t\tif imageID != \"\" {\n\t\t\t\tcfg[\"rootfsImageRef\"] = imageID\n\t\t\t}",
        replacement="\t\t\t_ = imageID",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M15_k8s_ignores_repo_tags_preference",
        rel_path="k8s-cr-daemon/k8s/image_resolve.go",
        target="\t\tif len(info.Status.RepoTags) > 0 {\n\t\t\treturn info.Status.ID\n\t\t}",
        replacement="\t\treturn info.Status.ID",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M16_daemon_main_drops_generation",
        rel_path="k8s-cr-daemon/main.go",
        target="\t\tLatestRequest:      in.LatestRequest,\n\t\tSnapshotGeneration: in.SnapshotGeneration,",
        replacement="\t\tLatestRequest:      in.LatestRequest,\n\t\tSnapshotGeneration: 0,",
        module_dir="k8s-cr-daemon",
        go_pkg=".",
    ),
    Mutant(
        id="M17_k8s_ignores_named_container_selection",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\tfor _, c := range pod.Spec.Containers {\n\t\tif c.Name == target {\n\t\t\treturn c, nil\n\t\t}\n\t}",
        replacement="\treturn pod.Spec.Containers[0], nil\n\tfor _, c := range pod.Spec.Containers {\n\t\tif c.Name == target {\n\t\t\treturn c, nil\n\t\t}\n\t}",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M18_k8s_select_pod_ignores_running_preference",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\t\tif pod.Status.Phase == v1.PodRunning && pod.DeletionTimestamp == nil {\n\t\t\treturn *pod, true\n\t\t}",
        replacement="\t\treturn *pod, true",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M19_k8s_clientset_rebuilt_every_call",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\tif cachedClientset != nil {\n\t\treturn cachedClientset, cachedRestConfig, nil\n\t}",
        replacement="\tif false && cachedClientset != nil {\n\t\treturn cachedClientset, cachedRestConfig, nil\n\t}",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M20_k8s_hardcodes_kv_test_restore_tag",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\trestoreTag := config.GetBaseRestoreTag(snapshotRequest.ServiceName)",
        replacement="\trestoreTag := \"localhost/kv-test-base:restore\"",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M21_k8s_hardcodes_registry_namespace",
        rel_path="k8s-cr-daemon/k8s/api.go",
        target="\treturn fmt.Sprintf(\"%s/%s:%s\", server, serviceName, tag)",
        replacement="\treturn fmt.Sprintf(\"%s/rodrigohmuller/%s:%s\", server, serviceName, tag)",
        module_dir="k8s-cr-daemon",
        go_pkg="./k8s",
    ),
    Mutant(
        id="M22_k8s_detector_ignores_container_id_change",
        rel_path="interceptor-grpc/heartbeat/detector.go",
        target="\tchanged := id.PodUID != d.baseline.PodUID ||\n\t\tid.ContainerID != d.baseline.ContainerID ||\n\t\tid.RestartCount > d.baseline.RestartCount",
        replacement="\tchanged := id.PodUID != d.baseline.PodUID ||\n\t\tid.RestartCount > d.baseline.RestartCount",
        module_dir="interceptor-grpc",
        go_pkg="./heartbeat",
        go_run="TestK8sPodDetector|TestParseTargetPodIdentity|TestRunDetectorCheck|TestCanaryDetector|TestHealthState",
    ),
    Mutant(
        id="M23_k8s_detector_treats_not_ready_as_clean",
        rel_path="interceptor-grpc/heartbeat/detector.go",
        target="\tif !found || !id.Ready {\n\t\treturn VerdictUnknown, nil\n\t}",
        replacement="\tif !found || !id.Ready {\n\t\treturn VerdictClean, nil\n\t}",
        module_dir="interceptor-grpc",
        go_pkg="./heartbeat",
        go_run="TestK8sPodDetector|TestParseTargetPodIdentity|TestRunDetectorCheck|TestCanaryDetector|TestHealthState",
    ),
    Mutant(
        id="M24_detector_clears_verdict_before_replay",
        rel_path="interceptor-grpc/heartbeat/heartBeatMonitor.go",
        target="\tif verdict == VerdictRegression {\n\t\tstateRegressionRecovery()\n\t}\n\tif crController.CanaryVerdictPending.Swap(false) {",
        replacement="\tif crController.CanaryVerdictPending.Swap(false) {\n\t\tlog.Warn().Str(\"detector\", detector.Name()).Msg(\"Recovery detector verdict delivered: gate may reopen\")\n\t}\n\tif verdict == VerdictRegression {\n\t\tstateRegressionRecovery()\n\t}\n\tif false {",
        module_dir="interceptor-grpc",
        go_pkg="./heartbeat",
        go_run="TestK8sPodDetector|TestParseTargetPodIdentity|TestRunDetectorCheck|TestCanaryDetector|TestHealthState",
    ),
    Mutant(
        id="M25_health_reopens_gate_while_verdict_pending",
        rel_path="interceptor-grpc/heartbeat/heartBeatMonitor.go",
        target="\tif h.succeeded > 5 && !crController.CanaryVerdictPending.Load() {",
        replacement="\tif h.succeeded > 5 {",
        module_dir="interceptor-grpc",
        go_pkg="./heartbeat",
        go_run="TestK8sPodDetector|TestParseTargetPodIdentity|TestRunDetectorCheck|TestCanaryDetector|TestHealthState",
    ),
    Mutant(
        id="M26_proxy_appends_stray_question_mark",
        rel_path="interceptor-grpc/interceptor/interceptor.go",
        target="\tif query == \"\" {\n\t\treturn base + path\n\t}",
        replacement="\tif false && query == \"\" {\n\t\treturn base + path\n\t}",
        module_dir="interceptor-grpc",
        go_pkg="./interceptor",
        go_run="TestBuildUpstreamURL|TestWriteResult|TestPriorityQueue|TestCollectStats",
    ),
    Mutant(
        id="M27_proxy_drops_response_headers",
        rel_path="interceptor-grpc/interceptor/interceptor.go",
        target="\tfor name, values := range res.Header {\n\t\tif isHopByHopHeader(name) {\n\t\t\tcontinue\n\t\t}\n\t\tfor _, v := range values {\n\t\t\tdst.Add(name, v)\n\t\t}\n\t}",
        replacement="\t_ = dst",
        module_dir="interceptor-grpc",
        go_pkg="./interceptor",
        go_run="TestBuildUpstreamURL|TestWriteResult|TestPriorityQueue|TestCollectStats",
    ),
    Mutant(
        id="M28_queue_serves_live_before_replay",
        rel_path="interceptor-grpc/interceptor/requestQueue.go",
        target="\tif len(replayQueue) > 0 {\n\t\treq := replayQueue[0]\n\t\treplayQueue = replayQueue[1:]\n\t\tupdateQueueLengthLocked()\n\t\treturn req, nil\n\t}\n\tif len(liveQueue) > 0 {\n\t\treq := liveQueue[0]\n\t\tliveQueue = liveQueue[1:]\n\t\tupdateQueueLengthLocked()\n\t\treturn req, nil\n\t}",
        replacement="\tif len(liveQueue) > 0 {\n\t\treq := liveQueue[0]\n\t\tliveQueue = liveQueue[1:]\n\t\tupdateQueueLengthLocked()\n\t\treturn req, nil\n\t}\n\tif len(replayQueue) > 0 {\n\t\treq := replayQueue[0]\n\t\treplayQueue = replayQueue[1:]\n\t\tupdateQueueLengthLocked()\n\t\treturn req, nil\n\t}",
        module_dir="interceptor-grpc",
        go_pkg="./interceptor",
        go_run="TestBuildUpstreamURL|TestWriteResult|TestPriorityQueue|TestCollectStats",
    ),
    Mutant(
        id="M29_snapshotter_skips_drain_connections",
        rel_path="interceptor-grpc/snapshotter/snapshotter.go",
        target="\tcrController.DrainConnections()",
        replacement="\t// omitted DrainConnections",
        module_dir="interceptor-grpc",
        go_pkg="./snapshotter",
    ),
    Mutant(
        id="M30_gate_try_acquire_ignores_closed",
        rel_path="interceptor-grpc/gate/gate.go",
        target="\tif b.isClosed != nil && b.isClosed() {\n\t\treturn false\n\t}",
        replacement="\tif false && b.isClosed != nil && b.isClosed() {\n\t\treturn false\n\t}",
        module_dir="interceptor-grpc",
        go_pkg="./gate",
    ),
    Mutant(
        id="M31_daemon_drops_artifact_size_in_reply",
        rel_path="k8s-cr-daemon/snapshot/snapshotter.go",
        target="\t\tops.sendCompleteReply(ctx, snapshotRequest, \"completed\", digest, artifactSizeBytes, publishDurationMs)",
        replacement="\t\tops.sendCompleteReply(ctx, snapshotRequest, \"completed\", digest, 0, publishDurationMs)",
        module_dir="k8s-cr-daemon",
        go_pkg="./snapshot",
    ),
    Mutant(
        id="M32_crcontroller_ignores_artifact_metrics",
        rel_path="interceptor-grpc/crController/crController.go",
        target="\t\tif replySnapshot.ArtifactSizeBytes > 0 {\n\t\t\tMetrics.LastArtifactSizeBytes.Store(replySnapshot.ArtifactSizeBytes)\n\t\t}",
        replacement="\t\t_ = replySnapshot.ArtifactSizeBytes",
        module_dir="interceptor-grpc",
        go_pkg="./crController",
    ),
]


def run_go_test(module_dir: str, go_pkg: str, go_run: str = "") -> subprocess.CompletedProcess[str]:
    cmd = ["go", "test", "-count=1"]
    if go_run:
        cmd.extend(["-run", go_run])
    cmd.append(go_pkg)
    return subprocess.run(
        cmd,
        cwd=REPO_ROOT / module_dir,
        capture_output=True,
        text=True,
    )


def first_failed_test(output: str) -> str:
    for line in output.splitlines():
        if line.startswith("--- FAIL:"):
            return line.removeprefix("--- FAIL:").strip()
    return "build/test error"


def main() -> int:
    killed = 0
    survived: list[str] = []
    errors: list[str] = []

    print(f"Running {len(MUTANTS)} targeted mutants...\n")

    for m in MUTANTS:
        path = REPO_ROOT / m.rel_path
        original = path.read_text(encoding="utf-8")
        occurrences = original.count(m.target)
        if occurrences != 1:
            msg = f"ERROR   {m.id}: target matched {occurrences} times in {m.rel_path}"
            print(msg)
            errors.append(msg)
            continue

        mutated = original.replace(m.target, m.replacement, 1)
        try:
            path.write_text(mutated, encoding="utf-8")
            proc = run_go_test(m.module_dir, m.go_pkg, m.go_run)
        finally:
            path.write_text(original, encoding="utf-8")

        if proc.returncode != 0:
            killed += 1
            killer = first_failed_test(proc.stdout + "\n" + proc.stderr)
            print(f"KILLED  {m.id:48s} ({killer})")
        else:
            survived.append(m.id)
            print(f"SURVIVE {m.id}")

    print(f"\nSummary: {killed}/{len(MUTANTS)} killed, {len(survived)} survived, {len(errors)} errors.")
    return 0 if (killed == len(MUTANTS) and not survived and not errors) else 1


if __name__ == "__main__":
    sys.exit(main())
