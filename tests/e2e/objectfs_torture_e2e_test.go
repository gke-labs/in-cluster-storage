/*
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package e2e

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const stepDeadline = 60 * time.Second

type outageWindow struct {
	start time.Time
	end   time.Time
}

type outageTracker struct {
	mu                sync.RWMutex
	inOutage          bool
	outageStart       time.Time
	outageEnd         time.Time
	recoveryWindowEnd time.Time
	completedWindows  []outageWindow
	eioDuringOutage   int
	unexpectedErrors  []string
}

func (ot *outageTracker) StartOutage() {
	ot.startOutageAt(time.Now())
}

func (ot *outageTracker) startOutageAt(now time.Time) {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	ot.inOutage = true
	ot.outageStart = now
}

func (ot *outageTracker) EndOutage(recoveryBound time.Duration) {
	ot.endOutageAt(time.Now(), recoveryBound)
}

func (ot *outageTracker) endOutageAt(now time.Time, recoveryBound time.Duration) {
	ot.mu.Lock()
	defer ot.mu.Unlock()
	if ot.inOutage {
		ot.completedWindows = append(ot.completedWindows, outageWindow{
			start: ot.outageStart,
			end:   now,
		})
	}
	ot.inOutage = false
	ot.outageEnd = now
	ot.recoveryWindowEnd = now.Add(recoveryBound)
}

// DowntimeSince returns the total injected downtime between since and now,
// counting both completed outage windows and any currently open outage window
// clipped to [since, now].
func (ot *outageTracker) DowntimeSince(since, now time.Time) time.Duration {
	if ot == nil || !now.After(since) {
		return 0
	}
	ot.mu.RLock()
	defer ot.mu.RUnlock()

	var total time.Duration
	for _, window := range ot.completedWindows {
		total += overlapDuration(window.start, window.end, since, now)
	}
	if ot.inOutage {
		total += overlapDuration(ot.outageStart, now, since, now)
	}
	return total
}

func overlapDuration(windowStart, windowEnd, rangeStart, rangeEnd time.Time) time.Duration {
	start := windowStart
	if start.Before(rangeStart) {
		start = rangeStart
	}
	end := windowEnd
	if end.After(rangeEnd) {
		end = rangeEnd
	}
	if !end.After(start) {
		return 0
	}
	return end.Sub(start)
}

// isStepHung reports whether a workload step started at stepStart has run for
// more than baseDeadline plus any injected downtime that overlapped
// [stepStart, now].
func isStepHung(tracker *outageTracker, stepStart, now time.Time, baseDeadline time.Duration) (hung bool, elapsed, allowedDowntime time.Duration) {
	elapsed = now.Sub(stepStart)
	allowedDowntime = tracker.DowntimeSince(stepStart, now)
	return elapsed > baseDeadline+allowedDowntime, elapsed, allowedDowntime
}

func (ot *outageTracker) IsInOutageWindow() bool {
	ot.mu.RLock()
	defer ot.mu.RUnlock()
	now := time.Now()
	if ot.inOutage {
		return true
	}
	if !ot.outageEnd.IsZero() && now.Before(ot.recoveryWindowEnd) {
		return true
	}
	return false
}

// RecordResult classifies a workload step error against the current outage
// window. Only EIO during an outage window (plus recovery bound) is tolerated;
// any other error is recorded as unexpected and returned for logging.
func (ot *outageTracker) RecordResult(stepName, out string, err error) string {
	return ot.recordResultAt(time.Now(), stepName, out, err)
}

func (ot *outageTracker) recordResultAt(now time.Time, stepName, out string, err error) string {
	if err == nil {
		return ""
	}
	isEIO := strings.Contains(err.Error(), "Input/output error") ||
		strings.Contains(out, "Input/output error") ||
		strings.Contains(err.Error(), "I/O error") ||
		strings.Contains(out, "I/O error") ||
		strings.Contains(err.Error(), "exit status 5") ||
		strings.Contains(out, "EIO")

	ot.mu.Lock()
	defer ot.mu.Unlock()
	inWindow := ot.inOutage || (!ot.outageEnd.IsZero() && now.Before(ot.recoveryWindowEnd))
	if inWindow && isEIO {
		ot.eioDuringOutage++
		return ""
	}
	detail := fmt.Sprintf("%s at %s (in_outage=%t): %v (out: %s)", stepName, now.Format(time.RFC3339), inWindow, err, strings.TrimSpace(out))
	ot.unexpectedErrors = append(ot.unexpectedErrors, detail)
	return detail
}

func runInPodWithDeadline(ctx context.Context, h *Harness, pod, stepName string, timeout time.Duration, tracker *outageTracker, cmd ...string) (string, error) {
	stepStart := time.Now()
	stepCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	done := make(chan struct{})
	watcherDone := make(chan struct{})
	var hung bool
	var hungElapsed time.Duration
	var hungDowntime time.Duration

	go func() {
		defer close(watcherDone)
		timer := time.NewTimer(timeout)
		defer timer.Stop()
		for {
			select {
			case <-done:
				return
			case <-ctx.Done():
				return
			case <-timer.C:
				if ctx.Err() != nil {
					return
				}
				now := time.Now()
				hungNow, elapsed, downtime := isStepHung(tracker, stepStart, now, timeout)
				remaining := timeout + downtime - elapsed
				if hungNow || remaining <= 0 {
					hung = true
					hungElapsed = elapsed
					hungDowntime = downtime
					cancel()
					return
				}
				timer.Reset(remaining)
			}
		}
	}()

	args := append([]string{"exec", pod, "-n", "default", "--"}, cmd...)
	command := exec.CommandContext(stepCtx, "kubectl", args...)
	output, err := command.CombinedOutput()
	close(done)
	<-watcherDone

	outputString := string(output)
	if err != nil && hung && ctx.Err() == nil {
		return outputString, fmt.Errorf("HANG_DETECTED: step %q timed out after %v (deadline %v + %v injected downtime)", stepName, hungElapsed.Round(time.Millisecond), timeout, hungDowntime.Round(time.Millisecond))
	}
	return outputString, err
}

func getPodUID(podName, namespace string) string {
	out, err := exec.Command("kubectl", "get", "pod", podName, "-n", namespace, "-o", "jsonpath={.metadata.uid}").Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

var tortureMonitoredContainers = []string{
	"objectfs-controller",
	"wal-buffer",
	"objectfs-node-daemon",
	"objectfs-fuse-holder",
}

type containerKey struct {
	pod       string
	container string
}

type containerState struct {
	uid          string
	restartCount int
}

func getContainerStates(namespace string, containers []string) (map[containerKey]containerState, error) {
	states := make(map[containerKey]containerState)
	for _, container := range containers {
		query := fmt.Sprintf(`jsonpath={range .items[*]}{.metadata.name}{"\t"}{.metadata.uid}{"\t"}{.status.containerStatuses[?(@.name==%q)].restartCount}{"\n"}{end}`, container)
		command := exec.Command("kubectl", "get", "pods", "-n", namespace, "-l", "app="+container, "-o", query)
		var stderr strings.Builder
		command.Stderr = &stderr
		output, err := command.Output()
		if err != nil {
			return nil, fmt.Errorf("kubectl get pods -l app=%s: %w (%s)", container, err, strings.TrimSpace(stderr.String()))
		}
		found := 0
		for _, line := range strings.Split(strings.TrimRight(string(output), "\n"), "\n") {
			if line == "" {
				continue
			}
			fields := strings.Split(line, "\t")
			if len(fields) != 3 || fields[0] == "" || fields[1] == "" || fields[2] == "" {
				return nil, fmt.Errorf("container %q status missing: %q", container, line)
			}
			restartCount, err := strconv.Atoi(fields[2])
			if err != nil {
				return nil, fmt.Errorf("parse restart count %q for %s/%s: %w", fields[2], fields[0], container, err)
			}
			states[containerKey{pod: fields[0], container: container}] = containerState{uid: fields[1], restartCount: restartCount}
			found++
		}
		if found == 0 {
			return nil, fmt.Errorf("no pods found for app=%s", container)
		}
	}
	return states, nil
}

func compareContainerStates(expected, current map[containerKey]containerState) map[containerKey]string {
	mismatches := make(map[containerKey]string)
	for key, want := range expected {
		got, ok := current[key]
		if !ok {
			mismatches[key] = fmt.Sprintf("pod UID %s disappeared", want.uid)
			continue
		}
		if got.uid != want.uid {
			mismatches[key] = fmt.Sprintf("pod UID changed from %s to %s (restartCount=%d)", want.uid, got.uid, got.restartCount)
		} else if got.restartCount != want.restartCount {
			mismatches[key] = fmt.Sprintf("restartCount changed from %d to %d in pod UID %s", want.restartCount, got.restartCount, got.uid)
		}
	}
	for key, got := range current {
		if _, ok := expected[key]; !ok {
			mismatches[key] = fmt.Sprintf("unexpected pod UID %s appeared (restartCount=%d)", got.uid, got.restartCount)
		}
	}
	return mismatches
}

func waitForNewPodReady(t *testing.T, h *Harness, podName, namespace, oldUID string, timeout time.Duration) error {
	t.Helper()
	t.Logf("Waiting up to %v for pod %s to be replaced (new UID != %q) and ready in namespace %s", timeout, podName, oldUID, namespace)
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		uid := getPodUID(podName, namespace)
		if uid != "" && uid != oldUID {
			out, err := exec.Command("kubectl", "get", "pod", podName, "-n", namespace, "-o", "jsonpath={.status.conditions[?(@.type==\"Ready\")].status}").Output()
			if err == nil && strings.TrimSpace(string(out)) == "True" {
				t.Logf("Pod %s successfully replaced and ready (UID: %s)", podName, uid)
				return nil
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting %v for pod %s to be replaced and ready (old UID: %s)", timeout, podName, oldUID)
}

// waitForFsyncRecovery writes and fsyncs a small probe file (> 4 KiB inline
// threshold) until it succeeds, confirming the controller, stream server, and
// object store have recovered before another disruption may start.
func waitForFsyncRecovery(ctx context.Context, t *testing.T, h *Harness, podName string, timeout time.Duration) (time.Duration, error) {
	t.Helper()
	start := time.Now()
	deadline := start.Add(timeout)
	var lastError error
	var lastOutput string
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return time.Since(start), ctx.Err()
		}
		attemptTimeout := 30 * time.Second
		if remaining := time.Until(deadline); remaining < attemptTimeout {
			attemptTimeout = remaining
		}
		output, err := runInPodWithDeadline(
			ctx, h, podName, "recovery_fsync_probe", attemptTimeout, nil,
			"dd", "if=/dev/urandom", "of=/data/.recovery_probe", "bs=4k", "count=2", "conv=fsync", "status=none",
		)
		if err == nil {
			return time.Since(start), nil
		}
		lastError = err
		lastOutput = strings.TrimSpace(output)
		select {
		case <-ctx.Done():
			return time.Since(start), ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return time.Since(start), fmt.Errorf("timed out after %v waiting for fsync recovery (last error: %v, output: %s)", timeout, lastError, lastOutput)
}

func tortureLogDirectory(repositoryRoot string) string {
	artifactsDirectory := os.Getenv("ARTIFACTS")
	if artifactsDirectory == "" {
		artifactsDirectory = filepath.Join(repositoryRoot, ".artifacts")
	}
	return filepath.Join(artifactsDirectory, "torture-controller-logs")
}

func tortureFsxLogDirectory(repositoryRoot string) string {
	return filepath.Join(filepath.Dir(tortureLogDirectory(repositoryRoot)), "torture-fsx-logs")
}

func writeFsxArtifact(t *testing.T, repositoryRoot, fileName, content string) string {
	t.Helper()
	logDirectory := tortureFsxLogDirectory(repositoryRoot)
	if err := os.MkdirAll(logDirectory, 0755); err != nil {
		t.Logf("Warning: failed to create fsx log directory %s: %v", logDirectory, err)
		return ""
	}
	artifactPath := filepath.Join(logDirectory, fileName)
	if err := os.WriteFile(artifactPath, []byte(content), 0644); err != nil {
		t.Logf("Warning: failed to write fsx artifact %s: %v", artifactPath, err)
		return ""
	}
	return artifactPath
}

func readOptionalPodFile(t *testing.T, h *Harness, pod, path string) string {
	t.Helper()
	output, err := h.RunInPod(pod, "default", "/bin/sh", "-c", fmt.Sprintf("if [ -f %s ]; then cat %s; fi", path, path))
	if err != nil {
		t.Logf("Warning: failed to read %s on %s: %v", path, pod, err)
		return ""
	}
	return output
}

type fsxInstance struct {
	name     string
	pod      string
	instance int
	seed     int64
	fileName string
}

func (f fsxInstance) logFile() string        { return fmt.Sprintf("/tmp/%s.log", f.name) }
func (f fsxInstance) pidFile() string        { return fmt.Sprintf("/tmp/%s.pid", f.name) }
func (f fsxInstance) exitFile() string       { return fmt.Sprintf("/tmp/%s.exit", f.name) }
func (f fsxInstance) operationsFile() string { return fmt.Sprintf("/tmp/%s.bin.fsxops", f.name) }

func lastLines(content string, maxLines int) string {
	trimmed := strings.TrimRight(content, "\n")
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	if len(lines) <= maxLines {
		return trimmed
	}
	return strings.Join(lines[len(lines)-maxLines:], "\n")
}

// fsxErrorBlock returns fsx's failure details printed immediately before
// "LOG DUMP (" (such as READ BAD DATA offset/good/bad tables, size errors,
// or syscall errors), or the trailing lines when no log dump is present.
func fsxErrorBlock(logOutput string) string {
	if before, _, found := strings.Cut(logOutput, "\nLOG DUMP ("); found {
		if block := lastLines(before, 50); block != "" {
			return block
		}
	}
	return lastLines(logOutput, 50)
}

func formatFsxFailureDetail(instance fsxInstance, exitDescription, logOutput, operationsDump string) string {
	var builder strings.Builder
	fmt.Fprintf(&builder, "%s (%s, seed=%d, file=%s, exit=%s):",
		instance.name, instance.pod, instance.seed, instance.fileName, exitDescription)
	errorBlock := fsxErrorBlock(logOutput)
	tail := lastLines(logOutput, 50)
	if errorBlock != "" && errorBlock != tail {
		fmt.Fprintf(&builder, "\n--- error block ---\n%s", errorBlock)
	}
	fmt.Fprintf(&builder, "\n--- last log lines ---\n%s", tail)
	if strings.TrimSpace(operationsDump) != "" {
		fmt.Fprintf(&builder, "\n--- %s ---\n%s", filepath.Base(instance.operationsFile()), strings.TrimRight(operationsDump, "\n"))
	}
	return builder.String()
}

func waitForFsxExit(h *Harness, instance fsxInstance, deadline time.Time) (int, bool, bool) {
	checkCommand := fmt.Sprintf(
		"if [ -s %s ]; then cat %s; elif kill -0 \"$(cat %s 2>/dev/null)\" 2>/dev/null; then echo RUNNING; else echo MISSING; fi",
		instance.exitFile(), instance.exitFile(), instance.pidFile(),
	)
	var missingSince time.Time
	for {
		output, err := h.RunInPod(instance.pod, "default", "/bin/sh", "-c", checkCommand)
		status := strings.TrimSpace(output)
		if err == nil {
			if exitCode, parseErr := strconv.Atoi(status); parseErr == nil {
				return exitCode, true, false
			}
			if status == "MISSING" {
				if missingSince.IsZero() {
					missingSince = time.Now()
				} else if time.Since(missingSince) >= 5*time.Second {
					return 0, false, false
				}
			} else {
				missingSince = time.Time{}
			}
		}
		if !time.Now().Before(deadline) {
			return 0, false, status == "RUNNING"
		}
		time.Sleep(500 * time.Millisecond)
	}
}

func writeTortureLog(t *testing.T, repositoryRoot, podName, filePrefix, reason string, sequence int, logs string) string {
	t.Helper()
	logDirectory := tortureLogDirectory(repositoryRoot)
	if err := os.MkdirAll(logDirectory, 0755); err != nil {
		t.Logf("Warning: failed to create torture log directory %s: %v", logDirectory, err)
		return ""
	}
	logPath := filepath.Join(logDirectory, fmt.Sprintf("%s-%02d-%s-%s.log", filePrefix, sequence, time.Now().Format("150405"), reason))
	if err := os.WriteFile(logPath, []byte(logs+"\n"), 0644); err != nil {
		t.Logf("Warning: failed to write %s log %s: %v", podName, logPath, err)
		return ""
	}
	t.Logf("[%s] Saved %s log (%d bytes) to %s", time.Now().Format("15:04:05"), podName, len(logs), logPath)
	return logPath
}

func saveContainerLog(t *testing.T, h *Harness, podName, containerName, filePrefix, reason string, sequence int) string {
	t.Helper()
	logs := h.getContainerLogs(podName, containerName, "default", false)
	return writeTortureLog(t, h.GetGitRoot(), podName, filePrefix, reason, sequence, logs)
}

func dumpAllDiagnosticLogs(t *testing.T, h *Harness, pod1, pod2 string) {
	t.Log("======= DIAGNOSTIC LOG DUMP =======")
	t.Logf("ObjectFS Controller Logs:\n%s", h.GetPodLogsByName("objectfs-controller-0", "default"))
	t.Logf("WAL Buffer Logs:\n%s", h.GetPodLogsByName("wal-buffer-0", "default"))
	t.Logf("Node Daemon Logs:\n%s", h.GetPodLogs("app=objectfs-node-daemon", "default"))
	if pod1 != "" {
		out, _ := h.RunInPod(pod1, "default", "/bin/sh", "-c", "tail -n 200 /tmp/fsx_*.log 2>/dev/null || true")
		t.Logf("Pod 1 (%s) fsx Logs:\n%s", pod1, out)
	}
	if pod2 != "" {
		out, _ := h.RunInPod(pod2, "default", "/bin/sh", "-c", "tail -n 200 /tmp/fsx_*.log 2>/dev/null || true")
		t.Logf("Pod 2 (%s) fsx Logs:\n%s", pod2, out)
	}
	t.Log("===================================")
	captureGoroutineDumpsOnHang(t, h)
}

var hangDumpOnce sync.Once

// captureGoroutineDumpsOnHang captures a full goroutine dump from the controller pod
// and from each node daemon pod using Go's built-in SIGQUIT behavior.
// It is called after diagnostic logs are captured so pre-hang logs are not overwritten.
func captureGoroutineDumpsOnHang(t *testing.T, h *Harness) {
	hangDumpOnce.Do(func() {
		t.Log("======= CAPTURING GOROUTINE DUMPS ON HANG DETECTED =======")

		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()

		type podTarget struct {
			pod       string
			container string
			role      string
		}

		var targets []podTarget

		controllerPods := h.getPodNames("app=objectfs-controller", "default")
		if len(controllerPods) == 0 {
			t.Log("Warning: no controller pods found to capture goroutine dumps")
		}
		for _, pod := range controllerPods {
			targets = append(targets, podTarget{
				pod:       pod,
				container: "objectfs-controller",
				role:      "Controller",
			})
		}

		daemonPods := h.getPodNames("app=objectfs-node-daemon", "default")
		if len(daemonPods) == 0 {
			t.Log("Warning: no node daemon pods found to capture goroutine dumps")
		}
		for _, pod := range daemonPods {
			targets = append(targets, podTarget{
				pod:       pod,
				container: "objectfs-node-daemon",
				role:      "Node Daemon",
			})
		}

		if len(targets) == 0 {
			return
		}

		type captureResult struct {
			target podTarget
			dump   string
			err    error
		}
		results := make([]captureResult, len(targets))
		var waitGroup sync.WaitGroup

		for index, target := range targets {
			waitGroup.Add(1)
			go func(targetIndex int, targetPod podTarget) {
				defer waitGroup.Done()
				dump, err := capturePodGoroutineDump(ctx, t, targetPod.pod, targetPod.container)
				results[targetIndex] = captureResult{target: targetPod, dump: dump, err: err}
			}(index, target)
		}
		waitGroup.Wait()

		for _, result := range results {
			if result.err != nil {
				t.Logf("Failed to capture goroutine dump from %s (%s / %s): %v",
					result.target.role, result.target.pod, result.target.container, result.err)
			} else {
				t.Logf("======= GOROUTINE DUMP: %s (%s / %s) =======\n%s\n=======================================================",
					result.target.role, result.target.pod, result.target.container, result.dump)
			}
		}
		t.Log("==========================================================")
	})
}

// capturePodGoroutineDump delivers SIGQUIT to PID 1 inside the target container and polls
// container logs for the resulting Go goroutine dump.
func capturePodGoroutineDump(ctx context.Context, t *testing.T, pod, container string) (string, error) {
	signalCtx, signalCancel := context.WithTimeout(ctx, 5*time.Second)
	defer signalCancel()

	command := exec.CommandContext(signalCtx, "kubectl", "exec", pod, "-n", "default", "-c", container, "--", "/bin/sh", "-c", "kill -QUIT 1")
	if executeError := command.Run(); executeError != nil {
		// The container process exits immediately on SIGQUIT, so kubectl exec returning an error is expected.
		t.Logf("Note: kubectl exec kill -QUIT 1 on %s/%s returned: %v (expected on process termination)", pod, container, executeError)
	}

	pollDeadline := time.Now().Add(5 * time.Second)
	var lastLogs string
	for time.Now().Before(pollDeadline) {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		default:
		}

		logCommand := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default", "-c", container)
		output, err := logCommand.CombinedOutput()
		if err == nil {
			lastLogs = string(output)
			if dump := extractGoroutineTrace(lastLogs); dump != "" {
				return dump, nil
			}
		}

		previousLogCommand := exec.CommandContext(ctx, "kubectl", "logs", pod, "-n", "default", "-c", container, "--previous")
		previousOutput, previousErr := previousLogCommand.CombinedOutput()
		if previousErr == nil {
			lastLogs = string(previousOutput)
			if dump := extractGoroutineTrace(lastLogs); dump != "" {
				return dump, nil
			}
		}

		time.Sleep(200 * time.Millisecond)
	}

	if lastLogs == "" {
		return "", fmt.Errorf("no logs retrieved for pod %s/%s after SIGQUIT", pod, container)
	}
	return "", fmt.Errorf("goroutine dump not found in pod logs after SIGQUIT for pod %s/%s (last logs retrieved: %d bytes)", pod, container, len(lastLogs))
}

// extractGoroutineTrace locates and extracts the goroutine stack trace from raw container log output.
func extractGoroutineTrace(s string) string {
	if index := strings.LastIndex(s, "SIGQUIT: quit"); index != -1 {
		return strings.TrimSpace(s[index:])
	}
	return ""
}

func copyFsxToPod(t *testing.T, h *Harness, podName string) {
	t.Helper()
	localFsx := filepath.Join(h.GetGitRoot(), ".build/bin/fsx")
	if _, err := os.Stat(localFsx); os.IsNotExist(err) {
		cmd := exec.Command(filepath.Join(h.GetGitRoot(), "dev/tasks/build-fsx"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("failed to build fsx: %v (out: %s)", err, out)
		}
	}

	_, _ = h.RunInPod(podName, "default", "/bin/sh", "-c", "mkdir -p /usr/local/bin")

	// Attempt fast transfer via kubectl cp
	cmd := exec.Command("kubectl", "cp", localFsx, fmt.Sprintf("%s:/usr/local/bin/fsx", podName), "-n", "default")
	out, err := cmd.CombinedOutput()
	if err == nil {
		_, _ = h.RunInPod(podName, "default", "chmod", "+x", "/usr/local/bin/fsx")
		return
	}

	t.Logf("kubectl cp failed (%v, out: %s); falling back to base64 transfer", err, out)
	data, err := os.ReadFile(localFsx)
	if err != nil {
		t.Fatalf("failed to read local fsx: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(data)
	const chunkSize = 32 * 1024
	_, _ = h.RunInPod(podName, "default", "/bin/sh", "-c", "rm -f /tmp/fsx.b64 /usr/local/bin/fsx")
	for i := 0; i < len(encoded); i += chunkSize {
		end := i + chunkSize
		if end > len(encoded) {
			end = len(encoded)
		}
		chunk := encoded[i:end]
		_, err := h.RunInPod(podName, "default", "/bin/sh", "-c", fmt.Sprintf("printf '%%s' '%s' >> /tmp/fsx.b64", chunk))
		if err != nil {
			t.Fatalf("failed to write base64 chunk to pod %s: %v", podName, err)
		}
	}
	_, err = h.RunInPod(podName, "default", "/bin/sh", "-c", "base64 -d /tmp/fsx.b64 > /usr/local/bin/fsx && chmod +x /usr/local/bin/fsx && rm -f /tmp/fsx.b64")
	if err != nil {
		t.Fatalf("failed to decode fsx in pod %s: %v", podName, err)
	}
}

func setupObjectFSTortureCluster(t *testing.T, clusterName string) (*Harness, string, string) {
	t.Helper()
	h := NewHarness(t, clusterName)
	h.SetupMultiNode(2)
	t.Cleanup(func() {
		if t.Failed() {
			h.DumpDiagnosticLogs(t)
		}
	})

	nodes := h.GetWorkerNodeNames()
	if len(nodes) < 2 {
		nodes = h.GetNodeNames()
	}
	if len(nodes) < 2 {
		t.Fatalf("Expected at least 2 nodes in kind cluster, found %d: %v", len(nodes), nodes)
	}
	node1 := nodes[0]
	node2 := nodes[1]

	experimentRoot := h.GetGitRoot()

	// Ensure fsx binary is built on host
	fsxPath := filepath.Join(experimentRoot, ".build/bin/fsx")
	if _, err := os.Stat(fsxPath); os.IsNotExist(err) {
		t.Logf("Building fsx binary via dev/tasks/build-fsx...")
		cmd := exec.Command(filepath.Join(experimentRoot, "dev/tasks/build-fsx"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("dev/tasks/build-fsx failed: %v\nOutput: %s", err, string(out))
		}
	}

	// Deploy FakeS3
	fakes3Manifest := `
apiVersion: v1
kind: Service
metadata:
  name: fakes3
  namespace: default
spec:
  ports:
    - port: 9000
      targetPort: 9000
  selector:
    app: fakes3
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: fakes3
  namespace: default
spec:
  replicas: 1
  selector:
    matchLabels:
      app: fakes3
  template:
    metadata:
      labels:
        app: fakes3
    spec:
      containers:
        - name: fakes3
          image: fakes3
          args: ["--listen=0.0.0.0:9000", "--buckets=objectfs-bucket", "--quiet"]
          ports:
            - containerPort: 9000
`

	s3BackendURL := "s3://objectfs-bucket?endpoint=http://fakes3:9000&region=us-east-1&s3ForcePathStyle=true"

	// ObjectFS manifest with S3 backend, --debug-mutation-check on controller and --debug on node-daemon
	objectfsManifestPath := filepath.Join(experimentRoot, "k8s/objectfs.yaml")
	b, err := os.ReadFile(objectfsManifestPath)
	if err != nil {
		t.Fatalf("Failed to read objectfs manifest: %v", err)
	}
	objectfsManifest := string(b)
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "namespace: kube-objectfs-system", "namespace: default")
	objectfsManifest = strings.ReplaceAll(objectfsManifest, `backend: ""`, fmt.Sprintf("backend: %q", s3BackendURL))

	// Enable --debug-mutation-check on controller
	objectfsManifest = strings.ReplaceAll(objectfsManifest, `"--wal-durability=witness"`, `"--wal-durability=witness"`+"\n            - \"--debug-mutation-check\"")

	// Enable --debug on node daemon (mounts --debug)
	objectfsManifest = strings.ReplaceAll(objectfsManifest, `"--cache-dir=/var/cache/objectfs"`, `"--cache-dir=/var/cache/objectfs"`+"\n            - \"--debug\"")

	awsEnvController := `env:
            - name: AWS_ACCESS_KEY_ID
              value: "fakes3"
            - name: AWS_SECRET_ACCESS_KEY
              value: "fakes3"
            - name: AWS_REGION
              value: "us-east-1"
            - name: OBJECT_STORAGE_BACKEND`
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "env:\n            - name: OBJECT_STORAGE_BACKEND", awsEnvController)

	// Pin controller to node1 initially and set 5s termination grace period for fast pod recycling
	nodeSelectorNode1 := fmt.Sprintf("nodeSelector:\n        kubernetes.io/hostname: %s\n      terminationGracePeriodSeconds: 5\n      tolerations:\n        - key: \"node-role.kubernetes.io/control-plane\"\n          operator: \"Exists\"\n          effect: \"NoSchedule\"\n      serviceAccountName: objectfs-controller", node1)
	objectfsManifest = strings.ReplaceAll(objectfsManifest, "serviceAccountName: objectfs-controller", nodeSelectorNode1)

	// WAL buffer manifest
	walManifestPath := filepath.Join(experimentRoot, "k8s/wal.yaml")
	b, err = os.ReadFile(walManifestPath)
	if err != nil {
		t.Fatalf("Failed to read wal manifest: %v", err)
	}
	walManifest := string(b)
	walManifest = strings.ReplaceAll(walManifest, "namespace: kube-objectfs-system", "namespace: default")
	walNodeSelectorNode1 := fmt.Sprintf("nodeSelector:\n        kubernetes.io/hostname: %s\n      terminationGracePeriodSeconds: 5\n      tolerations:\n        - key: \"node-role.kubernetes.io/control-plane\"\n          operator: \"Exists\"\n          effect: \"NoSchedule\"\n      serviceAccountName: wal-buffer", node1)
	walManifest = strings.ReplaceAll(walManifest, "serviceAccountName: wal-buffer", walNodeSelectorNode1)

	awsEnvWAL := `env:
            - name: AWS_ACCESS_KEY_ID
              value: "fakes3"
            - name: AWS_SECRET_ACCESS_KEY
              value: "fakes3"
            - name: AWS_REGION
              value: "us-east-1"
            - name: OBJECT_STORAGE_BACKEND`
	walManifest = strings.ReplaceAll(walManifest, "env:\n            - name: OBJECT_STORAGE_BACKEND", awsEnvWAL)
	var otelDeployed bool
	objectfsManifest, walManifest, otelDeployed = enableClusterOTel(t.Logf, clusterName, objectfsManifest, walManifest)
	if otelDeployed {
		t.Cleanup(func() {
			saveOTelArtifacts(t.Logf, clusterName)
		})
	}
	objectfsManifest, err = injectNodeDaemonGRPCLogging(objectfsManifest)
	if err != nil {
		t.Fatalf("Failed to inject node daemon gRPC logging: %v", err)
	}

	t.Logf("Deploying ObjectFS (on %s) and WAL Buffer with --debug-mutation-check and mounts --debug", node1)
	h.ApDeploy(t, map[string]string{
		"fakes3":     fakes3Manifest,
		"objectfs":   objectfsManifest,
		"wal-buffer": walManifest,
	})

	if err := h.WaitForDeployment("fakes3", "default", 2*time.Minute); err != nil {
		t.Fatalf("FakeS3 deployment failed to start: %v", err)
	}

	h.RunCommand("kubectl", "wait", "--for=condition=complete", "job/objectfs-certsigner", "-n", "default", "--timeout=60s")

	if err := h.WaitForStatefulSet("wal-buffer", "default", 2*time.Minute); err != nil {
		t.Fatalf("WAL Buffer failed to start: %v", err)
	}
	if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS Controller failed to start on %s: %v", node1, err)
	}
	if err := h.WaitForDaemonSet("objectfs-fuse-holder", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS FUSE Holder failed to start: %v", err)
	}
	if err := h.WaitForDaemonSet("objectfs-node-daemon", "default", 2*time.Minute); err != nil {
		t.Fatalf("ObjectFS Node Daemon failed to start: %v", err)
	}

	adminPodYaml := `
apiVersion: v1
kind: Pod
metadata:
  name: objectfs-admin-pod
  namespace: default
  labels:
    app: objectfs-admin
spec:
  containers:
    - name: client
      image: images.local/objectfs-controller:e2e
      imagePullPolicy: Never
      command: ["/bin/sh", "-c", "sleep 36000"]
      volumeMounts:
        - name: certs-client
          mountPath: /etc/objectfs/certs/client
          readOnly: true
  volumes:
    - name: certs-client
      secret:
        secretName: objectfs-admin-client
        items:
          - key: tls.key
            path: tls.key
          - key: tls.crt
            path: tls.crt
          - key: ca.crt
            path: trust/ca.crt
`
	h.KubectlApplyContent("objectfs-admin-pod", adminPodYaml)
	if err := h.WaitForPodReady("objectfs-admin-pod", "default", 2*time.Minute); err != nil {
		t.Fatalf("objectfs-admin-pod failed to start: %v", err)
	}

	return h, node1, node2
}

func countVolumePacks(ctx context.Context, h *Harness, podName, volumeID string) (int, error) {
	prefix := "packs/" + volumeID + "/"
	var count int
	var continuationToken string
	for {
		listURL := "http://fakes3.default.svc:9000/objectfs-bucket?list-type=2&prefix=" + url.QueryEscape(prefix)
		if continuationToken != "" {
			listURL += "&continuation-token=" + url.QueryEscape(continuationToken)
		}
		out, err := runInPodWithDeadline(ctx, h, podName, "list_volume_packs", 30*time.Second, nil, "wget", "-q", "-O", "-", listURL)
		if err != nil {
			return 0, fmt.Errorf("list %s: %w", prefix, err)
		}
		var page struct {
			IsTruncated           bool   `xml:"IsTruncated"`
			NextContinuationToken string `xml:"NextContinuationToken"`
			Contents              []struct {
				Key string `xml:"Key"`
			} `xml:"Contents"`
		}
		if err := xml.Unmarshal([]byte(out), &page); err != nil {
			return 0, fmt.Errorf("parse list response for %s: %w", prefix, err)
		}
		for _, item := range page.Contents {
			if strings.HasSuffix(item.Key, ".pack") {
				count++
			}
		}
		if !page.IsTruncated {
			return count, nil
		}
		continuationToken = page.NextContinuationToken
	}
}

func summarizeCompactPacksOutput(output string) (string, string) {
	trimmed := strings.TrimSpace(output)
	if strings.HasPrefix(trimmed, "No packs compacted") {
		if line, _, ok := strings.Cut(trimmed, "\n"); ok {
			return strings.TrimSpace(line), ""
		}
		return trimmed, ""
	}

	var outputPack, blobsCopied, bytesRead, bytesWritten, inputPacks string
	for _, line := range strings.Split(trimmed, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(line, "Output pack:"):
			outputPack = strings.TrimSpace(strings.TrimPrefix(line, "Output pack:"))
		case strings.HasPrefix(line, "Blobs copied:"):
			blobsCopied = strings.TrimSpace(strings.TrimPrefix(line, "Blobs copied:"))
		case strings.HasPrefix(line, "Bytes read:"):
			bytesRead = strings.TrimSpace(strings.TrimPrefix(line, "Bytes read:"))
		case strings.HasPrefix(line, "Bytes written:"):
			bytesWritten = strings.TrimSpace(strings.TrimPrefix(line, "Bytes written:"))
		case strings.HasPrefix(line, "Input packs (") && strings.HasSuffix(line, "):"):
			inputPacks = strings.TrimSuffix(strings.TrimPrefix(line, "Input packs ("), "):")
		}
	}
	if outputPack != "" {
		return fmt.Sprintf("output_pack=%s input_packs=%s blobs=%s bytes_read=%s bytes_written=%s",
			outputPack, inputPacks, blobsCopied, bytesRead, bytesWritten), outputPack
	}
	return strings.Join(strings.Fields(trimmed), " "), ""
}

func TestObjectFSTortureE2E(t *testing.T) {
	requireE2EGroup(t, "torture")

	duration := 10 * time.Minute
	if dStr := os.Getenv("OBJECTFS_TORTURE_DURATION"); dStr != "" {
		if d, err := time.ParseDuration(dStr); err == nil && d > 0 {
			duration = d
		}
	}

	kPerNode := 4
	if kStr := os.Getenv("OBJECTFS_TORTURE_K"); kStr != "" {
		if k, err := strconv.Atoi(kStr); err == nil && k > 0 {
			kPerNode = k
		}
	}

	masterSeed := time.Now().UnixNano()
	if sStr := os.Getenv("OBJECTFS_TORTURE_SEED"); sStr != "" {
		if s, err := strconv.ParseInt(sStr, 10, 64); err == nil {
			masterSeed = s
		}
	}

	t.Logf("================================================================================")
	t.Logf("ObjectFS Torture Test: duration=%v, K=%d/node, masterSeed=%d", duration, kPerNode, masterSeed)
	t.Logf("Disruptions active: controller kill (~90s), wal-buffer kill (~120s), controller outage, object store outage with wal-buffer restart (~240s), snapshot, pack compaction (~180s)")
	t.Logf("Deferred disruptions: node daemon restart pending #132 (FUSE fd handoff)")
	t.Logf("================================================================================")

	h, node1, node2 := setupObjectFSTortureCluster(t, "objectfs-torture-e2e")

	volumeID := "torture-shared-vol"
	pod1Name := "torture-worker-node1"
	pod2Name := "torture-worker-node2"

	expectedContainers, baselineErr := getContainerStates("default", tortureMonitoredContainers)
	if baselineErr != nil {
		t.Fatalf("Failed to record baseline container states: %v", baselineErr)
	}
	injectedKills := make(map[containerKey]int)
	for key, state := range expectedContainers {
		t.Logf("Baseline container status: %s/%s uid=%s restarts=%d", key.pod, key.container, state.uid, state.restartCount)
	}
	checkContainers := func(when string) {
		current, err := getContainerStates("default", tortureMonitoredContainers)
		if err != nil {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Failed to inspect container states (%s): %v", when, err)
		}
		mismatches := compareContainerStates(expectedContainers, current)
		if len(mismatches) == 0 {
			return
		}
		keys := slices.SortedFunc(maps.Keys(mismatches), func(left, right containerKey) int {
			return cmp.Or(strings.Compare(left.pod, right.pod), strings.Compare(left.container, right.container))
		})
		details := make([]string, 0, len(keys))
		for index, key := range keys {
			details = append(details, fmt.Sprintf("- %s/%s (injected kills=%d): %s", key.pod, key.container, injectedKills[key], mismatches[key]))
			if previousLogs := h.getContainerLogs(key.pod, key.container, "default", true); previousLogs != "" {
				writeTortureLog(t, h.GetGitRoot(), key.pod, key.container, "previous-unexpected-restart", index+1, previousLogs)
				t.Logf("Previous container log for %s/%s:\n%s", key.pod, key.container, previousLogs)
			}
		}
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 5 violated (%s): unexpected container restart(s):\n%s", when, strings.Join(details, "\n"))
	}
	recordKill := func(podName, containerName string) {
		key := containerKey{pod: podName, container: containerName}
		newUID := getPodUID(podName, "default")
		if newUID == "" || newUID == expectedContainers[key].uid {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Failed to record replacement pod UID for %s/%s (old=%q, new=%q)", podName, containerName, expectedContainers[key].uid, newUID)
		}
		expectedContainers[key] = containerState{uid: newUID, restartCount: 0}
		injectedKills[key]++
	}

	var savedControllerLogs []string
	saveController := func(reason string) {
		if path := saveContainerLog(t, h, "objectfs-controller-0", "objectfs-controller", "controller", reason, len(savedControllerLogs)+1); path != "" {
			savedControllerLogs = append(savedControllerLogs, path)
		}
	}

	var savedStreamServerLogs []string
	saveStreamServer := func(reason string) {
		if path := saveContainerLog(t, h, "wal-buffer-0", "wal-buffer", "wal-buffer", reason, len(savedStreamServerLogs)+1); path != "" {
			savedStreamServerLogs = append(savedStreamServerLogs, path)
		}
	}

	var savedNodeDaemonLogs []string
	saveNodeDaemons := func(reason string) {
		daemonPods := h.getPodNames("app=objectfs-node-daemon", "default")
		slices.Sort(daemonPods)
		for _, pod := range daemonPods {
			podSuffix := strings.TrimPrefix(pod, "objectfs-node-daemon-")
			if path := saveContainerLog(t, h, pod, "objectfs-node-daemon", "node-daemon", fmt.Sprintf("%s-%s", reason, podSuffix), len(savedNodeDaemonLogs)+1); path != "" {
				savedNodeDaemonLogs = append(savedNodeDaemonLogs, path)
			}
		}
	}

	var fsxList []fsxInstance
	var savedFsxLogs []string
	var fsxArtifactsSaved bool
	recordFsxArtifact := func(remotePath, content string) {
		if content == "" {
			return
		}
		if path := writeFsxArtifact(t, h.GetGitRoot(), filepath.Base(remotePath), content); path != "" {
			savedFsxLogs = append(savedFsxLogs, path)
		}
	}
	saveFsxArtifacts := func() {
		if fsxArtifactsSaved {
			return
		}
		fsxArtifactsSaved = true
		for _, instance := range fsxList {
			for _, remotePath := range []string{instance.logFile(), instance.operationsFile()} {
				recordFsxArtifact(remotePath, readOptionalPodFile(t, h, instance.pod, remotePath))
			}
		}
		if len(savedFsxLogs) > 0 {
			t.Logf("[%s] Saved %d fsx artifact(s) to %s", time.Now().Format("15:04:05"), len(savedFsxLogs), tortureFsxLogDirectory(h.GetGitRoot()))
		}
	}

	t.Cleanup(func() {
		saveFsxArtifacts()
		saveController("end")
		saveStreamServer("end")
		saveNodeDaemons("end")
		if t.Failed() {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			savedLogs := make([]string, 0, len(savedControllerLogs)+len(savedStreamServerLogs)+len(savedNodeDaemonLogs)+len(savedFsxLogs))
			savedLogs = append(savedLogs, savedControllerLogs...)
			savedLogs = append(savedLogs, savedStreamServerLogs...)
			savedLogs = append(savedLogs, savedNodeDaemonLogs...)
			savedLogs = append(savedLogs, savedFsxLogs...)
			if len(savedLogs) > 0 {
				t.Logf("Saved torture logs: %s", strings.Join(savedLogs, ", "))
			}
		}
	})

	pod1Yaml := fmt.Sprintf(`
apiVersion: v1
kind: Pod
metadata:
  name: %s
spec:
  nodeSelector:
    kubernetes.io/hostname: %s
  containers:
    - name: app
      image: alpine
      command: ["/bin/sh", "-c", "sleep 7200"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      csi:
        driver: objectfs.labs.gke.io
        volumeAttributes:
          volumeID: %s
`, pod1Name, node1, volumeID)

	pod2Yaml := fmt.Sprintf(`
apiVersion: v1
kind: Pod
metadata:
  name: %s
spec:
  nodeSelector:
    kubernetes.io/hostname: %s
  containers:
    - name: app
      image: alpine
      command: ["/bin/sh", "-c", "sleep 7200"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      csi:
        driver: objectfs.labs.gke.io
        volumeAttributes:
          volumeID: %s
`, pod2Name, node2, volumeID)

	t.Logf("Deploying torture worker Pod 1 on %s and Pod 2 on %s", node1, node2)
	h.KubectlApplyContent(pod1Name, pod1Yaml)
	h.KubectlApplyContent(pod2Name, pod2Yaml)

	if err := h.WaitForPodReady(pod1Name, "default", 2*time.Minute); err != nil {
		t.Fatalf("Pod 1 failed to start: %v", err)
	}
	if err := h.WaitForPodReady(pod2Name, "default", 2*time.Minute); err != nil {
		t.Fatalf("Pod 2 failed to start: %v", err)
	}

	// Copy statically built fsx binary to both pods
	t.Logf("Installing fsx binary to worker pods...")
	copyFsxToPod(t, h, pod1Name)
	copyFsxToPod(t, h, pod2Name)

	// Warm both mounts
	t.Logf("Warming mounts and establishing WatchVolume streams")
	_, err := h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "echo 'warm-pod1' > /data/warm1.txt && sync /data/warm1.txt && cat /data/warm1.txt")
	if err != nil {
		t.Fatalf("Warm write on Pod 1 failed: %v", err)
	}
	_, err = h.RunInPod(pod2Name, "default", "/bin/sh", "-c", "echo 'warm-pod2' > /data/warm2.txt && sync /data/warm2.txt && cat /data/warm2.txt")
	if err != nil {
		t.Fatalf("Warm write on Pod 2 failed: %v", err)
	}

	testCtx, testCancel := context.WithCancel(t.Context())
	defer testCancel()

	var fatalErrMu sync.Mutex
	var fatalErr error
	recordFatal := func(err error) {
		fatalErrMu.Lock()
		defer fatalErrMu.Unlock()
		if fatalErr == nil {
			fatalErr = err
			testCancel()
		}
	}

	tracker := &outageTracker{}

	// Watchdog goroutine (Invariant 1: Nothing hangs)
	watchdogDone := make(chan struct{})
	defer close(watchdogDone)
	go func() {
		select {
		case <-watchdogDone:
			return
		case <-time.After(duration + 10*time.Minute):
			t.Errorf("WATCHDOG TIMEOUT: Total torture test duration exceeded")
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		}
	}()

	// -------------------------------------------------------------------------
	// Workload 1: fsx x K per node (all concurrent, mapped writes on)
	// -------------------------------------------------------------------------
	rng := rand.New(rand.NewSource(masterSeed))
	runStart := time.Now()
	runDeadline := runStart.Add(duration)
	fsxDurationSeconds := max(1, int((duration+time.Second-1)/time.Second))

	for i := 0; i < kPerNode; i++ {
		for nodeIndex, podName := range []string{pod1Name, pod2Name} {
			nodeNumber := nodeIndex + 1
			// fsx stores -S in a C int, rejects negative values with exit 90,
			// and replaces 0 with time/pid, so constrain seeds to 1..math.MaxInt32.
			seed := 1 + rng.Int63n(math.MaxInt32)
			name := fmt.Sprintf("fsx_n%d_%d", nodeNumber, i)
			fileName := fmt.Sprintf("/data/%s.bin", name)
			fsxList = append(fsxList, fsxInstance{name: name, pod: podName, instance: i, seed: seed, fileName: fileName})
			t.Logf("fsx Node %d instance %d: seed=%d file=%s", nodeNumber, i, seed, fileName)
		}
	}

	for _, instance := range fsxList {
		startCommand := fmt.Sprintf(
			"rm -f %s %s %s %s %s.tmp %s /tmp/%s.bin.fsxgood /tmp/%s.bin.fsxlog; ("+
				"/usr/local/bin/fsx -P /tmp --duration=%d -S %d -l 16777216 -o 65536 -p 200 -C -I -0 -B -J -E %s > %s 2>&1 & "+
				"pid=$!; echo \"$pid\" > %s; wait \"$pid\"; rc=$?; printf '%%d\\n' \"$rc\" > %s.tmp && mv %s.tmp %s"+
				") </dev/null >/dev/null 2>&1 & "+
				"i=0; while [ ! -s %s ] && [ \"$i\" -lt 50 ]; do sleep 0.1 || sleep 1; i=$((i + 1)); done; [ -s %s ]",
			instance.fileName, instance.logFile(), instance.pidFile(), instance.exitFile(), instance.exitFile(),
			instance.operationsFile(), instance.name, instance.name,
			fsxDurationSeconds, instance.seed, instance.fileName, instance.logFile(),
			instance.pidFile(), instance.exitFile(), instance.exitFile(), instance.exitFile(),
			instance.pidFile(), instance.pidFile(),
		)
		_, err := runInPodWithDeadline(testCtx, h, instance.pod, fmt.Sprintf("start_fsx_%s_%d", instance.pod, instance.instance), stepDeadline, nil, "/bin/sh", "-c", startCommand)
		if err != nil {
			t.Fatalf("Failed to launch fsx instance %d on %s: %v", instance.instance, instance.pod, err)
		}
	}

	handleStepError := func(stepName, output string, err error) bool {
		if testCtx.Err() != nil {
			return true
		}
		if strings.Contains(err.Error(), "HANG_DETECTED") {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			recordFatal(fmt.Errorf("Invariant 1 violated: %v", err))
			return true
		}
		if detail := tracker.RecordResult(stepName, output, err); detail != "" {
			t.Logf("[%s] Unexpected workload error: %s", time.Now().Format("15:04:05"), detail)
		}
		return false
	}

	// -------------------------------------------------------------------------
	// Workload 2: Metadata churn on Node 1 (untar-plus-rename-plus-delete)
	//
	// Cross-node content checks are made only on fsynced files (file1.bin and
	// file2_renamed.bin). Data closed without fsync becomes visible on other
	// nodes asynchronously, once the sync-on-close pack is uploaded and metadata
	// is durable; the 30s background interval is the fallback, not the bound.
	// Expected hashes are computed from container-local /tmp before copying to
	// /data with fsync, and recorded only after sync completes.
	// -------------------------------------------------------------------------
	type churnState struct {
		step      int
		file1Hash string
		file2Hash string
	}

	var churnMu sync.RWMutex
	var latestChurn *churnState
	var churnVerifyingStep int
	var churnSteps int

	if _, err := h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "rm -rf /data/churn /tmp/churn_src && mkdir -p /data/churn /tmp/churn_src"); err != nil {
		t.Fatalf("Failed to initialize /data/churn on %s: %v", pod1Name, err)
	}

	churnStop := make(chan struct{})
	var churnWg sync.WaitGroup
	churnWg.Add(1)
	go func() {
		defer churnWg.Done()
		step := 0
		var pendingChurnDeletes []int
		for {
			select {
			case <-churnStop:
				return
			default:
			}
			step++
			pendingChurnDeletes = append(pendingChurnDeletes, step)

			churnMu.RLock()
			pinnedStep := churnVerifyingStep
			latestStep := 0
			if latestChurn != nil {
				latestStep = latestChurn.step
			}
			churnMu.RUnlock()

			var removeCommands strings.Builder
			var remainingDeletes []int
			for _, candidate := range pendingChurnDeletes {
				if candidate <= step-3 && candidate != pinnedStep && candidate != latestStep {
					fmt.Fprintf(&removeCommands, "rm -rf /data/churn/dir_%d\n", candidate)
				} else {
					remainingDeletes = append(remainingDeletes, candidate)
				}
			}

			stepName := fmt.Sprintf("churn_step_%d", step)
			churnCmd := fmt.Sprintf(`
set -e
src1=/tmp/churn_src/file1.bin
src2=/tmp/churn_src/file2.bin
dd if=/dev/urandom of="$src1" bs=1k count=4 status=none
h1=$(sha256sum "$src1" | awk '{print $1}')
dd if=/dev/urandom of="$src2" bs=2k count=2 status=none
h2=$(sha256sum "$src2" | awk '{print $1}')
mkdir -p /data/churn/dir_%d/sub
dd if="$src1" of=/data/churn/dir_%d/file1.bin bs=1k conv=fsync status=none
dd if="$src2" of=/data/churn/dir_%d/sub/file2.bin bs=2k conv=fsync status=none
ln -s file1.bin /data/churn/dir_%d/sym1
mv /data/churn/dir_%d/sub/file2.bin /data/churn/dir_%d/sub/file2_renamed.bin
sync /data/churn/dir_%d/sub/file2_renamed.bin
%ssync /data/churn
rm -f "$src1" "$src2"
echo "$h1 $h2"
`, step, step, step, step, step, step, step, removeCommands.String())

			out, err := runInPodWithDeadline(testCtx, h, pod1Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", churnCmd)
			if err != nil {
				if handleStepError(stepName, out, err) {
					return
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}
			pendingChurnDeletes = remainingDeletes

			fields := strings.Fields(strings.TrimSpace(out))
			if len(fields) != 2 || len(fields[0]) != 64 || len(fields[1]) != 64 {
				dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
				recordFatal(fmt.Errorf("churn step %d produced unexpected hash output: %q", step, strings.TrimSpace(out)))
				return
			}
			churnMu.Lock()
			latestChurn = &churnState{
				step:      step,
				file1Hash: fields[0],
				file2Hash: fields[1],
			}
			churnMu.Unlock()
			churnSteps++
			time.Sleep(200 * time.Millisecond)
		}
	}()

	// -------------------------------------------------------------------------
	// Workload 3: Checkpoint writer on Node 1 & Cross-node readers on Node 2
	// -------------------------------------------------------------------------
	type durabilityEntry struct {
		path string
		hash string
	}

	var manifestMu sync.RWMutex
	manifest := make(map[string]string)
	var manifestEntries []durabilityEntry
	var writerSteps int

	if _, err := h.RunInPod(pod1Name, "default", "/bin/sh", "-c", "rm -rf /data/ckpt /tmp/ckpt_src && mkdir -p /data/ckpt /tmp/ckpt_src"); err != nil {
		t.Fatalf("Failed to initialize /data/ckpt on %s: %v", pod1Name, err)
	}

	writerStop := make(chan struct{})
	var writerWg sync.WaitGroup
	writerWg.Add(1)
	go func() {
		defer writerWg.Done()
		ckptNum := 0
		for {
			select {
			case <-writerStop:
				return
			default:
			}
			ckptNum++
			relPath := fmt.Sprintf("ckpt/f_%d.bin", ckptNum)
			fullPath := fmt.Sprintf("/data/%s", relPath)
			stepName := fmt.Sprintf("writer_ckpt_%d", ckptNum)
			writeCmd := fmt.Sprintf(`
set -e
src=/tmp/ckpt_src/current.bin
dd if=/dev/urandom of="$src" bs=4k count=4 status=none
hash=$(sha256sum "$src" | awk '{print $1}')
dd if="$src" of=%s bs=4k conv=fsync status=none
rm -f "$src"
echo "$hash"
`, fullPath)

			out, err := runInPodWithDeadline(testCtx, h, pod1Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", writeCmd)
			if err != nil {
				if handleStepError(stepName, out, err) {
					return
				}
				time.Sleep(500 * time.Millisecond)
				continue
			}

			hash := strings.TrimSpace(out)
			if len(hash) != 64 {
				dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
				recordFatal(fmt.Errorf("checkpoint writer step %s produced unexpected hash output: %q", stepName, hash))
				return
			}
			manifestMu.Lock()
			manifest[relPath] = hash
			manifestEntries = append(manifestEntries, durabilityEntry{path: relPath, hash: hash})
			manifestMu.Unlock()
			writerSteps++
			time.Sleep(300 * time.Millisecond)
		}
	}()

	var readerCheckpointSteps int
	var readerChurnSteps int

	readerStop := make(chan struct{})
	var readerWg sync.WaitGroup
	readerWg.Add(1)
	go func() {
		defer readerWg.Done()
		checkedCheckpoints := make(map[string]bool)
		for {
			select {
			case <-readerStop:
				return
			default:
			}

			// 1. Cross-node reader: read manifest files via dd & sha256sum (plain read(2), not cat #278)
			manifestMu.RLock()
			var toCheck []durabilityEntry
			for _, entry := range manifestEntries {
				if !checkedCheckpoints[entry.path] {
					toCheck = append(toCheck, entry)
				}
			}
			manifestMu.RUnlock()

			for _, entry := range toCheck {
				stepName := fmt.Sprintf("reader_check_%s", entry.path)
				readCmd := fmt.Sprintf("set -e\ndd if=/data/%s of=/tmp/reader.bin bs=4k status=none\nh=$(sha256sum /tmp/reader.bin)\necho \"${h%% *}\"", entry.path)
				out, err := runInPodWithDeadline(testCtx, h, pod2Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", readCmd)
				if err != nil {
					if handleStepError(stepName, out, err) {
						return
					}
					continue
				}
				gotHash := strings.TrimSpace(out)
				if gotHash != entry.hash {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					recordFatal(fmt.Errorf("Invariant 3 violated (Cross-node durability): %s expected %s, got %s", entry.path, entry.hash, gotHash))
					return
				}
				checkedCheckpoints[entry.path] = true
				readerCheckpointSteps++
			}

			// 2. Cross-node reader: verify committed churn tree against recorded expected state
			churnMu.Lock()
			snapChurn := latestChurn
			if snapChurn != nil {
				churnVerifyingStep = snapChurn.step
			}
			churnMu.Unlock()

			if snapChurn != nil {
				stepName := fmt.Sprintf("reader_churn_verify_step_%d", snapChurn.step)
				checkDir := fmt.Sprintf("/data/churn/dir_%d", snapChurn.step)
				f1Path := checkDir + "/file1.bin"
				f2Path := checkDir + "/sub/file2_renamed.bin"
				expectedF1 := snapChurn.file1Hash
				expectedF2 := snapChurn.file2Hash

				verifyCmd := fmt.Sprintf(`
set -e
stat %s >/dev/null
[ -d %s ]
h1=$(sha256sum %s) && h1=${h1%% *}
h2=$(sha256sum %s) && h2=${h2%% *}
echo "$h1 $h2"
`, checkDir, checkDir, f1Path, f2Path)

				out, err := runInPodWithDeadline(testCtx, h, pod2Name, stepName, stepDeadline, tracker, "/bin/sh", "-c", verifyCmd)
				churnMu.Lock()
				churnVerifyingStep = 0
				churnMu.Unlock()
				if err == nil {
					fields := strings.Fields(strings.TrimSpace(out))
					if len(fields) == 2 {
						if expectedF1 != "" && fields[0] != expectedF1 {
							dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
							recordFatal(fmt.Errorf("Invariant 3 / Churn verification failed: %s expected hash %s, got %s", f1Path, expectedF1, fields[0]))
							return
						}
						if expectedF2 != "" && fields[1] != expectedF2 {
							dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
							recordFatal(fmt.Errorf("Invariant 3 / Churn verification failed: %s expected hash %s, got %s", f2Path, expectedF2, fields[1]))
							return
						}
						readerChurnSteps++
					} else if handleStepError(stepName, out, fmt.Errorf("unexpected churn verify output (%d fields)", len(fields))) {
						return
					}
				} else if handleStepError(stepName, out, err) {
					return
				}
			}

			time.Sleep(500 * time.Millisecond)
		}
	}()

	// -------------------------------------------------------------------------
	// Disruption Schedule
	// -------------------------------------------------------------------------
	t.Logf("Starting disruption schedule for %v...", duration)

	streamCount := countDistinctControllerReplicationStreams(h)

	const (
		// 15s is long enough to outlast short transient retries and exercise
		// sustained object store unavailability across concurrent workloads,
		// while staying below DefaultRPCTimeout (30s) so in-flight RPCs pause
		// and recover instead of returning EIO to fsx by design.
		objectStoreOutageDuration = 15 * time.Second
		objectStoreOutageInterval = 240 * time.Second
		// 10s scaled to 0 plus controller pod startup (~5-10s) stays below
		// DefaultRPCTimeout (30s) so fsx survives the outage as a pause
		// (outages exceeding 30s are covered by TestObjectFSControllerOutageE2E).
		controllerOutageDuration    = 10 * time.Second
		packCompactionMaxInputBytes = 1 << 20
		packCompactionTargetBytes   = 64 << 20
		packCompactionInterval      = 180 * time.Second
	)

	nextWalBufferKill := runStart.Add(45 * time.Second) // offset from controller kills
	nextControllerKill := runStart.Add(120 * time.Second)
	objectStoreOutageInitialDelay := 165 * time.Second
	if maxDelay := duration / 4; maxDelay < objectStoreOutageInitialDelay {
		objectStoreOutageInitialDelay = maxDelay
	}
	nextObjectStoreOutage := runStart.Add(objectStoreOutageInitialDelay)
	packCompactionInitialDelay := 75 * time.Second
	if maxDelay := duration / 5; maxDelay < packCompactionInitialDelay {
		packCompactionInitialDelay = maxDelay
	}
	nextPackCompaction := runStart.Add(packCompactionInitialDelay)
	outageTriggerTime := runStart.Add(duration / 3)
	snapshotTriggerTime := runStart.Add(duration / 2)
	outageDone := false
	snapshotDone := false
	compactionsRun := 0
	compactionsMerged := 0
	uploadedSyncPacks := 0
	uploadLogMarker := "ObjectFS volume " + volumeID + " uploaded sealed pack "
	countUploadedSyncPacks := func(logs string) {
		uploadedSyncPacks += strings.Count(logs, uploadLogMarker)
	}

	disruptionTicker := time.NewTicker(1 * time.Second)
	defer disruptionTicker.Stop()

disruptionLoop:
	for time.Now().Before(runDeadline) {
		select {
		case <-testCtx.Done():
			break disruptionLoop
		case now := <-disruptionTicker.C:
			if testCtx.Err() != nil {
				break disruptionLoop
			}

			// Disruption 5: Mid-run snapshot
			if !snapshotDone && now.After(snapshotTriggerTime) {
				snapshotDone = true
				t.Logf("[%s] DISRUPTION: Creating mid-run snapshot via objectfsctl", now.Format("15:04:05"))
				snapOut, snapErr := h.RunInPod("objectfs-admin-pod", "default", "objectfsctl", "--server", "objectfs-controller:50051", "snapshots", "create", volumeID)
				if snapErr != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Failed to create mid-run snapshot: %v (out: %s)", snapErr, snapOut)
				}
				t.Logf("[%s] Mid-run snapshot created: %s", time.Now().Format("15:04:05"), strings.TrimSpace(snapOut))
			}

			// Disruption 6: Pack compaction (merges neighbouring small packs
			// and deletes inputs once the output is verified).
			if now.After(nextPackCompaction) {
				compactStart := time.Now()
				compactOutput, compactErr := h.RunInPod(
					"objectfs-admin-pod", "default",
					"objectfsctl", "--server", "objectfs-controller:50051",
					"blobs", "compact",
					"--volume", volumeID,
					"--max-input-pack-bytes", strconv.Itoa(packCompactionMaxInputBytes),
					"--target-pack-bytes", strconv.Itoa(packCompactionTargetBytes),
				)
				if compactErr != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Failed to compact packs: %v (out: %s)", compactErr, strings.TrimSpace(compactOutput))
				}
				compactSummary, outputPack := summarizeCompactPacksOutput(compactOutput)
				compactionsRun++
				if outputPack != "" {
					wantPrefix := "packs/" + volumeID + "/"
					if !strings.HasPrefix(outputPack, wantPrefix) {
						dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
						t.Fatalf("Compacted output pack %q does not have expected prefix %q", outputPack, wantPrefix)
					}
					compactionsMerged++
				}
				t.Logf("[%s] DISRUPTION: Pack compaction completed in %v: %s",
					time.Now().Format("15:04:05"),
					time.Since(compactStart).Round(time.Millisecond),
					compactSummary,
				)
				nextPackCompaction = time.Now().Add(packCompactionInterval)
				continue
			}

			// Disruption 4: Object store outage (fakes3 503) with a stream server
			// restart inside it.
			// Checked before the higher-frequency controller/wal-buffer kills so they
			// cannot starve this rarer disruption.
			// Counts as an outage window for the hang detector because in-flight
			// Fsync and read/punch RPCs pause until the object store and stream
			// server recover.
			if now.After(nextObjectStoreOutage) && time.Until(runDeadline) > objectStoreOutageDuration+30*time.Second {
				t.Logf("[%s] DISRUPTION: Starting %v object store outage via fakes3 (starting outage window)", time.Now().Format("15:04:05"), objectStoreOutageDuration)
				tracker.StartOutage()
				outageURL := fmt.Sprintf("http://fakes3.default.svc:9000/_fakes3/outage?duration=%s", objectStoreOutageDuration)
				out, err := runInPodWithDeadline(testCtx, h, pod1Name, "start_fakes3_outage", 30*time.Second, nil, "wget", "-q", "-O", "-", "--post-data=", outageURL)
				if err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Failed to start fakes3 outage: %v (out: %s)", err, strings.TrimSpace(out))
				}
				outageEnd := time.Now().Add(objectStoreOutageDuration)
				t.Logf("[%s] DISRUPTION: fakes3 outage active (remaining: %s)", time.Now().Format("15:04:05"), strings.TrimSpace(out))

				// Wait ~1/3 into the outage so local-only WAL records accumulate while
				// still leaving time for kubelet teardown and data-dir lock handoff so
				// the replacement wal-buffer-0 starts while fakes3 is still returning 503.
				killDelay := objectStoreOutageDuration / 3
				killTimer := time.NewTimer(killDelay)
				select {
				case <-testCtx.Done():
					killTimer.Stop()
					break disruptionLoop
				case <-killTimer.C:
				}

				saveStreamServer("before-kill-during-object-store-outage")
				sessionsBeforeKill := countControllerReplicationSessions(h)
				streamCount = countDistinctControllerReplicationStreams(h)
				oldWalUID := getPodUID("wal-buffer-0", "default")
				checkContainers("before wal-buffer kill during object store outage")
				t.Logf("[%s] DISRUPTION: Force-killing wal-buffer-0 during object store outage (~%v remaining)",
					time.Now().Format("15:04:05"), time.Until(outageEnd).Round(time.Millisecond))
				h.RunCommand("kubectl", "delete", "pod", "wal-buffer-0", "-n", "default", "--force", "--grace-period=0")

				// Per #793/#847, wal-buffer retries startup with back-off while the
				// object store is unavailable and serves nothing until the store
				// recovers, so let the outage end before waiting for readiness.
				if remaining := time.Until(outageEnd); remaining > 0 {
					remainingTimer := time.NewTimer(remaining)
					select {
					case <-testCtx.Done():
						remainingTimer.Stop()
						break disruptionLoop
					case <-remainingTimer.C:
					}
				}
				t.Logf("[%s] DISRUPTION: Object store outage ended; waiting for wal-buffer-0 and fsync recovery", time.Now().Format("15:04:05"))

				recoveryStart := time.Now()
				if err := waitForNewPodReady(t, h, "wal-buffer-0", "default", oldWalUID, 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("WAL Buffer failed to recover after kill during object store outage: %v", err)
				}
				if err := h.WaitForStatefulSet("wal-buffer", "default", 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("WAL Buffer failed to recover after kill during object store outage: %v", err)
				}
				recordKill("wal-buffer-0", "wal-buffer")
				checkContainers("after wal-buffer recovery from object store outage")
				waitForControllerReplicationSessionIncrease(t, h, sessionsBeforeKill, streamCount, 2*time.Minute)

				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Fsync recovery probe failed after object store outage: %v", err)
				}
				tracker.EndOutage(5 * time.Second)
				t.Logf("[%s] DISRUPTION: Object store outage (with wal-buffer-0 restart) recovered in %v (fsync probe %v; 5s recovery window bounded)",
					time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))

				nextObjectStoreOutage = time.Now().Add(objectStoreOutageInterval)
				continue
			}

			// Disruption 3: Outage (scale controller to 0 briefly, staying within
			// DefaultRPCTimeout once pod restart time is included).
			// Checked before controller/wal-buffer kills so they cannot starve it.
			if !outageDone && now.After(outageTriggerTime) {
				outageDone = true
				countUploadedSyncPacks(h.GetPodLogsByName("objectfs-controller-0", "default"))
				saveController("before-scale-to-zero")
				oldUID := getPodUID("objectfs-controller-0", "default")
				t.Logf("[%s] DISRUPTION: Scaling objectfs-controller to 0 for %v (starting outage window)", time.Now().Format("15:04:05"), controllerOutageDuration)
				checkContainers("before controller scale-to-zero")
				tracker.StartOutage()
				h.RunCommand("kubectl", "scale", "statefulset", "objectfs-controller", "-n", "default", "--replicas=0")
				scaleOutageTimer := time.NewTimer(controllerOutageDuration)
				select {
				case <-testCtx.Done():
					scaleOutageTimer.Stop()
					break disruptionLoop
				case <-scaleOutageTimer.C:
				}
				t.Logf("[%s] DISRUPTION: Scaling objectfs-controller back to 1", time.Now().Format("15:04:05"))
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "scale", "statefulset", "objectfs-controller", "-n", "default", "--replicas=1")
				if err := waitForNewPodReady(t, h, "objectfs-controller-0", "default", oldUID, 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("ObjectFS Controller failed to recover from scale to 0: %v", err)
				}
				if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("ObjectFS Controller failed to recover from scale to 0: %v", err)
				}
				recordKill("objectfs-controller-0", "objectfs-controller")
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Fsync recovery probe failed after controller scale to 0: %v", err)
				}
				tracker.EndOutage(5 * time.Second)
				t.Logf("[%s] DISRUPTION: Controller scale-to-0 outage recovered in %v (fsync probe %v; 5s recovery window bounded)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				saveNodeDaemons("after-controller-scale-to-zero")
				continue
			}

			// Disruption 1: Force-kill objectfs-controller-0 (~90s)
			if now.After(nextControllerKill) {
				countUploadedSyncPacks(h.GetPodLogsByName("objectfs-controller-0", "default"))
				saveController("before-kill")
				t.Logf("[%s] DISRUPTION: Force-killing objectfs-controller-0", time.Now().Format("15:04:05"))
				oldUID := getPodUID("objectfs-controller-0", "default")
				checkContainers("before controller kill")
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "delete", "pod", "objectfs-controller-0", "-n", "default", "--force", "--grace-period=0")
				if err := waitForNewPodReady(t, h, "objectfs-controller-0", "default", oldUID, 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("ObjectFS Controller failed to recover after kill: %v", err)
				}
				if err := h.WaitForStatefulSet("objectfs-controller", "default", 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("ObjectFS Controller failed to recover after kill: %v", err)
				}
				recordKill("objectfs-controller-0", "objectfs-controller")
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Fsync recovery probe failed after controller kill: %v", err)
				}
				t.Logf("[%s] DISRUPTION: objectfs-controller-0 recovered in %v (fsync probe %v)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				saveNodeDaemons("after-controller-kill")
				nextControllerKill = time.Now().Add(90 * time.Second)
				continue
			}

			// Disruption 2: Force-kill wal-buffer-0 (~120s, offset)
			if now.After(nextWalBufferKill) {
				saveStreamServer("before-kill")
				t.Logf("[%s] DISRUPTION: Force-killing wal-buffer-0", time.Now().Format("15:04:05"))
				sessionsBeforeKill := countControllerReplicationSessions(h)
				streamCount = countDistinctControllerReplicationStreams(h)
				oldWalUID := getPodUID("wal-buffer-0", "default")
				checkContainers("before wal-buffer kill")
				recoveryStart := time.Now()
				h.RunCommand("kubectl", "delete", "pod", "wal-buffer-0", "-n", "default", "--force", "--grace-period=0")
				if err := waitForNewPodReady(t, h, "wal-buffer-0", "default", oldWalUID, 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("WAL Buffer failed to recover after kill: %v", err)
				}
				if err := h.WaitForStatefulSet("wal-buffer", "default", 2*time.Minute); err != nil {
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("WAL Buffer failed to recover after kill: %v", err)
				}
				recordKill("wal-buffer-0", "wal-buffer")
				waitForControllerReplicationSessionIncrease(t, h, sessionsBeforeKill, streamCount, 2*time.Minute)
				probeDuration, err := waitForFsyncRecovery(testCtx, t, h, pod1Name, 2*time.Minute)
				if err != nil {
					if testCtx.Err() != nil {
						break disruptionLoop
					}
					dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
					t.Fatalf("Fsync recovery probe failed after wal-buffer kill: %v", err)
				}
				t.Logf("[%s] DISRUPTION: wal-buffer-0 recovered in %v (fsync probe %v)", time.Now().Format("15:04:05"), time.Since(recoveryStart).Round(time.Millisecond), probeDuration.Round(time.Millisecond))
				nextWalBufferKill = time.Now().Add(120 * time.Second)
				continue
			}
		}
	}

	fatalErrMu.Lock()
	if fatalErr != nil {
		t.Logf("Torture workload stopped early by fatal error (%v); shutting down workloads...", fatalErr)
	} else {
		t.Logf("Torture workload duration completed; shutting down workloads and verifying invariants...")
	}
	fatalErrMu.Unlock()
	close(churnStop)
	close(writerStop)
	close(readerStop)
	churnWg.Wait()
	writerWg.Wait()
	readerWg.Wait()

	checkContainers("after workloads stopped")
	t.Logf("Container restart check passed (controller kills=%d, wal-buffer kills=%d)",
		injectedKills[containerKey{pod: "objectfs-controller-0", container: "objectfs-controller"}],
		injectedKills[containerKey{pod: "wal-buffer-0", container: "wal-buffer"}])

	if fatalErr != nil {
		t.Fatalf("%v", fatalErr)
	}
	if compactionsRun > 0 && compactionsMerged == 0 {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Expected pack compaction to merge packs for volume %s across %d pass(es), but 0 packs were merged", volumeID, compactionsRun)
	}

	// Wait for all fsx instances to finish their --duration cleanly and check Invariant 2.
	t.Logf("Waiting for fsx processes on all nodes to finish and checking Invariant 2...")
	waitDeadline := time.Now().Add(stepDeadline)
	var fsxFailures []string
	for _, instance := range fsxList {
		exitCode, hasExitCode, hung := waitForFsxExit(h, instance, waitDeadline)
		if hung {
			if _, err := h.RunInPod(instance.pod, "default", "/bin/sh", "-c", fmt.Sprintf("kill -KILL $(cat %s 2>/dev/null) 2>/dev/null || true", instance.pidFile())); err != nil {
				t.Logf("Warning: failed to force-kill hung fsx %s on %s: %v", instance.name, instance.pod, err)
			}
		}
		logOutput := readOptionalPodFile(t, h, instance.pod, instance.logFile())
		recordFsxArtifact(instance.logFile(), logOutput)

		exitDescription := "unknown"
		if hasExitCode {
			exitDescription = strconv.Itoa(exitCode)
		} else if hung {
			exitDescription = "hung"
		}
		ranToEnd := hasExitCode && exitCode == 0
		t.Logf("fsx summary: instance=%s pod=%s seed=%d exit=%s ran_to_end=%t last=%q",
			instance.name, instance.pod, instance.seed, exitDescription, ranToEnd, lastLines(logOutput, 1))
		if !ranToEnd {
			operationsDump := readOptionalPodFile(t, h, instance.pod, instance.operationsFile())
			recordFsxArtifact(instance.operationsFile(), operationsDump)
			if errorBlock := fsxErrorBlock(logOutput); errorBlock != "" {
				t.Logf("fsx error block (%s, %s, seed=%d, file=%s, exit=%s):\n%s",
					instance.name, instance.pod, instance.seed, instance.fileName, exitDescription, errorBlock)
			}
			fsxFailures = append(fsxFailures, formatFsxFailureDetail(instance, exitDescription, logOutput, operationsDump))
		}
	}
	fsxArtifactsSaved = true
	if len(savedFsxLogs) > 0 {
		t.Logf("[%s] Saved %d fsx artifact(s) to %s", time.Now().Format("15:04:05"), len(savedFsxLogs), tortureFsxLogDirectory(h.GetGitRoot()))
	}
	if len(fsxFailures) > 0 {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 2 violated (%d/%d fsx instances did not run to the end and exit 0):\n%s",
			len(fsxFailures), len(fsxList), strings.Join(fsxFailures, "\n\n"))
	}
	t.Logf("Invariant 2: PASS (all %d fsx instances ran to the end and exited 0)", len(fsxList))

	// Run explicit sync on both pods to ensure all written dirty buffers and metadata are committed
	t.Logf("Flushing and syncing filesystems on both worker nodes...")
	if out, err := runInPodWithDeadline(testCtx, h, pod1Name, "final_sync_pod1", stepDeadline, nil, "sync", "/data"); err != nil {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 1 violated: final sync on %s failed: %v (out: %s)", pod1Name, err, out)
	}
	if out, err := runInPodWithDeadline(testCtx, h, pod2Name, "final_sync_pod2", stepDeadline, nil, "sync", "/data"); err != nil {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 1 violated: final sync on %s failed: %v (out: %s)", pod2Name, err, out)
	}

	// -------------------------------------------------------------------------
	// Invariant 4: Bounded failure during outages (EIO only during outage window)
	// and shell workload progress
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 4 (Bounded failure during outages and shell workload progress)...")
	t.Logf("Shell workload summary: churn=%d writer=%d reader_checkpoints=%d reader_churn=%d eio_during_outage=%d unexpected_errors=%d",
		churnSteps, writerSteps, readerCheckpointSteps, readerChurnSteps, tracker.eioDuringOutage, len(tracker.unexpectedErrors))
	if len(tracker.unexpectedErrors) > 0 {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 4 violated: observed %d unexpected shell workload errors:\n%s",
			len(tracker.unexpectedErrors), strings.Join(tracker.unexpectedErrors, "\n"))
	}
	minSteps := max(1, int(duration/time.Minute))
	if churnSteps < minSteps || writerSteps < minSteps || readerCheckpointSteps < minSteps || readerChurnSteps < minSteps {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 4 violated: shell workload progress below minimum %d for %v (churn=%d, writer=%d, reader_checkpoints=%d, reader_churn=%d)",
			minSteps, duration, churnSteps, writerSteps, readerCheckpointSteps, readerChurnSteps)
	}
	t.Logf("Invariant 4: PASS (all errors strictly EIO within outage windows; all shell workloads met progress minimum)")

	// -------------------------------------------------------------------------
	// Take final snapshot and create fresh mount verifier pod
	// -------------------------------------------------------------------------
	t.Logf("Creating final snapshot at end of torture run...")
	finalSnapOut, err := h.RunInPod("objectfs-admin-pod", "default", "objectfsctl", "--server", "objectfs-controller:50051", "snapshots", "create", volumeID)
	if err != nil {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Failed to create final snapshot: %v (out: %s)", err, finalSnapOut)
	}
	t.Logf("Final snapshot: %s", strings.TrimSpace(finalSnapOut))

	verifierPodName := "torture-fresh-mount-verifier"
	verifierPodYaml := fmt.Sprintf(`
apiVersion: v1
kind: Pod
metadata:
  name: %s
spec:
  nodeSelector:
    kubernetes.io/hostname: %s
  containers:
    - name: app
      image: alpine
      command: ["/bin/sh", "-c", "sleep 3600"]
      volumeMounts:
        - name: data
          mountPath: /data
  volumes:
    - name: data
      csi:
        driver: objectfs.labs.gke.io
        volumeAttributes:
          volumeID: %s
`, verifierPodName, node2, volumeID)

	t.Logf("Deploying fresh cross-node verifier pod on %s", node2)
	h.KubectlApplyContent(verifierPodName, verifierPodYaml)
	if err := h.WaitForPodReady(verifierPodName, "default", 2*time.Minute); err != nil {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Verifier pod failed to start: %v", err)
	}

	// -------------------------------------------------------------------------
	// Invariant 3: Durability across restarts and fresh cross-node mount
	// (Note: snapshot restore is pending a restore RPC/dataSource path, tracked in #320)
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 3 (Durability across acknowledged writes on fresh cross-node mount; snapshot restore path pending #320)...")
	manifestMu.RLock()
	manifestCopy := make(map[string]string)
	for k, v := range manifest {
		manifestCopy[k] = v
	}
	manifestMu.RUnlock()

	durabilityChecked := 0
	for relPath, expectedHash := range manifestCopy {
		checkCmd := fmt.Sprintf("dd if=/data/%s of=/tmp/durability.bin bs=4k status=none && sha256sum /tmp/durability.bin | awk '{print $1}'", relPath)
		out, err := runInPodWithDeadline(testCtx, h, verifierPodName, "durability_verify_"+relPath, stepDeadline, nil, "/bin/sh", "-c", checkCmd)
		if err != nil {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Invariant 3 violated: failed to read %s on verifier pod: %v", relPath, err)
		}
		gotHash := strings.TrimSpace(out)
		if gotHash != expectedHash {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Invariant 3 violated: file %s hash mismatch on fresh mount: expected %s, got %s", relPath, expectedHash, gotHash)
		}
		durabilityChecked++
	}
	if durabilityChecked == 0 {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 3 violated: verified 0 checkpointed files on fresh cross-node mount")
	}
	t.Logf("Invariant 3: PASS (%d checkpointed files verified with exact matching hashes on fresh cross-node mount; snapshot restore path pending #320)", durabilityChecked)

	// -------------------------------------------------------------------------
	// Invariant 5: No silent divergence (byte-identical tree across nodes and verifier)
	// -------------------------------------------------------------------------
	t.Logf("Checking Invariant 5 (No silent divergence)...")

	treeHashCmd := "/bin/sh -c 'find /data -type f | sort | xargs sha256sum | sha256sum | awk \"{print \\$1}\"'"
	hashPod1, err1 := runInPodWithDeadline(testCtx, h, pod1Name, "tree_hash_pod1", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)
	hashPod2, err2 := runInPodWithDeadline(testCtx, h, pod2Name, "tree_hash_pod2", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)
	hashVerifier, err3 := runInPodWithDeadline(testCtx, h, verifierPodName, "tree_hash_verifier", stepDeadline, nil, "/bin/sh", "-c", treeHashCmd)

	if err1 != nil || err2 != nil || err3 != nil {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Failed to calculate tree hashes: err1=%v, err2=%v, err3=%v", err1, err2, err3)
	}

	h1 := strings.TrimSpace(hashPod1)
	h2 := strings.TrimSpace(hashPod2)
	hV := strings.TrimSpace(hashVerifier)
	t.Logf("Recursive file tree hashes: Node 1=%s, Node 2=%s, Fresh Mount Verifier=%s", h1, h2, hV)

	if h1 != h2 || h2 != hV {
		dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
		t.Fatalf("Invariant 5 violated: silent tree divergence detected: Node 1=%s, Node 2=%s, Verifier=%s", h1, h2, hV)
	}
	t.Logf("Invariant 5: PASS (no unexpected container restarts and tree hashes are byte-identical across all nodes and fresh mount verifier; snapshot restore path pending #320)")

	countUploadedSyncPacks(h.GetPodLogsByName("objectfs-controller-0", "default"))
	if compactionsMerged > 0 {
		remainingPacks, err := countVolumePacks(testCtx, h, pod1Name, volumeID)
		if err != nil {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Failed to count packs under packs/%s/: %v", volumeID, err)
		}
		t.Logf("Pack compaction: %d packs remaining under packs/%s/ after %d sync pack uploads (%d/%d passes merged)",
			remainingPacks, volumeID, uploadedSyncPacks, compactionsMerged, compactionsRun)
		if remainingPacks >= uploadedSyncPacks {
			dumpAllDiagnosticLogs(t, h, pod1Name, pod2Name)
			t.Fatalf("Expected fewer packs under packs/%s/ (%d) than sync pack uploads (%d) after %d compaction pass(es)",
				volumeID, remainingPacks, uploadedSyncPacks, compactionsMerged)
		}
	}

	t.Logf("================================================================================")
	t.Logf("ALL 5 INVARIANTS PASSED! ObjectFS Torture E2E Test SUCCESSFUL")
	t.Logf("================================================================================")
}
