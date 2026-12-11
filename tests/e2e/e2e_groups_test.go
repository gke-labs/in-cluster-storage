// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package e2e

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/yaml"
)

func findE2ETestFunctions(t *testing.T, dir string) (map[string]*ast.FuncDecl, *token.FileSet) {
	t.Helper()
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		// Only check Go test files, excluding this test itself. Non-e2e tests in this package must live in that file.
		name := fi.Name()
		return strings.HasSuffix(name, "_test.go") && name != "e2e_groups_test.go"
	}, parser.ParseComments)
	if err != nil {
		t.Fatalf("failed to parse directory %s: %v", dir, err)
	}

	tests := make(map[string]*ast.FuncDecl)
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				fn, ok := decl.(*ast.FuncDecl)
				if !ok {
					continue
				}
				if strings.HasPrefix(fn.Name.Name, "Test") && fn.Name.Name != "TestMain" {
					tests[fn.Name.Name] = fn
				}
			}
		}
	}
	return tests, fset
}

func inspectRequireE2EGroup(fn *ast.FuncDecl) (group string, err error) {
	if fn.Body == nil || len(fn.Body.List) == 0 {
		return "", fmt.Errorf("function has an empty body")
	}

	// Verify that the first statement is a call to requireE2EGroup
	var firstCall *ast.CallExpr
	if exprStmt, ok := fn.Body.List[0].(*ast.ExprStmt); ok {
		if call, ok := exprStmt.X.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == "requireE2EGroup" {
				firstCall = call
			}
		}
	}
	if firstCall == nil {
		return "", fmt.Errorf("must call requireE2EGroup as its first statement")
	}

	// Count all calls to requireE2EGroup in the function body
	callCount := 0
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if ident, ok := call.Fun.(*ast.Ident); ok && ident.Name == "requireE2EGroup" {
				callCount++
			}
		}
		return true
	})
	if callCount != 1 {
		return "", fmt.Errorf("calls requireE2EGroup %d times; must be called exactly once", callCount)
	}

	// Verify argument to requireE2EGroup(t, "<group>")
	if len(firstCall.Args) != 2 {
		return "", fmt.Errorf("requireE2EGroup expected 2 arguments, got %d", len(firstCall.Args))
	}
	lit, ok := firstCall.Args[1].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", fmt.Errorf("requireE2EGroup group argument must be a string literal")
	}
	val, err := strconv.Unquote(lit.Value)
	if err != nil || val == "" {
		return "", fmt.Errorf("requireE2EGroup group argument must be a non-empty string literal")
	}

	return val, nil
}

func TestE2EGroups_NoDrift(t *testing.T) {
	tests, _ := findE2ETestFunctions(t, ".")
	if len(tests) == 0 {
		t.Fatal("no E2E tests found in tests/e2e")
	}

	repoRoot := filepath.Join("..", "..")
	groups := make(map[string]bool)

	for testName, fn := range tests {
		grp, err := inspectRequireE2EGroup(fn)
		if err != nil {
			t.Errorf("test %s: %v", testName, err)
			continue
		}
		groups[grp] = true
	}

	// Every non-core group must have a dev/ci/presubmits/ap-e2e-<group> or dev/ci/periodics/ap-<group> script
	for grp := range groups {
		if grp == "core" {
			continue
		}
		presubmitScript := filepath.Join(repoRoot, "dev", "ci", "presubmits", "ap-e2e-"+grp)
		periodicScript := filepath.Join(repoRoot, "dev", "ci", "periodics", "ap-"+grp)
		_, errPre := os.Stat(presubmitScript)
		_, errPer := os.Stat(periodicScript)
		if os.IsNotExist(errPre) && os.IsNotExist(errPer) {
			t.Errorf("group %q has no matching script (expected %s or %s)", grp, presubmitScript, periodicScript)
		}
	}
}

func checkScriptNoRunFlag(data []byte) error {
	// Join escaped newlines so multi-line shell commands are evaluated as full invocations
	fullCommands := strings.ReplaceAll(string(data), "\\\n", " ")
	for _, line := range strings.Split(fullCommands, "\n") {
		// Strip comments so innocent comments mentioning -run do not trigger a false positive
		if idx := strings.Index(line, "#"); idx >= 0 {
			line = line[:idx]
		}
		trimmed := strings.TrimSpace(line)
		if strings.Contains(trimmed, "go test") && strings.Contains(trimmed, "-run") {
			return fmt.Errorf("go test invocation must not contain -run list (%s); sharding is controlled by OBJECTFS_E2E_GROUP", trimmed)
		}
	}
	return nil
}

func TestE2EScripts_NoRunLists(t *testing.T) {
	repoRoot := filepath.Join("..", "..")
	scriptDirs := []string{
		filepath.Join(repoRoot, "dev", "ci", "presubmits"),
		filepath.Join(repoRoot, "dev", "ci", "periodics"),
	}

	for _, dir := range scriptDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("failed to read dir %s: %v", dir, err)
		}
		for _, e := range entries {
			if !strings.HasPrefix(e.Name(), "ap-e2e") && !strings.HasPrefix(e.Name(), "ap-torture") {
				continue
			}
			scriptPath := filepath.Join(dir, e.Name())
			data, err := os.ReadFile(scriptPath)
			if err != nil {
				t.Fatalf("failed to read %s: %v", scriptPath, err)
			}
			if err := checkScriptNoRunFlag(data); err != nil {
				t.Errorf("script %s: %v", scriptPath, err)
			}
			if strings.Contains(string(data), "gotestsum@") {
				t.Errorf("script %s contains gotestsum@ literal; gotestsum must be invoked via tools module", scriptPath)
			}
		}
	}
}

func TestE2EGroups_DriftGuardDetection(t *testing.T) {
	cases := []struct {
		name      string
		code      string
		wantErr   string
		wantGroup string
	}{
		{
			name: "valid core",
			code: `package test
func TestValid(t *testing.T) {
	requireE2EGroup(t, "core")
}`,
			wantGroup: "core",
		},
		{
			name: "valid multinode",
			code: `package test
func TestValidMulti(t *testing.T) {
	requireE2EGroup(t, "multinode")
}`,
			wantGroup: "multinode",
		},
		{
			name: "missing requireE2EGroup",
			code: `package test
func TestMissing(t *testing.T) {
	t.Log("no gating")
}`,
			wantErr: "must call requireE2EGroup as its first statement",
		},
		{
			name: "not first statement",
			code: `package test
func TestNotFirst(t *testing.T) {
	t.Log("hello")
	requireE2EGroup(t, "core")
}`,
			wantErr: "must call requireE2EGroup as its first statement",
		},
		{
			name: "multiple calls",
			code: `package test
func TestMultiple(t *testing.T) {
	requireE2EGroup(t, "core")
	requireE2EGroup(t, "core")
}`,
			wantErr: "calls requireE2EGroup 2 times; must be called exactly once",
		},
		{
			name: "non-literal argument first",
			code: `package test
func TestNonLit(t *testing.T) {
	requireE2EGroup(t, someVar)
}`,
			wantErr: "requireE2EGroup group argument must be a string literal",
		},
		{
			name: "empty string argument",
			code: `package test
func TestEmptyStr(t *testing.T) {
	requireE2EGroup(t, "")
}`,
			wantErr: "requireE2EGroup group argument must be a non-empty string literal",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fset := token.NewFileSet()
			file, err := parser.ParseFile(fset, "test.go", tc.code, 0)
			if err != nil {
				t.Fatalf("failed to parse test code: %v", err)
			}
			fn := file.Decls[0].(*ast.FuncDecl)
			grp, err := inspectRequireE2EGroup(fn)
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.wantErr)
				}
				if !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErr, err)
				}
			} else {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if grp != tc.wantGroup {
					t.Fatalf("expected group %q, got %q", tc.wantGroup, grp)
				}
			}
		})
	}

	// Verify checkScriptNoRunFlag ignores innocent comments with -run and detects actual go test -run invocations
	scriptCases := []struct {
		name    string
		script  string
		wantErr bool
	}{
		{
			name: "innocent comment with -run",
			script: `#!/bin/bash
# Note: we previously used -run '^(TestFoo)$' here
RUN_E2E=1 go test -v -count=1 -timeout 15m -json ./tests/e2e/ | tee out.json
`,
			wantErr: false,
		},
		{
			name: "inline comment with -run",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 -timeout 15m -json ./tests/e2e/ # formerly had -run
`,
			wantErr: false,
		},
		{
			name: "actual go test with -run flag",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 -timeout 15m -run '^(TestFoo)$' -json ./tests/e2e/
`,
			wantErr: true,
		},
		{
			name: "actual go test with multiline -run flag",
			script: `#!/bin/bash
RUN_E2E=1 go test -v -count=1 \
  -timeout 15m \
  -run '^(TestFoo)$' \
  -json ./tests/e2e/
`,
			wantErr: true,
		},
	}

	for _, sc := range scriptCases {
		t.Run("script_"+sc.name, func(t *testing.T) {
			err := checkScriptNoRunFlag([]byte(sc.script))
			if sc.wantErr && err == nil {
				t.Fatalf("expected error for script %q, got nil", sc.name)
			}
			if !sc.wantErr && err != nil {
				t.Fatalf("unexpected error for script %q: %v", sc.name, err)
			}
		})
	}
}

func TestNoCommittedPrivateKeys(t *testing.T) {
	repoRoot := filepath.Clean(filepath.Join(".", "..", ".."))

	err := filepath.Walk(repoRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if info.Name() == ".git" || info.Name() == ".build" || info.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}

		if strings.HasSuffix(path, ".key") {
			t.Errorf("found private key file committed to repository: %s", path)
		}

		if strings.HasSuffix(path, ".pem") {
			data, readErr := os.ReadFile(path)
			if readErr == nil && strings.Contains(string(data), "PRIVATE KEY") {
				t.Errorf("found PEM file containing private key committed to repository: %s", path)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking repo: %v", err)
	}
}

func TestRBAC_TLSInitSecurity(t *testing.T) {
	manifestPath := filepath.Clean(filepath.Join(".", "..", "..", "k8s", "objectfs.yaml"))
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", manifestPath, err)
	}
	content := string(data)

	// Verify certsigner Job runs under dedicated serviceAccountName: objectfs-certsigner
	if !strings.Contains(content, "serviceAccountName: objectfs-certsigner") {
		t.Errorf("objectfs-certsigner Job must run under dedicated serviceAccountName: objectfs-certsigner")
	}

	// Verify controller does not have secret write privileges
	docs := strings.Split(content, "---")
	for _, doc := range docs {
		if strings.Contains(doc, "kind: Role") || strings.Contains(doc, "kind: ClusterRole") {
			if strings.Contains(doc, "name: objectfs-controller") {
				if strings.Contains(doc, "resources: [\"secrets\"]") || strings.Contains(doc, "\"secrets\"") {
					t.Errorf("controller role must not grant permissions on secrets")
				}
			}
		}
		// Verify node daemon DaemonSet never mounts the server secret
		if strings.Contains(doc, "kind: DaemonSet") && strings.Contains(doc, "name: objectfs-node-daemon") {
			if strings.Contains(doc, "objectfs-controller-server") {
				t.Errorf("objectfs-node-daemon DaemonSet must not mount objectfs-controller-server")
			}
			if !strings.Contains(doc, "objectfs-node-daemon-client") {
				t.Errorf("objectfs-node-daemon DaemonSet must mount objectfs-node-daemon-client")
			}
		}
		// Verify controller StatefulSet never mounts the admin client secret
		if strings.Contains(doc, "kind: StatefulSet") && strings.Contains(doc, "name: objectfs-controller") {
			if strings.Contains(doc, "objectfs-admin-client") {
				t.Errorf("objectfs-controller StatefulSet must not mount objectfs-admin-client")
			}
		}
	}
}

func TestSharedClusterSystemPodRetention(t *testing.T) {
	cases := []struct {
		podName  string
		isSystem bool
	}{
		{"fakes3-6dc78bc8bd-abcde", true},
		{"objectfs-controller-0", true},
		{"wal-buffer-0", true},
		{"objectfs-node-daemon-w7x2k", true},
		{"objectfs-fuse-holder-z9y1m", true},
		{"objectfs-admin-pod", true},
		{"test-pod-1", false},
		{"failover-writer", false},
		{"outage-client", false},
	}
	for _, tc := range cases {
		if got := isSharedClusterSystemPod(tc.podName); got != tc.isSystem {
			t.Errorf("isSharedClusterSystemPod(%q) = %v; want %v", tc.podName, got, tc.isSystem)
		}
	}
}

func TestExtractGoroutineTrace(t *testing.T) {
	cases := []struct {
		name     string
		input    string
		wantSub  string
		wantNone bool
	}{
		{
			name: "sigquit header with goroutine trace",
			input: `2026-11-20T02:08:09.332 uploaded sealed pack
2026-11-20T02:08:39.000 timeout waiting
SIGQUIT: quit
PC=0x40d96e m=0 sigcode=0

goroutine 1 [select]:
main.main()
	/app/cmd/objectfs-controller/main.go:429
`,
			wantSub: "SIGQUIT: quit\nPC=0x40d96e m=0 sigcode=0\n\ngoroutine 1 [select]:\nmain.main()",
		},
		{
			name: "multiple sigquit dumps returns latest",
			input: `SIGQUIT: quit
earlier crash trace
SIGQUIT: quit
latest crash trace
goroutine 42 [sleep]:
`,
			wantSub: "SIGQUIT: quit\nlatest crash trace\ngoroutine 42 [sleep]:",
		},
		{
			name: "normal logs without crash dump",
			input: `2026-11-20T02:08:09 uploaded sealed pack
2026-11-20T02:08:10 sync completed
`,
			wantNone: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractGoroutineTrace(tc.input)
			if tc.wantNone {
				if got != "" {
					t.Fatalf("expected empty trace, got: %q", got)
				}
				return
			}
			if !strings.Contains(got, tc.wantSub) {
				t.Fatalf("expected extracted trace to contain %q, got: %q", tc.wantSub, got)
			}
		})
	}
}

func TestOutageTracker_RecordResult(t *testing.T) {
	cases := []struct {
		name    string
		out     string
		err     error
		wantEIO int
	}{
		{
			name:    "musl I/O error counted",
			out:     "dd: /data/ckpt/f_1.bin: I/O error\ncommand terminated with exit code 1",
			err:     fmt.Errorf("exit status 1"),
			wantEIO: 1,
		},
		{
			name:    "non-EIO error ignored",
			out:     "sha256sum: can't open '/data/churn/dir_1/file1.bin': No such file or directory",
			err:     fmt.Errorf("exit status 1"),
			wantEIO: 0,
		},
		{
			name:    "nil error ignored",
			out:     "I/O error",
			err:     nil,
			wantEIO: 0,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var tracker outageTracker
			tracker.StartOutage()
			tracker.RecordResult("step", tc.out, tc.err)
			if tracker.eioDuringOutage != tc.wantEIO || tracker.eioOutsideOutage != 0 {
				t.Fatalf("got (during=%d, outside=%d), want (during=%d, outside=0)", tracker.eioDuringOutage, tracker.eioOutsideOutage, tc.wantEIO)
			}
		})
	}
}

func TestIsStepHung(t *testing.T) {
	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	window := func(startSeconds, endSeconds int) outageWindow {
		return outageWindow{
			start: base.Add(time.Duration(startSeconds) * time.Second),
			end:   base.Add(time.Duration(endSeconds) * time.Second),
		}
	}

	cases := []struct {
		name         string
		windows      []outageWindow
		openStart    time.Time
		stepStart    time.Time
		now          time.Time
		wantHung     bool
		wantDowntime time.Duration
	}{
		{
			name:      "no overlapping window at stepDeadline",
			stepStart: base,
			now:       base.Add(stepDeadline),
		},
		{
			name:      "no overlapping window past stepDeadline",
			stepStart: base,
			now:       base.Add(stepDeadline + time.Millisecond),
			wantHung:  true,
		},
		{
			name:      "window ended before step started adds nothing",
			windows:   []outageWindow{window(0, 30)},
			stepStart: base.Add(32 * time.Second),
			now:       base.Add(32*time.Second + stepDeadline + time.Millisecond),
			wantHung:  true,
		},
		{
			name:         "two back-to-back windows allow elapsed during recovery",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(67 * time.Second),
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "two back-to-back windows exact boundary",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(stepDeadline + 65*time.Second),
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "two back-to-back windows hang past combined budget",
			windows:      []outageWindow{window(1, 31), window(31, 66)},
			stepStart:    base,
			now:          base.Add(stepDeadline + 65*time.Second + time.Millisecond),
			wantHung:     true,
			wantDowntime: 65 * time.Second,
		},
		{
			name:         "window started before step is clipped to step start",
			windows:      []outageWindow{window(0, 30)},
			stepStart:    base.Add(10 * time.Second),
			now:          base.Add(10*time.Second + stepDeadline + 20*time.Second + time.Millisecond),
			wantHung:     true,
			wantDowntime: 20 * time.Second,
		},
		{
			name:         "open window counts up to now alongside completed window",
			windows:      []outageWindow{window(5, 35)},
			openStart:    base.Add(35 * time.Second),
			stepStart:    base,
			now:          base.Add(60 * time.Second),
			wantDowntime: 55 * time.Second,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			var tracker outageTracker
			for _, completed := range testCase.windows {
				tracker.startOutageAt(completed.start)
				tracker.endOutageAt(completed.end, 5*time.Second)
			}
			if !testCase.openStart.IsZero() {
				tracker.startOutageAt(testCase.openStart)
			}
			hung, elapsed, downtime := isStepHung(&tracker, testCase.stepStart, testCase.now, stepDeadline)
			wantElapsed := testCase.now.Sub(testCase.stepStart)
			if hung != testCase.wantHung || elapsed != wantElapsed || downtime != testCase.wantDowntime {
				t.Fatalf("isStepHung() = (hung=%v, elapsed=%v, downtime=%v); want (hung=%v, elapsed=%v, downtime=%v)",
					hung, elapsed, downtime, testCase.wantHung, wantElapsed, testCase.wantDowntime)
			}
		})
	}
}

func TestWriteTortureLog(t *testing.T) {
	t.Run("uses ARTIFACTS directory", func(t *testing.T) {
		artifactsDirectory := t.TempDir()
		t.Setenv("ARTIFACTS", artifactsDirectory)

		controllerPath := writeTortureLog(t, "/unused", "objectfs-controller-0", "controller", "before-kill", 1, "controller line")
		streamServerPath := writeTortureLog(t, "/unused", "wal-buffer-0", "wal-buffer", "before-kill", 2, "stream server line")
		nodeDaemonPath := writeTortureLog(t, "/unused", "objectfs-node-daemon-abc12", "node-daemon", "end-abc12", 1, "node daemon line")

		expectedDirectory := filepath.Join(artifactsDirectory, "torture-controller-logs")
		cases := []struct {
			path       string
			wantPrefix string
			wantSuffix string
			wantBody   string
		}{
			{controllerPath, "controller-01-", "-before-kill.log", "controller line\n"},
			{streamServerPath, "wal-buffer-02-", "-before-kill.log", "stream server line\n"},
			{nodeDaemonPath, "node-daemon-01-", "-end-abc12.log", "node daemon line\n"},
		}
		for _, testCase := range cases {
			if filepath.Dir(testCase.path) != expectedDirectory {
				t.Fatalf("log dir = %q; want %q", filepath.Dir(testCase.path), expectedDirectory)
			}
			baseName := filepath.Base(testCase.path)
			if !strings.HasPrefix(baseName, testCase.wantPrefix) || !strings.HasSuffix(baseName, testCase.wantSuffix) {
				t.Fatalf("log filename = %q; want prefix %q and suffix %q", baseName, testCase.wantPrefix, testCase.wantSuffix)
			}
			data, err := os.ReadFile(testCase.path)
			if err != nil {
				t.Fatalf("reading saved log %s: %v", testCase.path, err)
			}
			if string(data) != testCase.wantBody {
				t.Fatalf("log content = %q; want %q", string(data), testCase.wantBody)
			}
		}
	})

	t.Run("falls back to repository .artifacts when ARTIFACTS is unset", func(t *testing.T) {
		repositoryRoot := t.TempDir()
		t.Setenv("ARTIFACTS", "")

		savedPath := writeTortureLog(t, repositoryRoot, "wal-buffer-0", "wal-buffer", "end", 1, "final wal-buffer log")
		expectedDirectory := filepath.Join(repositoryRoot, ".artifacts", "torture-controller-logs")
		if filepath.Dir(savedPath) != expectedDirectory {
			t.Fatalf("log dir = %q; want %q", filepath.Dir(savedPath), expectedDirectory)
		}
	})
}

func TestInjectOTelEnvironment(t *testing.T) {
	objectfsBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "objectfs.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/objectfs.yaml: %v", err)
	}
	walBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "wal.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/wal.yaml: %v", err)
	}
	for _, variable := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_METRIC_EXPORT_INTERVAL"} {
		if strings.Contains(string(objectfsBytes), variable) || strings.Contains(string(walBytes), variable) {
			t.Fatalf("default manifests under k8s/ must not set %s", variable)
		}
	}

	objectfsManifest, walManifest := injectOTelEnvironment(string(objectfsBytes), string(walBytes), otelEndpoint)
	for _, variable := range []string{"OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_METRIC_EXPORT_INTERVAL"} {
		if count := strings.Count(objectfsManifest, variable); count != 2 {
			t.Fatalf("objectfs manifest %s count = %d; want 2 (controller and node-daemon)", variable, count)
		}
		if count := strings.Count(walManifest, variable); count != 1 {
			t.Fatalf("wal manifest %s count = %d; want 1 (wal-buffer)", variable, count)
		}
	}
}

func TestInjectNodeDaemonGRPCLogging(t *testing.T) {
	objectfsBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "objectfs.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/objectfs.yaml: %v", err)
	}
	walBytes, err := os.ReadFile(filepath.Join("..", "..", "k8s", "wal.yaml"))
	if err != nil {
		t.Fatalf("reading k8s/wal.yaml: %v", err)
	}
	if strings.Contains(string(objectfsBytes), "GRPC_GO_LOG_SEVERITY_LEVEL") || strings.Contains(string(walBytes), "GRPC_GO_LOG_SEVERITY_LEVEL") {
		t.Fatal("default manifests under k8s/ must not set GRPC_GO_LOG_SEVERITY_LEVEL")
	}

	// Run in the real cluster setup order: textual OTEL injection first, then YAML round-trip injection last.
	withOTel, _ := injectOTelEnvironment(string(objectfsBytes), string(walBytes), otelEndpoint)
	got, err := injectNodeDaemonGRPCLogging(withOTel)
	if err != nil {
		t.Fatalf("injectNodeDaemonGRPCLogging failed: %v", err)
	}

	var (
		otelEndpointCount int
		grpcLogCount      int
		grpcLogInDaemon   bool
	)
	for _, rawDocument := range splitYAMLDocuments(got) {
		var document map[string]any
		if err := yaml.Unmarshal([]byte(rawDocument), &document); err != nil {
			t.Fatalf("unmarshaling output manifest document: %v", err)
		}
		if len(document) == 0 {
			continue
		}
		containers, err := podTemplateContainers(document)
		if err != nil {
			continue
		}
		kind, _ := document["kind"].(string)
		metadata, _ := document["metadata"].(map[string]any)
		documentName, _ := metadata["name"].(string)

		for _, item := range containers {
			container, ok := item.(map[string]any)
			if !ok {
				continue
			}
			containerName, _ := container["name"].(string)
			envList, _ := container["env"].([]any)
			for _, envItem := range envList {
				envVar, ok := envItem.(map[string]any)
				if !ok {
					continue
				}
				switch envVar["name"] {
				case "OTEL_EXPORTER_OTLP_ENDPOINT":
					otelEndpointCount++
				case "GRPC_GO_LOG_SEVERITY_LEVEL":
					grpcLogCount++
					if kind != "DaemonSet" || documentName != "objectfs-node-daemon" || containerName != "objectfs-node-daemon" {
						t.Fatalf("unexpected GRPC_GO_LOG_SEVERITY_LEVEL in %s/%s container %q", kind, documentName, containerName)
					}
					if envVar["value"] != "info" {
						t.Fatalf("GRPC_GO_LOG_SEVERITY_LEVEL value = %v; want %q", envVar["value"], "info")
					}
					grpcLogInDaemon = true
				}
			}
		}
	}

	if otelEndpointCount != 2 {
		t.Fatalf("parsed manifest OTEL_EXPORTER_OTLP_ENDPOINT count = %d; want 2", otelEndpointCount)
	}
	if grpcLogCount != 1 || !grpcLogInDaemon {
		t.Fatalf("parsed manifest GRPC_GO_LOG_SEVERITY_LEVEL count = %d (in node daemon = %v); want 1 in objectfs-node-daemon", grpcLogCount, grpcLogInDaemon)
	}

	if _, err := injectNodeDaemonGRPCLogging("apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: other\n"); err == nil {
		t.Fatal("injectNodeDaemonGRPCLogging succeeded on manifest without objectfs-node-daemon DaemonSet; want error")
	}

	missingContainerManifest := `apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: objectfs-node-daemon
spec:
  template:
    spec:
      containers:
        - name: other-container
          image: busybox
`
	if _, err := injectNodeDaemonGRPCLogging(missingContainerManifest); err == nil {
		t.Fatal("injectNodeDaemonGRPCLogging succeeded on DaemonSet without objectfs-node-daemon container; want error")
	}
}

func TestOTelDisabledWhenArtifactsUnset(t *testing.T) {
	t.Setenv("ARTIFACTS", "")
	previousRunner := runBoundedCommand
	t.Cleanup(func() {
		runBoundedCommand = previousRunner
	})
	runBoundedCommand = func(_ time.Duration, _, name string, args ...string) (string, error) {
		t.Fatalf("unexpected telemetry command executed with ARTIFACTS unset: %s %v", name, args)
		return "", nil
	}

	if directory := otelArtifactsDirectory(sharedSingleNodeClusterName); directory != "" {
		t.Fatalf("otelArtifactsDirectory = %q; want empty when ARTIFACTS is unset", directory)
	}

	objectfsInput := "            - name: OBJECT_STORAGE_BACKEND\n            - name: NODE_ID\n"
	walInput := "            - name: OBJECT_STORAGE_BACKEND\n"
	gotObjectFS, gotWAL, enabled := enableClusterOTel(t.Logf, sharedSingleNodeClusterName, objectfsInput, walInput)
	if enabled {
		t.Fatal("enableClusterOTel returned true; want false when ARTIFACTS is unset")
	}
	if gotObjectFS != objectfsInput || gotWAL != walInput {
		t.Fatal("manifests were modified when ARTIFACTS is unset")
	}

	saveOTelArtifacts(t.Logf, sharedSingleNodeClusterName)

	t.Setenv("ARTIFACTS", "/tmp/test-artifacts")
	wantDirectory := filepath.Join("/tmp/test-artifacts", "otel-data", sharedSingleNodeClusterName)
	if gotDirectory := otelArtifactsDirectory(sharedSingleNodeClusterName); gotDirectory != wantDirectory {
		t.Fatalf("otelArtifactsDirectory = %q; want %q", gotDirectory, wantDirectory)
	}
}

func TestCountDistinctReplicationStreams(t *testing.T) {
	logs := strings.Join([]string{
		`I1129 16:31:12.541320 1 client.go:1114] "WAL client stream replication session established" stream="bcbd6a30-090a-467e-a337-033aa256d005" target="wal-buffer:50051"`,
		`I1129 16:31:13.000000 1 client.go:1114] "WAL client stream replication session established" volume="vol-1" stream="11111111-2222-3333-4444-555555555555"`,
		`I1129 16:31:14.000000 1 client.go:1114] "WAL client stream replication session established" stream="bcbd6a30-090a-467e-a337-033aa256d005" target="wal-buffer:50051"`,
		`I1129 16:31:15.000000 1 client.go:1211] "WAL client stream HelloAck received" stream="99999999-9999-9999-9999-999999999999"`,
	}, "\n")
	if got := countDistinctReplicationStreams(logs); got != 2 {
		t.Fatalf("countDistinctReplicationStreams = %d, want 2", got)
	}
	if got := countDistinctReplicationStreams("no matching lines\n"); got != 1 {
		t.Fatalf("countDistinctReplicationStreams(empty) = %d, want default 1", got)
	}
}
