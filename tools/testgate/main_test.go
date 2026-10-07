package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Arguments these tests pass more than once.
const (
	subBuilddef = "builddef"
	subCount    = "count"
	subExpect   = "expect"
	subDeadcode = "deadcode"
	subTree     = "tree"
	flagCompare = "-compare"
	flagAction  = "-action"
	optOutValue = "skip"
)

// ran is one run of the tool.
type ran struct {
	stdout string
	stderr string
	code   int
}

// runWith runs the tool with stdin and env.
func runWith(args []string, stdin string, env map[string]string) ran {
	var stdout, stderr bytes.Buffer

	code := run(args, streams{
		stdin: strings.NewReader(stdin), stdout: &stdout, stderr: &stderr,
		getenv: func(key string) string { return env[key] },
	})

	return ran{code: code, stdout: stdout.String(), stderr: stderr.String()}
}

func TestBuilddefPrintsWhatItScanned(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	makefile := filepath.Join(dir, "Makefile")
	extra := filepath.Join(dir, "gate.sh")

	if err := os.WriteFile(makefile, []byte("CGO = 0\nbuild:\n\tCGO_ENABLED=$(CGO) $(GO) build -o x ./cmd/x\n"),
		0o600); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(extra, []byte("go build -o bin/x ./cmd/x\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	got := runWith([]string{subBuilddef}, makefile+"\x00", nil)
	if got.code != exitPass {
		t.Fatalf("the recipe alone: exit %d, stderr %q", got.code, got.stderr)
	}

	if !strings.HasPrefix(got.stdout, "build-definitions files=1 found=1 cgo-assignments=0 cgo-default=0\n") {
		t.Fatalf("stdout %q does not begin with the count line", got.stdout)
	}

	got = runWith([]string{subBuilddef, extra}, makefile+"\x00", nil)
	if got.code != exitFail || !strings.Contains(got.stdout, extra+":1: go build -o bin/x ./cmd/x") {
		t.Fatalf("a second build: exit %d, stdout %q; want %d naming it", got.code, got.stdout, exitFail)
	}
}

func TestAnUnknownSubcommandIsAUsageError(t *testing.T) {
	t.Parallel()

	for _, args := range [][]string{
		{"nosuch"}, nil, {subCount, "-docker=maybe"}, {subExpect, flagAction, "fail"}, {subCount, "-nosuch"},
	} {
		if got := runWith(args, "", nil); got.code != exitUsage {
			t.Errorf("%q: exit %d, want %d", args, got.code, exitUsage)
		}
	}

	if got := runWith([]string{subBuilddef}, "no/such/file\x00", nil); got.code != exitUsage {
		t.Fatalf("an unreadable path: exit %d, want %d", got.code, exitUsage)
	}
}

// skipStream is go test -json for one passing test and one opted-out Docker skip.
const skipStream = `{"Action":"pass","Package":"example.test/m","Test":"TestA"}
{"Action":"output","Package":"example.test/m","Test":"TestTheEngineAnswers",` +
	`"Output":"    engine_test.go:18: STUTTER_TEST_DOCKER=skip: the Docker tests were not run\n"}
{"Action":"skip","Package":"example.test/m","Test":"TestTheEngineAnswers"}
`

func TestCountHonoursTheOptOutOnlyOutsideCI(t *testing.T) {
	t.Parallel()

	got := runWith([]string{subCount}, skipStream, map[string]string{"STUTTER_TEST_DOCKER": optOutValue})
	if got.code != exitPass || !strings.HasSuffix(got.stdout, "DOCKER SUITE NOT RUN (1 skipped)\n") {
		t.Fatalf("opted out locally: exit %d, stdout %q", got.code, got.stdout)
	}

	got = runWith([]string{subCount}, skipStream,
		map[string]string{"STUTTER_TEST_DOCKER": optOutValue, "GITHUB_ACTIONS": "true"})
	if got.code != exitFail || !strings.Contains(got.stdout, "\nrefused: STUTTER_TEST_DOCKER=skip is not honoured") {
		t.Fatalf("opted out in CI: exit %d, stdout %q", got.code, got.stdout)
	}

	got = runWith([]string{subCount, "-docker=excluded"}, skipStream, nil)
	if got.code != exitFail || !strings.Contains(got.stdout, "docker=excluded by derivation\n") {
		t.Fatalf("not opted out: exit %d, stdout %q", got.code, got.stdout)
	}
}

func TestExpectNamesTheOutcome(t *testing.T) {
	t.Parallel()

	args := []string{
		"expect",
		"-test",
		"TestTheEngineAnswers",
		flagAction,
		optOutValue,
		"-reason",
		"STUTTER_TEST_DOCKER=skip:",
	}
	if got := runWith(args, skipStream, nil); got.code != exitPass || !strings.Contains(got.stdout, optOutValue) {
		t.Fatalf("exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}

	args = []string{subExpect, "-test", "TestRenamed", flagAction, "fail"}
	if got := runWith(args, skipStream, nil); got.code != exitFail || !strings.Contains(got.stderr, "did not run") {
		t.Fatalf("a renamed test: exit %d, stderr %q", got.code, got.stderr)
	}
}

func TestFlakesetPrintsTheDerivedPackages(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "a_test.go"), []byte("package a\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	list := `{"ImportPath": "example.test/a", "Dir": "` + dir + `", "TestGoFiles": ["a_test.go"]}`

	got := runWith([]string{"flakeset"}, list, nil)
	if got.code != exitPass || got.stdout != "example.test/a\n" ||
		!strings.Contains(got.stderr, "flake packages with-tests=1 postgres=0 docker=0 derived=1") {
		t.Fatalf("exit %d, stdout %q, stderr %q", got.code, got.stdout, got.stderr)
	}

	if got := runWith([]string{"flakeset"}, "", nil); got.code != exitFail {
		t.Fatalf("an empty set: exit %d, want %d", got.code, exitFail)
	}
}

func TestDeadcodeComparesWithTheBaselineFile(t *testing.T) {
	t.Parallel()

	baseline := filepath.Join(t.TempDir(), "baseline.txt")
	if err := os.WriteFile(baseline, []byte("# header\nexample.test/a.F\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	report := `[{"Path": "example.test/a", "Funcs": [{"Name": "F"}]}]`
	if got := runWith([]string{subDeadcode, baseline}, report, nil); got.code != exitPass ||
		!strings.HasPrefix(got.stdout, "deadcode reported=1 baseline=1\n") {
		t.Fatalf("equal: exit %d, stdout %q", got.code, got.stdout)
	}

	report = `[{"Path": "example.test/a", "Funcs": [{"Name": "F"}, {"Name": "G"}]}]`
	if got := runWith([]string{subDeadcode, baseline}, report, nil); got.code != exitFail ||
		!strings.Contains(got.stdout, "new example.test/a.G\n") {
		t.Fatalf("a new name: exit %d, stdout %q", got.code, got.stdout)
	}

	if got := runWith([]string{subDeadcode}, report, nil); got.code != exitUsage {
		t.Fatalf("no baseline: exit %d, want %d", got.code, exitUsage)
	}
}

func TestLocalproofsListsTaggedTests(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	proof := filepath.Join(dir, "p_test.go")
	hidden := filepath.Join(dir, "h.go")

	bodies := map[string]string{
		proof:  "//go:build localproof\n\npackage p_test\n",
		hidden: "//go:build localproof\n\npackage p\n",
	}

	for path, body := range bodies {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	got := runWith([]string{"localproofs"}, proof+"\x00", nil)
	if got.code != exitPass || !strings.HasPrefix(got.stdout, "local-only proofs files=1\nrule: ") ||
		!strings.HasSuffix(got.stdout, proof+"\n") {
		t.Fatalf("exit %d, stdout %q", got.code, got.stdout)
	}

	if got := runWith([]string{"localproofs"}, proof+"\x00"+hidden+"\x00", nil); got.code != exitFail {
		t.Fatalf("a hidden production file: exit %d, want %d", got.code, exitFail)
	}
}

func TestTreeComparesWithItsSnapshot(t *testing.T) {
	t.Parallel()

	snapshot := filepath.Join(t.TempDir(), "tree.json")

	if got := runWith([]string{subTree, "-snapshot", snapshot}, "", nil); got.code != exitPass {
		t.Fatalf("snapshot: exit %d, stderr %q", got.code, got.stderr)
	}

	got := runWith([]string{subTree, flagCompare, snapshot}, "", nil)
	if got.code != exitPass || got.stdout != "STUTTER-AUDIT tree untracked-or-modified=0\n" {
		t.Fatalf("an unchanged tree: exit %d, stdout %q", got.code, got.stdout)
	}

	got = runWith([]string{subTree, flagCompare, snapshot}, "?? leftover.txt\x00", nil)
	if got.code != exitFail || !strings.HasPrefix(got.stdout, "STUTTER-AUDIT tree untracked-or-modified=1\n") {
		t.Fatalf("a new file: exit %d, stdout %q", got.code, got.stdout)
	}

	missing := filepath.Join(t.TempDir(), "none.json")
	if got := runWith([]string{subTree, flagCompare, missing}, "", nil); got.code != exitFail ||
		!strings.Contains(got.stderr, "absent") {
		t.Fatalf("no snapshot: exit %d, stderr %q", got.code, got.stderr)
	}

	for _, args := range [][]string{{subTree}, {subTree, "-snapshot", "a", flagCompare, "b"}} {
		if got := runWith(args, "", nil); got.code != exitUsage {
			t.Errorf("%q: exit %d, want %d", args, got.code, exitUsage)
		}
	}
}

func TestNocontainersCountsWhatItScanned(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	mod := filepath.Join(dir, "go.mod")

	if err := os.WriteFile(mod, []byte("module x\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	got := runWith([]string{"nocontainers", mod}, "", nil)
	if got.code != exitPass || got.stdout != "testcontainers files=1 occurrences=0\n" {
		t.Fatalf("exit %d, stdout %q", got.code, got.stdout)
	}

	if got := runWith([]string{"nocontainers"}, "", nil); got.code != exitFail {
		t.Fatalf("no files: exit %d, want %d", got.code, exitFail)
	}
}

func TestCountRequiresAnAuditedInvocationUnlessTheSetLeavesThemOut(t *testing.T) {
	t.Parallel()

	const passStream = `{"Action":"pass","Package":"example.test/m","Test":"TestA"}` + "\n"

	got := runWith([]string{subCount}, passStream, nil)
	if got.code != exitFail || !strings.Contains(got.stdout, "audited invocations=0 required=yes") {
		t.Errorf("no audited invocation, required: exit %d, stdout %q", got.code, got.stdout)
	}

	got = runWith([]string{subCount, "-audited=excluded"}, passStream, nil)
	if got.code != exitPass || !strings.Contains(got.stdout, "audited invocations=0 required=no") {
		t.Errorf("no audited invocation, excluded: exit %d, stdout %q", got.code, got.stdout)
	}

	if got = runWith([]string{subCount, "-audited=maybe"}, passStream, nil); got.code != exitUsage {
		t.Errorf("-audited=maybe: exit %d, want a usage error", got.code)
	}
}
