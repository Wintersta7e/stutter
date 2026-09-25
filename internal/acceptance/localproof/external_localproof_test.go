//go:build localproof

package localproof_test

import (
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
)

// The runner's inputs: nothing else configures it.
const (
	composeVariable  = "STUTTER_EXTERNAL_COMPOSE"
	argsVariable     = "STUTTER_EXTERNAL_ARGS"
	expectedVariable = "STUTTER_EXTERNAL_EXPECTED"
	runsVariable     = "STUTTER_EXTERNAL_RUNS"
	defaultRuns      = 2
)

func TestMain(m *testing.M) {
	dockertest.Main(m)
}

// TestAnExternalProjectMatchesItsExpectedIdentity runs a compose project named only by the environment
// through the audited binary, as often as asked, and compares each report's identity with the one
// written down before the first run.
func TestAnExternalProjectMatchesItsExpectedIdentity(t *testing.T) {
	t.Parallel()

	var missing []string

	for _, name := range []string{composeVariable, argsVariable, expectedVariable} {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}

	if len(missing) > 0 {
		t.Fatalf("set %s: the runner reads its project from them and from nothing else",
			strings.Join(missing, ", "))
	}

	runs := defaultRuns

	if value := os.Getenv(runsVariable); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 {
			t.Fatalf("%s=%q is no positive count", runsVariable, value)
		}

		runs = n
	}

	expected, err := os.ReadFile(os.Getenv(expectedVariable)) //nolint:gosec // the file the person running it named.
	if err != nil {
		t.Fatalf("read the expected identity: %v", err)
	}

	args := []string{"check"}
	for file := range strings.SplitSeq(os.Getenv(composeVariable), ",") {
		args = append(args, "--compose", strings.TrimSpace(file))
	}

	args = append(args, strings.Fields(os.Getenv(argsVariable))...)

	for i := range runs {
		r := audit.Run(t, audit.Invocation{Args: args, Expect: audit.Provisions})

		id, err := identity.Parse(r.Stdout)
		if err != nil {
			t.Fatalf("run %d: Parse() error = %v\n%s", i+1, err, r.Stdout)
		}

		if diff := lineDiff(string(expected), id.WithExit(r.ExitCode).Text()); diff != "" {
			t.Errorf("run %d: identity diff:\n%s", i+1, diff)
		} else {
			t.Logf("run %d: identity diff: none", i+1)
		}

		timings(t, i+1, r.Stderr)
	}
}

// timings prints every run line's elapsed and span, their difference, the totals and the count.
func timings(t *testing.T, invocation int, stderr string) {
	t.Helper()

	lines, err := identity.RunLines(stderr)
	if err != nil {
		t.Fatalf("run %d: %v", invocation, err)
	}

	var elapsed, span time.Duration

	for _, l := range lines {
		t.Logf("run %d: consumer=%s run=%s fault=%s elapsed=%v span=%v delta=%v", invocation, l.Consumer, l.Class,
			l.Fault, l.Elapsed, l.Span, l.Elapsed-l.Span)
		elapsed += l.Elapsed
		span += l.Span
	}

	t.Logf("run %d: runs=%d elapsed=%v span=%v delta=%v", invocation, len(lines), elapsed, span, elapsed-span)
}

// lineDiff names every line one text holds and the other does not: - expected only, + got only.
func lineDiff(want, got string) string {
	wantLines, gotLines := strings.Split(strings.TrimSpace(want), "\n"), strings.Split(strings.TrimSpace(got), "\n")

	var diff []string

	for _, l := range wantLines {
		if !slices.Contains(gotLines, l) {
			diff = append(diff, "- "+l)
		}
	}

	for _, l := range gotLines {
		if !slices.Contains(wantLines, l) {
			diff = append(diff, "+ "+l)
		}
	}

	return strings.Join(diff, "\n")
}
