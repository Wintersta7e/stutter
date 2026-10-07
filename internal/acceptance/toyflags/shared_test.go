package toyflags_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/report"
)

func TestMain(m *testing.M) {
	dockertest.Main(m)
}

// Consumer names, as the toy declares them.
const (
	headerguard = "headerguard"
	httpguard   = "httpguard"
	idempotent  = "idempotent"
	kvguard     = "kvguard"
	planted     = "planted"
	uncovered   = "uncovered"
)

// allConsumers are the toy's consumers, in name order.
func allConsumers() []string {
	return []string{headerguard, httpguard, idempotent, kvguard, planted, uncovered}
}

// checkedConsumers are the consumers the corpus reaches.
func checkedConsumers() []string {
	return []string{headerguard, httpguard, idempotent, kvguard, planted}
}

// Shared invocations: each is one check several tests read.
var (
	nosuchRun   audit.Once
	noneRun     audit.Once
	heldRun     audit.Once
	routedRun   audit.Once
	gateOneRun  audit.Once
	gateAllRun  audit.Once
	narrowedRun audit.Once
)

// toyRun runs the toy with overlays setting env on its service and extra flags, audited.
func toyRun(t *testing.T, command string, env map[string]string, extra ...string) audit.Result {
	t.Helper()

	project := audit.Fixture(t)

	var overlays []string
	if len(env) > 0 {
		overlays = append(overlays, project.Knobs(t, "app", env))
	}

	return audit.Run(t, audit.Invocation{
		Project: &project, Args: project.Args(command, overlays, extra...),
		Expect: audit.Provisions,
	})
}

// nosuch is the toy with --consumer naming no consumer: discovery runs, nothing is checked.
func nosuch(t *testing.T) audit.Result {
	t.Helper()

	return nosuchRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "check", nil, "--consumer", "nosuch")
	})
}

// none is the toy with no consumer created: the unnamed check runs.
func none(t *testing.T) audit.Result {
	t.Helper()

	return noneRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "check", map[string]string{"TOY_CONSUMERS": "none"}, "--startup", "5s")
	})
}

// held is the toy whose consumers allow one delivery: no fault is legal.
func held(t *testing.T) audit.Result {
	t.Helper()

	return heldRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "check", map[string]string{"TOY_MAX_DELIVER": "1"})
	})
}

// read parses a result's report.
func read(t *testing.T, r audit.Result) identity.Identity {
	t.Helper()

	id, err := identity.Parse(r.Stdout)
	if err != nil {
		t.Fatalf("Parse() error = %v\n%s", err, r.Stdout)
	}

	return id.WithExit(r.ExitCode)
}

// runsBeforeClean are the run lines before the first clean run's.
func runsBeforeClean(t *testing.T, stderr string) []identity.Run {
	t.Helper()

	runs, err := identity.RunLines(stderr)
	if err != nil {
		t.Fatal(err)
	}

	first := slices.IndexFunc(runs, func(r identity.Run) bool { return r.Class == "clean" })
	if first < 0 {
		t.Fatalf("no clean run in:\n%s", stderr)
	}

	return runs[:first]
}

// bucketOf is a consumer's bucket in a report.
func bucketOf(id identity.Identity, name string) report.Bucket {
	for _, c := range id.Consumers {
		if c.Name == name {
			return c.Bucket
		}
	}

	return ""
}

// row is a header row's lines whose first line begins with head, found by its content rather than by
// its label, so no label is copied here.
func row(id identity.Identity, contains string) []string {
	for _, lines := range id.Rows {
		if strings.Contains(strings.Join(lines, "\n"), contains) {
			return lines
		}
	}

	return nil
}

// namesAll reports whether text names every one of names.
func namesAll(text string, names []string) bool {
	return !slices.ContainsFunc(names, func(n string) bool { return !strings.Contains(text, n) })
}
