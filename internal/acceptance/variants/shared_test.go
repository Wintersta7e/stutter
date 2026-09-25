package variants_test

import (
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
)

// Values several cases name.
const (
	consumerFlag       = "--consumer"
	afterCleanRun      = "run=clean"
	lineService        = "line"
	appService         = "app"
	keyPrivileged      = "privileged"
	keyDevices         = "devices"
	classCAPath        = "K13"
	dockerHost         = "DOCKER_HOST"
	verbVersion        = "version"
	knobExitAt         = "TOY_EXIT_AT"
	rowOwnership       = "E42"
	knobStreamMode     = "TOY_STREAM_MODE"
	knobStreamExtra    = "TOY_STREAM_EXTRA"
	idempotentConsumer = "idempotent"
	plantedConsumer    = "planted"
	rowEnvironmentStop = "E23"
)

func TestMain(m *testing.M) {
	dockertest.Main(m)
}

// Case is one variant: the exit rows and refused-key classes it covers, and how it runs. The row test
// reads every table's cases; each table's test runs them.
type Case struct {
	Run  func(t *testing.T)
	Name string
	Rows []string
}

// runCases runs every case as a parallel subtest.
func runCases(t *testing.T, cases []Case) {
	t.Helper()

	for _, c := range cases {
		t.Run(c.Name, func(t *testing.T) {
			t.Parallel()

			c.Run(t)
		})
	}
}

// overlay writes an overlay into a fresh copy of the toy and returns the copy and the overlay.
func overlay(t *testing.T, name, content string) (audit.Project, string) {
	t.Helper()

	project := audit.Fixture(t)

	return project, project.Write(t, "variants/"+name+".yaml", content)
}

// refusedWith runs the toy with overlays, expecting a refusal before any mutation: exit 3 with every
// one of names somewhere in the output.
func refusedWith(t *testing.T, project audit.Project, overlays, names []string) {
	t.Helper()

	r := audit.Run(t, audit.Invocation{
		Project: &project, Args: project.Args("check", overlays), Expect: audit.NoMutation,
	})
	exitNaming(t, r, 3, names...)
}

// exitNaming fails unless the invocation exited with code and its output names every one of names.
func exitNaming(t *testing.T, r audit.Result, code int, names ...string) {
	t.Helper()

	if r.ExitCode != code {
		t.Errorf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", r.ExitCode, code, r.Stdout, r.Stderr)
	}

	output := r.Stdout + r.Stderr
	for _, name := range names {
		if !strings.Contains(output, name) {
			t.Errorf("the output does not name %q:\n%s", name, output)
		}
	}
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
