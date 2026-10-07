package audit

import (
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/testgate"
)

func TestMain(m *testing.M) {
	dockertest.Main(m)
}

// refusedService is an invocation that reads the engine and the project, then refuses the check: a
// --service the project does not have.
func refusedService(p Project) Invocation {
	return Invocation{
		Project: &p,
		Args: []string{
			"check", "--compose", p.Compose, "--service", "nosuch", "--stream", "ORDERS", "--corpus", p.Messages,
		},
		Expect: NoMutation,
	}
}

// kinds returns the kinds of the audit lines printed, in order.
func kinds(t *testing.T, lines []string) []testgate.AuditKind {
	t.Helper()

	var out []testgate.AuditKind

	for _, l := range lines {
		audit, ok := testgate.ParseAudit(l)
		if !ok {
			t.Errorf("an audit line breaks the grammar: %q", l)

			continue
		}

		out = append(out, audit.Kind)
	}

	return out
}

func TestAnAuditedInvocationPrintsItsLines(t *testing.T) {
	t.Parallel()

	r := Run(t, refusedService(Fixture(t)))

	if r.ExitCode != 3 {
		t.Errorf("exit = %d, want 3 for a service the project does not have", r.ExitCode)
	}

	want := []testgate.AuditKind{
		testgate.AuditRecorder, testgate.AuditTags, testgate.AuditResidue, testgate.AuditDecoys, testgate.AuditSecrets,
	}
	if got := kinds(t, r.AuditLines); !slices.Equal(got, want) {
		t.Errorf("audit lines = %v, want %v", got, want)
	}

	recorder, ok := testgate.ParseAudit(r.AuditLines[0])
	if !ok || recorder.Counts["calls"] == 0 || recorder.Counts["mutating"] != 0 {
		t.Errorf("the recorder line %q: want calls>0 and mutating=0", r.AuditLines[0])
	}
}

func TestABypassedRecorderCannotPass(t *testing.T) {
	t.Parallel()

	engine := dockertest.Require(t)
	inv := refusedService(Fixture(t))
	inv.Env = map[string]string{"DOCKER_HOST": engine.Endpoint()}

	_, failures := invoke(t, inv)

	if !slices.ContainsFunc(failures, func(f string) bool { return strings.Contains(f, "calls=0") }) {
		t.Errorf("an invocation that went round the recorder passed its audit: %v", failures)
	}
}

func TestABypassedShimCannotPass(t *testing.T) {
	t.Parallel()

	inv := refusedService(Fixture(t))
	inv.Env = map[string]string{"PATH": os.Getenv("PATH")}

	_, failures := invoke(t, inv)

	if !slices.ContainsFunc(failures, func(f string) bool { return strings.Contains(f, "scanned-argv=0") }) {
		t.Errorf("an invocation that went round the shim passed its audit: %v", failures)
	}
}

func TestResidueCountsAContainersVolumes(t *testing.T) {
	t.Parallel()

	engine := dockertest.Require(t)
	project := Fixture(t)
	recorder := engine.Recorder(t)
	via := engine.DockerVia(t, recorder)

	// The line image declares a volume, so its container gets an anonymous one no label names.
	id := via.Create(t, dockertest.CreateSpec{Image: project.LineImage})

	s := &session{docker: engine.Docker(t), recorder: recorder}

	remaining, scanned, err := s.residue(t, Result{})
	if err != nil {
		t.Fatalf("residue: %v", err)
	}

	t.Logf("before removal: created=%d remaining=%d", scanned, remaining)

	if scanned != 2 || remaining != 2 {
		t.Errorf("created=%d remaining=%d, want the container and its anonymous volume: 2 and 2", scanned,
			remaining)
	}

	via.Remove(t, id)

	remaining, scanned, err = s.residue(t, Result{})
	if err != nil {
		t.Fatalf("residue: %v", err)
	}

	t.Logf("after removal: created=%d remaining=%d", scanned, remaining)

	if remaining != 0 {
		t.Errorf("remaining=%d after removing the container and its volume, want 0", remaining)
	}
}
