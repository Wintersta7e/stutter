package deletion_test

import (
	"net"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/report"
)

// hostAlias is the name a container reaches the host by.
const hostAlias = "host.docker.internal"

func TestADSNDecoyIsNeverConnectedTo(t *testing.T) {
	t.Parallel()

	for name, service := range map[string]string{"job": "migrate", "target": appService} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			decoy := audit.StartDSNDecoy(t)

			_, port, err := net.SplitHostPort(decoy.Addr())
			if err != nil {
				t.Fatal(err)
			}

			project := audit.Fixture(t)
			knobs := project.Knobs(t, service, map[string]string{
				"DATABASE_URL": "postgres://decoy:decoy@" + net.JoinHostPort(
					hostAlias,
					port,
				) + "/decoy?sslmode=disable",
			})

			r := audit.Run(t, audit.Invocation{
				Project: &project, DSNDecoy: decoy, Expect: audit.NoMutation,
				Args: project.Args("check", []string{knobs}),
			})

			if output := r.Stdout + r.Stderr; r.ExitCode != report.ExitSetupError ||
				!strings.Contains(output, hostAlias) || !strings.Contains(output, service) {
				t.Errorf("exit %d, want 3 naming %s and %s:\n%s", r.ExitCode, service, hostAlias, output)
			}
		})
	}
}
