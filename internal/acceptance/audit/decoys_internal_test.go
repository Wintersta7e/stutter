package audit

import (
	"net"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/testgate"
)

func TestPlantedDecoysSurviveAnIdleInvocation(t *testing.T) {
	t.Parallel()

	inv := refusedService(Fixture(t))
	inv.PlantFull = true

	r := Run(t, inv)

	for _, l := range r.AuditLines {
		if audit, ok := testgate.ParseAudit(l); ok && audit.Kind == testgate.AuditDecoys {
			planted, survived := audit.Counts["planted"], audit.Counts["survived"]
			t.Logf("decoys planted=%d survived=%d", planted, survived)

			if planted == 0 || survived != planted {
				t.Errorf("decoys planted=%d survived=%d, want every one of a non-empty set", planted, survived)
			}

			return
		}
	}

	t.Error("no decoys line was printed")
}

func TestAMissingDecoyFailsTheAudit(t *testing.T) {
	t.Parallel()

	project := Fixture(t)
	decoys := PlantFull(t, project.Dir)

	gone := decoys.items[0]
	decoys.docker.Remove(t, gone.id)

	planted, survived := decoys.Verify(t)
	t.Logf("after removing %s %s: planted=%d survived=%d", gone.what, gone.id, planted, survived)

	if survived >= planted {
		t.Errorf("a removed decoy still counted as surviving: planted=%d survived=%d", planted, survived)
	}
}

func TestTheDSNDecoyCountsEveryConnection(t *testing.T) {
	t.Parallel()

	decoy := StartDSNDecoy(t)

	for range 2 {
		conn, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(t.Context(), "tcp", decoy.Addr())
		if err != nil {
			t.Fatalf("dial the decoy: %v", err)
		}

		_ = conn.Close()
	}

	deadline := time.Now().Add(5 * time.Second)
	for decoy.Connections() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if n := decoy.Connections(); n != 2 {
		t.Errorf("connections = %d after two dials, want 2", n)
	}

	if !decoy.SentinelIntact(t) {
		t.Error("the sentinel row is not intact")
	}
}
