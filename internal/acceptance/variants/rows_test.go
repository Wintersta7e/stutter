package variants_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/testgate"
)

// allCases are every variant case this package runs, across its tables.
func allCases() []Case {
	return slices.Concat(
		classCases(),
		caPathCases(),
		storageCases(),
		externalHostCases(),
		preconditionCases(),
		argumentCases(),
		stateCases(),
		[]Case{tlsOpaqueCase(), tlsBusCase()},
		commandCases(),
		provisioningCases(),
		exitCases(),
		[]Case{
			shrinkExitCase(),
			bindEditCase(),
			gateModeCase(),
		},
		streamCases(),
		busCases(),
		outcomeCases(),
		egressCases(),
		[]Case{
			killedDependencyCase(), failingJobCase(), pgVolumeCase(), foreignConnectionCase(), corpusCase(),
			interruptCase(), cgoCase(),
		},
	)
}

func TestEveryReachableRowHasACase(t *testing.T) {
	t.Parallel()

	rows, err := testgate.LoadRows()
	if err != nil {
		t.Fatalf("LoadRows() error = %v", err)
	}

	cases := allCases()

	var covered []string

	for _, c := range cases {
		for _, row := range c.Rows {
			if !slices.Contains(covered, row) {
				covered = append(covered, row)
			}
		}
	}

	slices.Sort(covered)

	reachable, unreachable := 0, 0

	for _, row := range slices.Concat(rows.Exits, rows.RefusedKeys) {
		if row.Reachable {
			reachable++
		} else {
			unreachable++

			t.Logf("unreachable %s: %s", row.ID, row.Reason)
		}
	}

	t.Logf("variants cases=%d rows=%s", len(cases), strings.Join(covered, ","))
	t.Logf("rows=%d covered=%d unreachable=%d", reachable+unreachable, len(covered), unreachable)

	if len(cases) == 0 || len(covered) == 0 {
		t.Fatal("no variant case names a row")
	}

	if missing := testgate.Uncovered(rows, covered); len(missing) > 0 {
		t.Errorf("reachable rows with no case: %s", strings.Join(missing, ", "))
	}
}
