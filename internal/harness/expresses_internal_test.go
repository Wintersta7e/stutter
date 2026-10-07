package harness

import (
	"context"
	"errors"
	"testing"

	"github.com/Wintersta7e/stutter/internal/replay"
)

// errNeverStarted is what the observed sandbox's Start would return; Expresses must not call it.
var errNeverStarted = errors.New("Expresses started the service")

// TestAnObservedSandboxRefusesWhatTheWireCannotCarry: a service that pulls for itself has been handed
// a message before anything could hold it back, so delay and reorder are refused before the check
// spends a restore on them. Every fault the wire carries, and every fault a driven run is given, is
// admitted.
func TestAnObservedSandboxRefusesWhatTheWireCannotCarry(t *testing.T) {
	t.Parallel()

	start := func(context.Context, Addresses) (Consumer, error) { return nil, errNeverStarted }
	observed := &Sandbox{cfg: Config{Start: start}}
	driven := &Sandbox{}

	cases := []struct {
		mutation replay.Mutation
		refused  bool
	}{
		{mutation: replay.Clean{}},
		{mutation: replay.Duplicate{Seq: 1}},
		{mutation: replay.CrashBeforeAck{Seq: 1}},
		{mutation: replay.Delay{Seq: 1}, refused: true},
		{mutation: replay.Reorder{First: 1}, refused: true},
	}

	for _, tc := range cases {
		err := observed.Expresses(tc.mutation)
		if refused := errors.Is(err, replay.ErrUnsupported); refused != tc.refused || (err != nil && !refused) {
			t.Errorf("observed Expresses(%s) = %v, want refused %t", tc.mutation.Fault(), err, tc.refused)
		}

		if err := driven.Expresses(tc.mutation); err != nil {
			t.Errorf("driven Expresses(%s) = %v, want nil", tc.mutation.Fault(), err)
		}
	}
}
