//go:build linux

package provision

import (
	"errors"
	"testing"
)

// A liveness check reads every relay or dependency with one inspect, each state in the order asked.
// When one of them is gone the one call cannot answer for all, and each is read alone instead: the gone
// one fails as Status fails, and the rest are still read.
func TestStatusesReadsEveryContainerWithOneInspect(t *testing.T) {
	t.Parallel()

	engine, fake, spec := containerFixture(t)

	running, err := engine.CreateContainer(t.Context(), spec)
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}

	exited, err := engine.CreateContainer(t.Context(), spec)
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}

	fake.mu.Lock()
	fake.objects[ResourceContainer][running.id].inspect.Running = true
	fake.objects[ResourceContainer][exited.id].inspect.ExitCode = 3
	fake.mu.Unlock()

	before := len(fake.verbCalls("inspect"))
	reads := engine.Statuses(t.Context(), []*Container{running, exited})

	if calls := len(fake.verbCalls("inspect")) - before; calls != 1 {
		t.Errorf("Statuses made %d inspects, want one", calls)
	}

	if len(reads) != 2 || reads[0].Err != nil || reads[1].Err != nil ||
		!reads[0].State.Running || reads[1].State.Running || reads[1].State.ExitCode != 3 {
		t.Fatalf("Statuses = %+v, want the running one then the one that exited 3", reads)
	}

	fake.mu.Lock()
	delete(fake.objects[ResourceContainer], running.id)
	fake.mu.Unlock()

	reads = engine.Statuses(t.Context(), []*Container{running, exited})

	if len(reads) != 2 || !errors.Is(reads[0].Err, ErrEngine) {
		t.Fatalf("Statuses with the first gone = %+v, want its read failed", reads)
	}

	if reads[1].Err != nil || reads[1].State.ExitCode != 3 {
		t.Errorf("the one still there read as %+v, want exit code 3", reads[1])
	}
}
