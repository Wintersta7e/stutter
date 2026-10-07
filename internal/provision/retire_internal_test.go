//go:build linux

package provision

import (
	"testing"
	"time"
)

// A retired target is removed in the background, behind the next run's restore: Retire returns while
// the removal still runs, the next target's create waits for it before taking the name, and the
// teardown waits for one still running.
func TestARetiredTargetIsRemovedInTheBackground(t *testing.T) {
	t.Parallel()

	engine, fake, spec := containerFixture(t)

	first, err := engine.CreateContainer(t.Context(), spec)
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}

	gate := holdRemovals(t, fake)
	retire(t, engine, first)

	if !present(fake, first) {
		t.Fatal("the retired target was gone before its removal was let through")
	}

	successor := make(chan *Container, 1)

	go func() {
		next, err := engine.CreateContainer(t.Context(), spec)
		if err != nil {
			t.Errorf("the next target's create: %v", err)
		}

		successor <- next
	}()

	select {
	case <-successor:
		t.Fatal("the next target was created while its predecessor's removal ran")
	case <-time.After(200 * time.Millisecond):
	}

	close(gate)

	second := <-successor
	if second == nil {
		t.FailNow()
	}

	if present(fake, first) {
		t.Error("the predecessor survived its successor's create")
	}

	gate = holdRemovals(t, fake)
	retire(t, engine, second)
	time.AfterFunc(100*time.Millisecond, func() { close(gate) })

	engine.Close(t.Context(), DiscardLogs)

	engine.mu.Lock()
	running := len(engine.retiring)
	engine.mu.Unlock()

	if running != 0 || present(fake, second) {
		t.Errorf("after the teardown %d removals were unawaited, the last target present %v", running,
			present(fake, second))
	}
}

// holdRemovals holds every remove the fake answers until the returned channel is closed.
func holdRemovals(t *testing.T, fake *fakeEngine) chan struct{} {
	t.Helper()

	gate := make(chan struct{})

	fake.mu.Lock()
	fake.gate = map[string]chan struct{}{removeVerb: gate}
	fake.mu.Unlock()

	return gate
}

// retire retires c, failing the test if Retire waits for the removal the fake holds.
func retire(t *testing.T, engine *Engine, c *Container) {
	t.Helper()

	retired := make(chan error, 1)

	go func() {
		_, err := engine.Retire(t.Context(), c)
		retired <- err
	}()

	select {
	case err := <-retired:
		if err != nil {
			t.Fatalf("Retire: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Retire waited for the container's removal")
	}
}

func present(fake *fakeEngine, c *Container) bool {
	fake.mu.Lock()
	defer fake.mu.Unlock()

	return fake.find(ResourceContainer, c.ID()) != nil
}
