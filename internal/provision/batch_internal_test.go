//go:build linux

package provision

import (
	"slices"
	"testing"

	"github.com/Wintersta7e/stutter/internal/provision/rules"
)

// Choosing a free subnet reads every network the engine holds, and one inspect reads them all. A
// network removed between the listing and its inspect makes that call fail; each is then read alone,
// and the removed one is skipped.
func TestTheEngineNetworksAreReadWithOneInspect(t *testing.T) {
	t.Parallel()

	engine, fake := openFakeEngine(t)
	subnets := []string{"172.28.0.0/16", "172.29.0.0/16", "172.30.0.0/16"}

	ids := make([]string, 0, len(subnets))
	for _, subnet := range subnets {
		ids = append(ids, fake.add(ResourceNetwork, &fakeObject{name: subnet, subnet: subnet}))
	}

	before := len(fake.verbCalls("networkInspect"))

	if got := occupiedSubnets(t, engine); !containsAll(got, subnets) {
		t.Fatalf("Occupied = %v, want every network's subnet", got)
	}

	if calls := len(fake.verbCalls("networkInspect")) - before; calls != 1 {
		t.Errorf("reading %d networks made %d inspects, want one", len(subnets), calls)
	}

	fake.mu.Lock()
	fake.answered = func(verb string) {
		if verb == "networkList" {
			delete(fake.objects[ResourceNetwork], ids[0])
		}
	}
	fake.mu.Unlock()

	got := occupiedSubnets(t, engine)
	if slices.Contains(got, subnets[0]) || !containsAll(got, subnets[1:]) {
		t.Errorf("Occupied with %s removed after the listing = %v, want only the others", subnets[0], got)
	}
}

// A listing of the check's images reads every image's labels with one inspect.
func TestListedImagesAreLabelledWithOneInspect(t *testing.T) {
	t.Parallel()

	engine, fake := openFakeEngine(t)
	labels := map[string]string{rules.LabelCheck: engine.id, rules.LabelKind: string(rules.KindSnapshot)}

	for _, tag := range []string{"one:1", "two:2"} {
		fake.add(ResourceImage, &fakeObject{tags: []string{tag}, labels: labels})
	}

	before := len(fake.verbCalls("imageInspect"))

	listed, err := engine.listLabelled(t.Context(), rules.LabelCheck+"="+engine.id)
	if err != nil {
		t.Fatal(err)
	}

	var names []string

	for _, item := range listed {
		if item.Type != ResourceImage {
			continue
		}

		if item.Check != engine.id || item.Kind != rules.KindSnapshot {
			t.Errorf("listed image %s carries check %q, kind %q", item.Name, item.Check, item.Kind)
		}

		names = append(names, item.Name)
	}

	slices.Sort(names)

	if !slices.Equal(names, []string{"one:1", "two:2"}) {
		t.Errorf("listed images = %v", names)
	}

	if calls := len(fake.verbCalls("imageInspect")) - before; calls != 1 {
		t.Errorf("labelling two images made %d inspects, want one", calls)
	}
}

func occupiedSubnets(t *testing.T, engine *Engine) []string {
	t.Helper()

	occupied, err := engine.Occupied(t.Context())
	if err != nil {
		t.Fatal(err)
	}

	out := make([]string, 0, len(occupied))
	for _, o := range occupied {
		out = append(out, o.Prefix.String())
	}

	return out
}

func containsAll(got, want []string) bool {
	return !slices.ContainsFunc(want, func(w string) bool { return !slices.Contains(got, w) })
}
