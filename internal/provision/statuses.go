package provision

import (
	"context"
)

// StatusRead is one container's state, or why it could not be read.
type StatusRead struct {
	Err   error
	State State
}

// Statuses reads several containers' states, in the order given: a liveness check reads every relay
// or every dependency before and after each run, and one inspect answers for all of them. When it does
// not — one of them gone, most often — each is read alone with Status, so a failure is that container's
// own, worded as Status words it.
func (e *Engine) Statuses(ctx context.Context, cs []*Container) []StatusRead {
	if states, ok := e.statusesAtOnce(ctx, cs); ok {
		reads := make([]StatusRead, len(states))
		for i, state := range states {
			reads[i] = StatusRead{State: state}
		}

		return reads
	}

	reads := make([]StatusRead, len(cs))

	for i, c := range cs {
		state, err := e.Status(ctx, c)
		reads[i] = StatusRead{State: state, Err: err}
	}

	return reads
}

// statusesAtOnce is Statuses' one inspect, for containers this check owns.
func (e *Engine) statusesAtOnce(ctx context.Context, cs []*Container) ([]State, bool) {
	ids := make([]string, 0, len(cs))

	for _, c := range cs {
		if e.owns(c) != nil {
			return nil, false
		}

		ids = append(ids, c.id)
	}

	lines, ok := e.readMany(ctx, verbInspect, containerTemplate, ids)
	if !ok {
		return nil, false
	}

	states := make([]State, len(cs))

	for i, c := range cs {
		var report containerReport
		if decodeJSON(lines[c.id], &report) != nil {
			return nil, false
		}

		states[i] = report.state()
	}

	return states, true
}
