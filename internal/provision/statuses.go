package provision

import (
	"bytes"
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

// statusesAtOnce is Statuses' one inspect: one line per container, in argument order, each the
// container it was asked for.
func (e *Engine) statusesAtOnce(ctx context.Context, cs []*Container) ([]State, bool) {
	if len(cs) == 0 {
		return nil, true
	}

	args := make([]arg, 0, len(cs)+1)
	args = append(args, arg{val: containerTemplate})

	for _, c := range cs {
		if e.owns(c) != nil {
			return nil, false
		}

		args = append(args, arg{val: c.id})
	}

	res, err := e.run.call(ctx, request{verb: verbInspect, args: args})
	if err != nil {
		return nil, false
	}

	lines := bytes.Split(bytes.TrimSpace(res.out), []byte("\n"))
	if len(lines) != len(cs) {
		return nil, false
	}

	states := make([]State, len(cs))

	for i, line := range lines {
		var report containerReport
		if decodeJSON(line, &report) != nil || report.ID != cs[i].id {
			return nil, false
		}

		states[i] = report.state()
	}

	return states, true
}
