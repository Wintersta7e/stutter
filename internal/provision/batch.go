package provision

import (
	"bytes"
	"context"
	"slices"
)

// readMany reads several objects with one call of an inspect verb, each line keyed by the "id" its
// template prints. It reports false unless the call succeeded and answered every ID asked: an engine
// that cannot find one of them fails the whole call, so the caller reads each alone, and a missing
// object is then proven absent as read proves it.
func (e *Engine) readMany(ctx context.Context, v verb, template string, ids []string) (map[string][]byte, bool) {
	lines := map[string][]byte{}
	if len(ids) == 0 {
		return lines, true
	}

	args := make([]arg, 0, len(ids)+1)
	args = append(args, arg{val: template})

	for _, id := range ids {
		args = append(args, arg{val: id})
	}

	res, err := e.run.call(ctx, request{verb: v, args: args})
	if err != nil {
		return nil, false
	}

	for line := range bytes.Lines(res.out) {
		if line = bytes.TrimSpace(line); len(line) == 0 {
			continue
		}

		var head struct {
			ID string `json:"id"`
		}

		if decodeJSON(line, &head) != nil {
			return nil, false
		}

		lines[head.ID] = line
	}

	if slices.ContainsFunc(ids, func(id string) bool { return lines[id] == nil }) {
		return nil, false
	}

	return lines, true
}
