package identity

import (
	"errors"
	"fmt"
	"regexp"
	"time"
)

var (
	// runLine is one run on stderr; checkStart names the check's ID and its private directory.
	runLine    = regexp.MustCompile(`(?m)^stutter: run consumer=(\S*) run=(\S+) fault=(\S+) elapsed=(\S+) span=(\S+)$`)
	checkStart = regexp.MustCompile(`(?m)^stutter: check id=([0-9a-f]+) dir=(\S+)$`)
	// errNoCheckStart means stderr carries no check-start line.
	errNoCheckStart = errors.New("no check-start line on stderr")
)

// Run is one run a check made, as its stderr line names it.
type Run struct {
	// Consumer is empty for the probe start, discovery and the unnamed check.
	Consumer string
	// Class is clean, fault, shrink, probe or discovery.
	Class string
	// Fault is the fault injected, or none.
	Fault string
	// Elapsed is the run's wall time; Span is publication to the end of the drain.
	Elapsed time.Duration
	Span    time.Duration
}

// RunLines reads every run line on stderr, in order.
func RunLines(stderr string) ([]Run, error) {
	matches := runLine.FindAllStringSubmatch(stderr, -1)
	runs := make([]Run, 0, len(matches))

	for _, m := range matches {
		elapsed, err := time.ParseDuration(m[4])
		if err != nil {
			return nil, fmt.Errorf("run line elapsed=%q: %w", m[4], err)
		}

		span, err := time.ParseDuration(m[5])
		if err != nil {
			return nil, fmt.Errorf("run line span=%q: %w", m[5], err)
		}

		runs = append(runs, Run{Consumer: m[1], Class: m[2], Fault: m[3], Elapsed: elapsed, Span: span})
	}

	return runs, nil
}

// CheckStart reads the check's ID and its private directory off stderr.
//
//nolint:nonamedreturns // two strings of one type: the names say which is which.
func CheckStart(stderr string) (checkID, privateDir string, err error) {
	m := checkStart.FindStringSubmatch(stderr)
	if m == nil {
		return "", "", errNoCheckStart
	}

	return m[1], m[2], nil
}
