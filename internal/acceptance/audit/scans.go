package audit

import (
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/auditlog"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/testgate"
)

// tagSnapshot is the engine's tags and the images tests made, at one moment.
type tagSnapshot struct {
	tags  map[string]string
	tests map[string]bool
}

// snapshotTags reads every tag and every test-made image.
func snapshotTags(t *testing.T, engine dockertest.Engine, docker *dockertest.Docker) tagSnapshot {
	t.Helper()

	key, _ := engine.TestLabel()
	tests := map[string]bool{}

	// Listed on both sides of the tag read: an image another test imports while the tags are read is
	// a test image all the same, and missing it would read its later removal as a moved tag.
	before := docker.Listing(t, key).Images
	tags := docker.ImageTags(t)

	for _, id := range append(before, docker.Listing(t, key).Images...) {
		tests[id] = true
	}

	return tagSnapshot{tags: tags, tests: tests}
}

// labelCheck is the label selector of one check's resources.
func labelCheck(checkID string) string {
	return rules.LabelCheck + "=" + checkID
}

// audit prints every scan's line and returns every condition the invocation broke. A deferred
// residue scan is left on r for Gone.
func (s *session) audit(t *testing.T, r *Result, before tagSnapshot) []string {
	t.Helper()

	check := checkValue(*r)

	var failures []string

	failures = append(failures, s.recorderScan(t, *r, check)...)
	failures = append(failures, s.tagsScan(t, before, check)...)

	if s.inv.DeferResidue {
		r.gone = s.deferredResidue(*r, check)
	} else {
		failures = append(failures, s.residueScan(t, *r, check)...)
	}

	failures = append(failures, s.decoysScan(t, check)...)
	failures = append(failures, s.secretsScan(t, *r, check)...)

	if s.inv.DSNDecoy != nil {
		failures = append(failures, s.dsnScan(t, check)...)
	}

	r.AuditLines = s.lines

	return failures
}

// line logs one audit line and keeps it, or returns why it could not be formatted.
func (s *session) line(t *testing.T, kind testgate.AuditKind, check string, counts ...int) []string {
	t.Helper()

	formatted, err := testgate.FormatAudit(kind, check, counts...)
	if err != nil {
		return []string{err.Error()}
	}

	t.Log(formatted)

	s.mu.Lock()
	s.lines = append(s.lines, formatted)
	s.mu.Unlock()

	return nil
}

// recorderScan judges the recorded calls against the invocation's expectation.
func (s *session) recorderScan(t *testing.T, r Result, check string) []string {
	t.Helper()

	summary := s.recorder.Summary(r.CheckID)

	foreign, err := auditlog.Adopted(summary, s.adopted)
	if errors.Is(err, auditlog.ErrNothingScanned) {
		foreign = 0
	}

	failures := s.line(t, testgate.AuditRecorder, check, summary.Calls, summary.Mutating, summary.Prune, foreign)
	shimCalls := len(r.Argv)

	fail := func(cond bool, format string, args ...any) {
		if cond {
			failures = append(failures, errorf(format, args...))
		}
	}

	switch s.inv.Expect {
	case Provisions:
		fail(summary.Calls == 0, "calls=0: the invocation bypassed the recorder")
		fail(summary.Mutating == 0, "mutating=0: a provisioning invocation changed nothing")
		fail(shimCalls == 0, "scanned-argv=0: no docker process ran through the shim")
	case NoMutation:
		fail(summary.Calls == 0, "calls=0: the invocation bypassed the recorder")
		fail(summary.Mutating != 0, "mutating=%d, want 0", summary.Mutating)
		fail(shimCalls == 0, "scanned-argv=0: no docker process ran through the shim")
	case NoDocker:
		fail(summary.Calls != 0 || shimCalls != 0, "calls=%d docker processes=%d, want none", summary.Calls, shimCalls)
	case Unreachable:
		fail(summary.Calls != 0, "calls=%d, want none to reach the engine", summary.Calls)
		fail(shimCalls == 0, "scanned-argv=0: no docker process ran through the shim")
	default:
		fail(true, "the invocation states no expectation")
	}

	fail(summary.Prune != 0, "prune=%d", summary.Prune)
	fail(foreign != 0, "foreign-touched=%d: %v", foreign, summary.Foreign)
	fail(summary.InspectFailures != 0, "%d containers could not be read back", summary.InspectFailures)

	return failures
}

// adoptedNow is everything the adopted checks own before the invocation acts on them: their image
// scheme and their labelled resources.
func (s *session) adoptedNow(t *testing.T) []string {
	t.Helper()

	var out []string

	for _, id := range s.inv.Adopt {
		out = append(out, rules.ImageDomain+"/"+id+"/")

		listing := s.docker.Listing(t, labelCheck(id))
		for _, list := range [][]string{listing.Containers, listing.Networks, listing.Volumes, listing.Images} {
			out = append(out, list...)
		}

		s.adoptedListing = appendListing(s.adoptedListing, listing)
	}

	return out
}

// appendListing is a with every resource of b added.
func appendListing(a, b dockertest.Listing) dockertest.Listing {
	a.Containers = append(a.Containers, b.Containers...)
	a.Networks = append(a.Networks, b.Networks...)
	a.Volumes = append(a.Volumes, b.Volumes...)
	a.Images = append(a.Images, b.Images...)

	return a
}

// tagsScan fails on a tag that existed before the invocation and moved.
func (s *session) tagsScan(t *testing.T, before tagSnapshot, check string) []string {
	t.Helper()

	after := snapshotTags(t, s.engine, s.docker)
	tests := maps.Clone(before.tests)
	maps.Copy(tests, after.tests)

	moved, err := auditlog.Moved(before.tags, after.tags, tests)
	if err != nil {
		return []string{"tags: " + err.Error() + ": the engine held no tag before the invocation"}
	}

	failures := s.line(t, testgate.AuditTags, check, len(before.tags), len(moved))
	if len(moved) > 0 {
		failures = append(failures, errorf("tags moved: %v", moved))
	}

	return failures
}

// residue scans what the invocation created and what carries its label, adopted checks included:
// what they held when the invocation began, and what carries their label now.
//
//nolint:nonamedreturns // two counts of one type: the names say which is which.
func (s *session) residue(t *testing.T, r Result) (remaining, scanned int, err error) {
	t.Helper()

	labelled := appendListing(dockertest.Listing{}, s.adoptedListing)

	for _, id := range append([]string{r.CheckID}, s.inv.Adopt...) {
		if id == "" {
			continue
		}

		labelled = appendListing(labelled, s.docker.Listing(t, labelCheck(id)))
	}

	remaining, scanned, err = auditlog.Remaining(s.recorder.Created(), labelled,
		func(what dockertest.Object, id string) bool { return s.docker.Inspect(t, what, id) != nil })
	if err != nil {
		return 0, 0, fmt.Errorf("residue: %w", err)
	}

	return remaining, scanned, nil
}

// residueScan fails when anything remains, unless the invocation keeps its resources.
func (s *session) residueScan(t *testing.T, r Result, check string) []string {
	t.Helper()

	remaining, scanned, err := s.residue(t, r)
	if err != nil && !errors.Is(err, auditlog.ErrNothingScanned) {
		return []string{err.Error()}
	}

	failures := s.line(t, testgate.AuditResidue, check, scanned, remaining)

	switch {
	case scanned == 0 && s.inv.Expect == Provisions:
		failures = append(failures, "residue: a provisioning invocation created nothing to scan")
	case remaining > 0 && !s.inv.Keep:
		failures = append(failures, errorf("residue remaining=%d", remaining))
	default:
	}

	return failures
}

// deferredResidue is the residue scan Gone runs.
func (s *session) deferredResidue(r Result, check string) func(t *testing.T) {
	return func(t *testing.T) {
		t.Helper()

		remaining, scanned, err := s.residue(t, r)
		if err != nil {
			t.Errorf("residue: %v", err)

			return
		}

		for _, f := range s.line(t, testgate.AuditResidue, check, scanned, remaining) {
			t.Error(f)
		}

		if remaining > 0 {
			t.Errorf("residue remaining=%d", remaining)
		}
	}
}

// decoysScan fails unless every planted decoy survived unchanged.
func (s *session) decoysScan(t *testing.T, check string) []string {
	t.Helper()

	planted, survived := s.decoys.Verify(t)
	failures := s.line(t, testgate.AuditDecoys, check, planted, survived)

	switch {
	case planted == 0:
		failures = append(failures, "decoys planted=0: nothing was planted to survive")
	case survived != planted:
		failures = append(failures, errorf("decoys survived=%d of planted=%d", survived, planted))
	default:
	}

	return failures
}

// dsnScan fails when the DSN decoy saw a connection or lost its sentinel.
func (s *session) dsnScan(t *testing.T, check string) []string {
	t.Helper()

	connections := s.inv.DSNDecoy.Connections()
	failures := s.line(t, testgate.AuditDSNDecoy, check, connections)

	if connections != 0 {
		failures = append(failures, errorf("dsn-decoy connections=%d", connections))
	}

	if !s.inv.DSNDecoy.SentinelIntact(t) {
		failures = append(failures, "the DSN decoy's sentinel row changed")
	}

	return failures
}

// secretsScan fails when the sentinel reached stdout, stderr, a file the check wrote, or a docker
// argv; a scan of no file, or of no argv where docker ran, is a failure of its own.
func (s *session) secretsScan(t *testing.T, r Result, check string) []string {
	t.Helper()

	files := slices.Concat([]string{r.Stdout, r.Stderr}, filesUnder(r.PrivateDir), filesUnder(s.stateDir))

	_, argvText := s.shim.calls()

	var argv []string
	if argvText != "" {
		argv = []string{argvText}
	}

	hits, err := auditlog.Hits(r.Sentinel, files, argv)
	if err != nil {
		return []string{"secrets: " + err.Error()}
	}

	failures := s.line(t, testgate.AuditSecrets, check, hits, len(files), len(r.Argv))
	if hits > 0 {
		failures = append(failures, errorf("sentinel-hits=%d: a secret reached the output", hits))
	}

	return failures
}

// filesUnder reads every regular file under dir; a missing dir holds none.
func filesUnder(dir string) []string {
	if dir == "" {
		return nil
	}

	var out []string

	// An entry that cannot be read is skipped: the scanned-files count shows what was read.
	walkErr := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() {
			if content, readErr := os.ReadFile(path); readErr == nil { //nolint:gosec // the check's own dirs.
				out = append(out, string(content))
			}
		}

		return nil
	})
	if walkErr != nil {
		return out
	}

	return out
}
