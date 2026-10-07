// Package identity reads a compose report's identity — every consumer's bucket, every finding's fault,
// repro and marks, the gates, the coverage, the closing counts — out of its rendered text. It is the
// one parser every acceptance test reads a report through, and a round trip ties it to
// report.Invocation.Render: every word it keys on is derived by rendering, never copied.
package identity

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/Wintersta7e/stutter/internal/policy"
	"github.com/Wintersta7e/stutter/internal/report"
)

// unknownExit is the exit of an identity read from stdout alone.
const unknownExit = -1

var (
	// errReport means the text is not a compose report the parser can read.
	errReport = errors.New("not a compose report")
	// seqPattern and filePattern read a repro's message sequences and their corpus files.
	seqPattern  = regexp.MustCompile(`#(\d+)`)
	filePattern = regexp.MustCompile(`#\d+ \(([^)]*)\)`)
)

// Consumer is one discovered consumer's place in the report.
type Consumer struct {
	Name     string
	Bucket   report.Bucket
	Admitted int
	Corpus   int
}

// Finding is one finding's identity.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Finding struct {
	Consumer string
	Fault    policy.Fault
	Status   report.Status
	Clause   string
	Mutated  string
	Repro    []uint64
	Files    []string
	Marks    []string
}

// Coverage is how far one fault was tried against one consumer.
type Coverage struct {
	Consumer    string
	Fault       policy.Fault
	Pairs       int
	Attempted   int
	Unexpressed int
	CutByBudget int
	Legal       bool
}

// Host is one external host the stub answered.
type Host struct {
	Name      string
	Calls     int
	Routed    int
	OffScript int
	TLS       bool
}

// Identity is what a compose report says, as values.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Identity struct {
	// Gates maps "<consumer> <gate>" to whether it held; only gates the report names are present.
	Gates map[string]bool
	// Buckets counts the discovered consumers in each bucket the closing line names.
	Buckets map[report.Bucket]int
	// Rows maps each header row's label to its lines: the row's own text first, then its details.
	Rows map[string][]string
	// Unnamed is the unnamed check's bucket; empty when there was none.
	Unnamed   report.Bucket
	Mode      string
	Consumers []Consumer
	Findings  []Finding
	Coverage  []Coverage
	Hosts     []Host
	// Discovered is the closing line's total.
	Discovered int
	// Exit is the process exit status, when known; stdout alone does not carry it.
	Exit int
	// Setup reports a check that could not be carried out as a whole.
	Setup bool
}

// WithExit returns the identity with its exit status set.
func (i Identity) WithExit(code int) Identity {
	i.Exit = code

	return i
}

// Text is the identity's canonical comparison form: one sorted line per consumer, gate, coverage
// line, finding and bucket count, then the exit when it is known.
func (i Identity) Text() string {
	var lines []string

	for _, c := range i.Consumers {
		lines = append(lines, fmt.Sprintf("consumer %s %s admitted=%d", c.Name, c.Bucket, c.Admitted))
	}

	for key, held := range i.Gates {
		lines = append(lines, fmt.Sprintf("gate %s held=%t", key, held))
	}

	for _, c := range i.Coverage {
		lines = append(lines, fmt.Sprintf("coverage %s %s legal=%t pairs=%d attempted=%d unexpressed=%d cut=%d",
			c.Consumer, c.Fault, c.Legal, c.Pairs, c.Attempted, c.Unexpressed, c.CutByBudget))
	}

	for _, f := range i.Findings {
		lines = append(lines, fmt.Sprintf("finding %s %s %s repro=%v files=%s marks=%s", f.Consumer, f.Fault,
			f.Status, f.Repro, strings.Join(f.Files, ","), strings.Join(f.Marks, ",")))
	}

	for bucket, n := range i.Buckets {
		lines = append(lines, fmt.Sprintf("bucket %s=%d", bucket, n))
	}

	lines = append(lines, "discovered "+strconv.Itoa(i.Discovered))

	if i.Unnamed != "" {
		lines = append(lines, "unnamed "+string(i.Unnamed))
	}

	if i.Setup {
		lines = append(lines, "setup")
	}

	slices.Sort(lines)

	if i.Exit != unknownExit {
		lines = append(lines, "exit "+strconv.Itoa(i.Exit))
	}

	return strings.Join(lines, "\n") + "\n"
}

// FromInvocation is the identity inv renders as, projected from its values.
func FromInvocation(inv report.Invocation) Identity {
	id := Identity{Exit: inv.ExitCode(), Setup: inv.Setup != nil, Gates: map[string]bool{}}
	if inv.Header != nil {
		projectHeader(&id, inv.Header)
	}

	if id.Setup {
		return id
	}

	judged := inv.Judged()
	slices.SortStableFunc(judged, func(a, b report.ConsumerCheck) int { return cmp.Compare(a.Name, b.Name) })

	total := corpusTotal(inv)
	id.Buckets = map[report.Bucket]int{}

	for _, bucket := range allBuckets() {
		injected := bucket == report.BucketPass || bucket == report.BucketFail || bucket == report.BucketWarn
		if !inv.GatesOnly || !injected {
			id.Buckets[bucket] = 0
		}
	}

	for _, c := range judged {
		id.Consumers = append(id.Consumers, Consumer{
			Name: c.Name, Bucket: c.Bucket(), Admitted: c.Admitted,
			Corpus: total,
		})
		id.Buckets[c.Bucket()]++
		projectCheck(&id, c.Name, c)
	}

	id.Discovered = len(judged)

	if inv.Unnamed != nil {
		id.Unnamed = inv.Unnamed.Bucket()

		if v, err := vocab(); err == nil {
			projectCheck(&id, v.unnamed, *inv.Unnamed)
		}
	}

	slices.SortStableFunc(id.Findings, compareFindings)

	return id
}

// projectHeader projects the header values the identity reads.
func projectHeader(i *Identity, h *report.Header) {
	if h.Mode != 0 {
		i.Mode = h.Mode.String()
	}

	if h.Hosts == nil {
		return
	}

	for _, tally := range *h.Hosts {
		i.Hosts = append(i.Hosts, Host{
			Name: tally.Host, Calls: tally.Calls, Routed: tally.Routed,
			OffScript: tally.OffScript, TLS: tally.TLS,
		})
	}
}

// projectCheck projects one consumer check's gates, coverage and findings, as its block renders them.
func projectCheck(i *Identity, name string, c report.ConsumerCheck) {
	bucket := c.Bucket()
	if bucket == report.BucketNotSelected || bucket == report.BucketNotCovered || bucket == report.BucketSetup {
		return
	}

	violated := c.Report.Violations()
	if len(violated) == 0 {
		for _, g := range c.Report.Gates {
			i.Gates[name+" "+string(g.Name)] = true
		}
	}

	for _, g := range violated {
		i.Gates[name+" "+string(g.Name)] = false
	}

	if bucket != report.BucketGate && !c.Report.GatesOnly {
		for _, line := range c.Report.Coverage {
			i.Coverage = append(i.Coverage, Coverage{
				Consumer: name, Fault: line.Fault, Legal: line.Legal,
				Pairs: line.Pairs, Attempted: line.Attempted, Unexpressed: line.Unexpressed,
				CutByBudget: line.CutByBudget,
			})
		}
	}

	for _, f := range c.Report.Findings {
		i.Findings = append(i.Findings, projectFinding(f))
	}
}

// projectFinding is one finding's identity.
func projectFinding(f report.Finding) Finding {
	out := Finding{
		Consumer: f.Consumer, Fault: f.Fault, Status: f.Status, Clause: oneLine(f.Clause),
		Mutated: oneLine(f.Mutated),
	}
	out.Repro, out.Files = reproOf(f.Repro)

	if f.Confidence != report.ConfidenceFirm {
		out.Marks = []string{string(f.Confidence)}
	}

	return out
}

// reproOf reads the sequences and files a repro names.
func reproOf(repro string) ([]uint64, []string) {
	seqMatches := seqPattern.FindAllStringSubmatch(repro, -1)
	fileMatches := filePattern.FindAllStringSubmatch(repro, -1)
	seqs := make([]uint64, 0, len(seqMatches))
	files := make([]string, 0, len(fileMatches))

	for _, m := range seqMatches {
		if n, err := strconv.ParseUint(m[1], 10, 64); err == nil {
			seqs = append(seqs, n)
		}
	}

	for _, m := range fileMatches {
		files = append(files, m[1])
	}

	return seqs, files
}

// corpusTotal is the corpus size a report renders.
func corpusTotal(inv report.Invocation) int {
	if inv.Header != nil && inv.Header.Corpus != nil {
		return len(inv.Header.Corpus.Messages)
	}

	most := 0
	for _, c := range inv.Consumers {
		most = max(most, c.Admitted)
	}

	return most
}

// compareFindings orders findings by consumer, fault and status, so two identities compare in one
// order.
func compareFindings(a, b Finding) int {
	return cmp.Or(cmp.Compare(a.Consumer, b.Consumer), cmp.Compare(a.Fault, b.Fault),
		cmp.Compare(a.Status, b.Status), cmp.Compare(fmt.Sprint(a.Repro), fmt.Sprint(b.Repro)))
}

// oneLine collapses every run of whitespace to one space, as the report renders a value.
func oneLine(text string) string {
	return strings.Join(strings.Fields(text), " ")
}
