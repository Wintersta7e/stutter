package identity

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/Wintersta7e/stutter/internal/corpus"
	"github.com/Wintersta7e/stutter/internal/gate"
	"github.com/Wintersta7e/stutter/internal/harness"
	"github.com/Wintersta7e/stutter/internal/policy"
	httpproxy "github.com/Wintersta7e/stutter/internal/proxy/http"
	"github.com/Wintersta7e/stutter/internal/report"
)

// Markers stand in for values in the probes the vocabulary is rendered from: each is unlike anything
// the report writes around it, so it can be found and replaced by a capture group.
const (
	markName    = "probeconsumerzq"
	markOther   = "otherprobezq"
	markRepro   = "reproMARKzq"
	markClause  = "clauseMARKzq"
	markMutated = "mutatedMARKzq"
	markSummary = "summaryMARKzq"
	markHost    = "host.markzq.test"
	markSetup   = "setupMARKzq"
	markReason  = "reasonMARKzq"
	// Counts the probes render: three digits apart from each other and from every count the probe
	// renders around them, and never grouped by a separator.
	countAdmitted = 386
	countTotal    = 529
	countPairs    = 704
	countCalls    = 902
	countOff      = 58
	countRouted   = 17
	probeTotal    = 4
)

// errVocabulary means a probe did not render the way the parser derives its vocabulary from.
var errVocabulary = errors.New("the report's vocabulary could not be derived")

// wordOf is one rendered word and the value it stands for.
type wordOf[T any] struct {
	value T
	word  string
}

// group is one value a template turns into a capture group.
type group struct {
	text, pattern string
}

// vocabulary is every word and line shape the parser keys on, each derived by rendering a probe
// invocation through report.Invocation.Render: none is a copy of a report sentence.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type vocabulary struct {
	violated   *regexp.Regexp
	illegal    *regexp.Regexp
	discovered *regexp.Regexp
	counts     *regexp.Regexp
	clause     string
	closing    string
	setup      string
	indent     string
	gatesHeld  string
	heldEnd    string
	tlsWord    string
	unnamed    string
	mutated    string
	repro      string
	scan       []*regexp.Regexp
	head       []*regexp.Regexp
	hosts      []*regexp.Regexp
	faults     []wordOf[policy.Fault]
	buckets    []wordOf[report.Bucket]
	statuses   []wordOf[report.Status]
	coverage   []*regexp.Regexp
}

// vocab is derived once per process.
var vocab = sync.OnceValues(derive) //nolint:gochecknoglobals // derived once, from the renderer, for every parse.

// derive renders the probes and reads the vocabulary off them.
func derive() (*vocabulary, error) {
	v := &vocabulary{}

	for _, step := range []func(*vocabulary) error{
		deriveBuckets, deriveHeads, deriveScan, deriveFindings, deriveGates, deriveCoverage, deriveClosing,
		deriveUnnamed, deriveSetup,
		deriveHeader,
	} {
		if err := step(v); err != nil {
			return nil, err
		}
	}

	return v, nil
}

// render renders inv, or fails the derivation.
func render(inv report.Invocation) ([]string, error) {
	var out strings.Builder
	if err := inv.Render(&out); err != nil {
		return nil, fmt.Errorf("%w: render a probe: %w", errVocabulary, err)
	}

	return strings.Split(out.String(), "\n"), nil
}

// lineWith returns the first rendered line containing marker.
func lineWith(lines []string, marker string) (string, error) {
	for _, line := range lines {
		if strings.Contains(line, marker) {
			return line, nil
		}
	}

	return "", fmt.Errorf("%w: no line carries %q", errVocabulary, marker)
}

// before is the text of line before marker.
func before(line, marker string) (string, error) {
	text, _, found := strings.Cut(line, marker)
	if !found {
		return "", fmt.Errorf("%w: %q does not carry %q", errVocabulary, line, marker)
	}

	return text, nil
}

// template turns a rendered text into a pattern: the text itself, each group's value a capture
// group. A number is replaced only where it stands as a whole number.
func template(text string, groups ...group) (*regexp.Regexp, error) {
	pattern := regexp.QuoteMeta(text)

	for _, g := range groups {
		// The pattern holds the text quoted, so the finder looks for the quoted form.
		quoted := regexp.QuoteMeta(g.text)
		finder := regexp.MustCompile(`(^|[^0-9])(` + regexp.QuoteMeta(quoted) + `)([^0-9]|$)`)

		at := finder.FindStringSubmatchIndex(pattern)
		if at == nil {
			return nil, fmt.Errorf("%w: %q does not carry %q", errVocabulary, text, g.text)
		}

		pattern = pattern[:at[4]] + g.pattern + pattern[at[5]:]
	}

	compiled, err := regexp.Compile("^" + pattern + "$")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errVocabulary, err)
	}

	return compiled, nil
}

// number is a count's capture group.
func number(n int) group {
	return group{text: strconv.Itoa(n), pattern: `(\d[\d,]*)`}
}

// heldGate is a gate that held.
func heldGate(name report.Gate) report.GateCheck {
	return report.GateCheck{Name: name, Result: gate.Result{Class: gate.ClassMatch, Index: -1}}
}

// checked is a consumer check in bucket, for a probe.
func checked(bucket report.Bucket) report.ConsumerCheck {
	c := report.ConsumerCheck{Name: markName, Outcome: report.OutcomeChecked, Admitted: 1}
	c.Report.Gates = []report.GateCheck{heldGate(report.GateObservation)}
	c.Report.Coverage = []report.Coverage{{Fault: policy.FaultDuplicate, Legal: true, Pairs: 1, Attempted: 1}}

	switch bucket { //nolint:exhaustive // the other buckets are not checked consumers.
	case report.BucketGate:
		c.Report.Gates[0].Result = gate.Result{Class: gate.ClassFieldDrift, Index: 0}
	case report.BucketFail:
		c.Report.Findings = []report.Finding{{Consumer: markName, Status: report.StatusFail}}
	case report.BucketWarn:
		c.Report.Findings = []report.Finding{{Consumer: markName, Status: report.StatusWarn}}
	case report.BucketHeld:
		c.Report.Coverage[0].Attempted, c.Report.Coverage[0].Unexpressed = 0, 1
	default:
	}

	return c
}

// probeFor is a one-consumer invocation whose consumer lands in bucket.
func probeFor(bucket report.Bucket) report.Invocation {
	var c report.ConsumerCheck

	switch bucket { //nolint:exhaustive // the rest are checked consumers.
	case report.BucketNotSelected:
		c = report.ConsumerCheck{Name: markName, Outcome: report.OutcomeNotSelected}
	case report.BucketNotCovered:
		c = report.ConsumerCheck{Name: markName, Outcome: report.OutcomeNotCovered}
	case report.BucketSetup:
		c = report.ConsumerCheck{Name: markName, Outcome: report.OutcomeSetup, Reason: markReason}
	default:
		c = checked(bucket)
	}

	return report.Invocation{Consumers: []report.ConsumerCheck{c}}
}

// allBuckets are the buckets, in the closing line's order.
func allBuckets() []report.Bucket {
	return []report.Bucket{
		report.BucketNotSelected, report.BucketNotCovered, report.BucketSetup, report.BucketGate,
		report.BucketFail, report.BucketWarn, report.BucketHeld, report.BucketPass,
	}
}

// longestFirst orders words so a word that begins another is tried after it.
func longestFirst[T any](words []wordOf[T]) {
	slices.SortFunc(words, func(a, b wordOf[T]) int { return len(b.word) - len(a.word) })
}

// deriveBuckets reads each bucket's word off a consumer block head.
func deriveBuckets(v *vocabulary) error {
	for _, bucket := range allBuckets() {
		probe := probeFor(bucket)
		if got := probe.Consumers[0].Bucket(); got != bucket {
			return fmt.Errorf("%w: the %s probe lands in %s", errVocabulary, bucket, got)
		}

		lines, err := render(probe)
		if err != nil {
			return err
		}

		head, err := lineWith(lines, markName)
		if err != nil {
			return err
		}

		word, err := before(head, markName)
		if err != nil {
			return err
		}

		v.buckets = append(v.buckets, wordOf[report.Bucket]{value: bucket, word: strings.TrimSpace(word)})
	}

	longestFirst(v.buckets)

	return nil
}

// deriveHeads reads the block head's shape — what follows the bucket word and the name, for a
// discovered consumer and for the unnamed check — and the scan line's, over a corpus of one message
// and of many.
func deriveHeads(v *vocabulary) error {
	for _, total := range []int{1, countTotal} {
		consumers := []report.ConsumerCheck{
			{Name: markName, Outcome: report.OutcomeNotCovered, Admitted: countAdmitted},
		}

		for index := 1; index < probeTotal; index++ {
			consumers = append(consumers,
				report.ConsumerCheck{Name: markOther + strconv.Itoa(index), Outcome: report.OutcomeNotCovered})
		}

		unnamed := checked(report.BucketPass)
		unnamed.Name, unnamed.Admitted = "", countOff

		header := &report.Header{Corpus: &corpus.Loaded{Messages: make([]corpus.Message, total)}}

		lines, err := render(report.Invocation{Header: header, Consumers: consumers, Unnamed: &unnamed})
		if err != nil {
			return err
		}

		if err := v.addHead(lines, total); err != nil {
			return err
		}
	}

	return nil
}

// addHead derives the head and scan patterns from one rendered probe: a discovered consumer's head
// after its name, and the unnamed check's from its admitted count on.
func (v *vocabulary) addHead(lines []string, total int) error {
	named, err := lineWith(lines, markName+" ")
	if err != nil {
		return err
	}

	unnamed, err := lineWith(lines, " "+strconv.Itoa(countOff)+" ")
	if err != nil {
		return err
	}

	for _, rest := range []struct {
		text  string
		count int
	}{
		{strings.TrimSpace(named[strings.Index(named, markName)+len(markName):]), countAdmitted},
		{unnamed[strings.Index(unnamed, " "+strconv.Itoa(countOff)+" ")+1:], countOff},
	} {
		pattern, err := template(rest.text, number(rest.count), number(total))
		if err != nil {
			return err
		}

		v.head = append(v.head, pattern)
	}

	return nil
}

// deriveScan reads the scan line's shape — the line after the header — for one consumer and many,
// over a corpus of one message and of many.
func deriveScan(v *vocabulary) error {
	for _, consumers := range []int{1, probeTotal} {
		for _, total := range []int{1, countTotal} {
			inv := report.Invocation{
				Header: &report.Header{Corpus: &corpus.Loaded{Messages: make([]corpus.Message, total)}},
			}

			for index := range consumers {
				inv.Consumers = append(inv.Consumers,
					report.ConsumerCheck{Name: markOther + strconv.Itoa(index), Outcome: report.OutcomeNotCovered})
			}

			lines, err := render(inv)
			if err != nil {
				return err
			}

			blank := slices.Index(lines, "")
			if blank < 0 || blank+1 >= len(lines) {
				return fmt.Errorf("%w: no line after the header", errVocabulary)
			}

			scan, err := template(lines[blank+1], number(consumers), number(total))
			if err != nil {
				return err
			}

			v.scan = append(v.scan, scan)
		}
	}

	return nil
}

// allFaults are the faults a report names.
func allFaults() []policy.Fault {
	return []policy.Fault{
		policy.FaultDuplicate, policy.FaultCrashBeforeAck, policy.FaultDelay, policy.FaultReorder,
		policy.FaultConcurrent, policy.FaultDrop,
	}
}

// findingProbe is an invocation holding one finding.
func findingProbe(fault policy.Fault, status report.Status) report.Invocation {
	c := checked(report.BucketPass)
	c.Report.Findings = []report.Finding{{
		Consumer: markName, Fault: fault, Status: status, Summary: markSummary, Repro: markRepro,
		Mutated: markMutated, Clause: markClause,
	}}

	return report.Invocation{Consumers: []report.ConsumerCheck{c}}
}

// deriveFindings reads each fault's words, each status's word, and each detail line's label off a
// rendered finding.
func deriveFindings(v *vocabulary) error {
	for _, fault := range allFaults() {
		lines, err := render(findingProbe(fault, report.StatusFail))
		if err != nil {
			return err
		}

		verdict, err := lineWith(lines, markSummary)
		if err != nil {
			return err
		}

		words := verdict[strings.Index(verdict, markName)+len(markName) : strings.Index(verdict, markSummary)]
		v.faults = append(v.faults, wordOf[policy.Fault]{value: fault, word: strings.TrimSpace(words)})
	}

	longestFirst(v.faults)

	for _, status := range []report.Status{report.StatusFail, report.StatusWarn} {
		lines, err := render(findingProbe(policy.FaultDuplicate, status))
		if err != nil {
			return err
		}

		verdict, err := lineWith(lines, markSummary)
		if err != nil {
			return err
		}

		word, err := before(verdict, markName)
		if err != nil {
			return err
		}

		v.statuses = append(v.statuses, wordOf[report.Status]{value: status, word: strings.TrimSpace(word)})
	}

	return v.detailLabels()
}

// detailLabels reads the labels of a finding's detail lines, and the detail indent.
func (v *vocabulary) detailLabels() error {
	lines, err := render(findingProbe(policy.FaultDuplicate, report.StatusFail))
	if err != nil {
		return err
	}

	for marker, label := range map[string]*string{markRepro: &v.repro, markClause: &v.clause, markMutated: &v.mutated} {
		line, err := lineWith(lines, marker)
		if err != nil {
			return err
		}

		text, err := before(line, marker)
		if err != nil {
			return err
		}

		*label = strings.TrimSpace(text)

		if marker == markRepro {
			v.indent = line[:len(line)-len(strings.TrimLeft(line, " "))]
		}
	}

	return nil
}

// deriveGates reads the gates-held line's label and the violated gate line's shape.
func deriveGates(v *vocabulary) error {
	probe := probeFor(report.BucketPass)
	probe.Consumers[0].Report.Gates = []report.GateCheck{heldGate(report.GateObservation)}

	lines, err := render(probe)
	if err != nil {
		return err
	}

	held, err := lineWith(lines, string(report.GateObservation))
	if err != nil {
		return err
	}

	at := strings.Index(held, string(report.GateObservation))
	v.gatesHeld, v.heldEnd = held[:at], held[at+len(report.GateObservation):]

	lines, err = render(probeFor(report.BucketGate))
	if err != nil {
		return err
	}

	violated, err := lineWith(lines, string(report.GateObservation))
	if err != nil {
		return err
	}

	// The gate's name sits in a padded column: whatever pads it, one space or many, stays a gap.
	at = strings.Index(violated, string(report.GateObservation))
	word, suffix := strings.TrimSpace(violated[:at]), strings.TrimSpace(violated[at+len(report.GateObservation):])
	v.violated = regexp.MustCompile("^" + regexp.QuoteMeta(word) + " +(.+?) +" + regexp.QuoteMeta(suffix) + "$")

	return nil
}

// deriveCoverage reads a legal fault's coverage line, over one pair and many, and an illegal one's.
func deriveCoverage(v *vocabulary) error {
	for _, pairs := range []int{1, countPairs} {
		probe := probeFor(report.BucketPass)
		probe.Consumers[0].Report.Coverage = []report.Coverage{{
			Fault: policy.FaultDuplicate, Legal: true, Pairs: pairs, Attempted: countAdmitted, Unexpressed: countCalls,
			CutByBudget: countTotal,
		}}

		pattern, err := coverageLine(v, probe, number(pairs), number(countAdmitted), number(countCalls),
			number(countTotal))
		if err != nil {
			return err
		}

		v.coverage = append(v.coverage, pattern)
	}

	probe := probeFor(report.BucketPass)
	probe.Consumers[0].Report.Coverage = []report.Coverage{
		{Fault: policy.FaultDuplicate, Legal: true, Pairs: 1, Attempted: 1},
		{Fault: policy.FaultDelay, Clause: markClause},
	}

	var err error

	v.illegal, err = coverageLine(v, probe, group{text: markClause, pattern: `(.*)`})

	return err
}

// coverageLine derives one coverage line's pattern, its fault words a capture group.
func coverageLine(v *vocabulary, probe report.Invocation, groups ...group) (*regexp.Regexp, error) {
	lines, err := render(probe)
	if err != nil {
		return nil, err
	}

	last := probe.Consumers[0].Report.Coverage[len(probe.Consumers[0].Report.Coverage)-1]

	words := ""

	for _, f := range v.faults {
		if f.value == last.Fault {
			words = f.word
		}
	}

	line, err := lineWith(lines, words+":")
	if err != nil {
		return nil, err
	}

	return template(strings.TrimSpace(line), append([]group{{text: words, pattern: `(.+?)`}}, groups...)...)
}

// deriveClosing reads the closing line's label, how it spells one bucket's count and the discovered
// total, and the unnamed check's name.
func deriveClosing(v *vocabulary) error {
	probe := report.Invocation{}

	for index := range probeTotal {
		probe.Consumers = append(probe.Consumers,
			report.ConsumerCheck{Name: markOther + strconv.Itoa(index), Outcome: report.OutcomeNotSelected})
	}

	lines, err := render(probe)
	if err != nil {
		return err
	}

	first := string(report.BucketNotSelected) + " " + strconv.Itoa(probeTotal)

	closing, err := lineWith(lines, first)
	if err != nil {
		return err
	}

	if v.closing, err = before(closing, first); err != nil {
		return err
	}

	names := make([]string, 0, len(allBuckets()))
	for _, b := range allBuckets() {
		names = append(names, regexp.QuoteMeta(string(b)))
	}

	v.counts = regexp.MustCompile(`(` + strings.Join(names, "|") + `) (\d[\d,]*)`)

	last := string(report.BucketPass) + " 0"

	tail := closing[strings.Index(closing, last)+len(last):]
	if v.discovered, err = template(tail, number(probeTotal)); err != nil {
		return err
	}

	v.discovered = regexp.MustCompile(strings.TrimSuffix(strings.TrimPrefix(v.discovered.String(), "^"), "$"))

	return nil
}

// deriveUnnamed reads the unnamed check's name off its block head.
func deriveUnnamed(v *vocabulary) error {
	unnamed := checked(report.BucketPass)
	unnamed.Name = ""

	lines, err := render(report.Invocation{Unnamed: &unnamed})
	if err != nil {
		return err
	}

	for _, line := range lines {
		if head, ok := v.blockHead(line); ok {
			v.unnamed = head.name
		}
	}

	if v.unnamed == "" {
		return fmt.Errorf("%w: the unnamed check's name", errVocabulary)
	}

	return nil
}

// deriveSetup reads the label a whole-check setup error opens with.
func deriveSetup(v *vocabulary) error {
	lines, err := render(report.Invocation{Setup: errors.New(markSetup)}) //nolint:err113 // a probe's marker.
	if err != nil {
		return err
	}

	line, err := lineWith(lines, markSetup)
	if err != nil {
		return err
	}

	v.setup, err = before(line, markSetup)

	return err
}

// deriveHeader reads the external-host line's shape: over one call and many, answered by default and
// by a route, and the word for a host reached over TLS.
func deriveHeader(v *vocabulary) error {
	secure, err := hostLine(1, 0, true)
	if err != nil {
		return err
	}

	plain, err := hostLine(1, 0, false)
	if err != nil {
		return err
	}

	v.tlsWord = differingWord(secure, plain)
	if v.tlsWord == "" {
		return fmt.Errorf("%w: the TLS word", errVocabulary)
	}

	for _, calls := range []int{1, countCalls} {
		for _, routed := range []int{0, countRouted} {
			line, err := hostLine(calls, routed, true)
			if err != nil {
				return err
			}

			groups := []group{{text: markHost, pattern: `(.+?)`}, number(calls), {text: v.tlsWord, pattern: `(\S+)`}}
			if routed > 0 {
				groups = append(groups, number(routed))
			}

			pattern, err := template(line, append(groups, number(countOff))...)
			if err != nil {
				return err
			}

			v.hosts = append(v.hosts, pattern)
		}
	}

	return nil
}

// hostLine renders one external host's line.
func hostLine(calls, routed int, tls bool) (string, error) {
	tallies := []httpproxy.HostTally{{Host: markHost, Calls: calls, Routed: routed, OffScript: countOff, TLS: tls}}

	lines, err := render(report.Invocation{Header: &report.Header{Hosts: &tallies, Mode: harness.ModeGateway}})
	if err != nil {
		return "", err
	}

	line, err := lineWith(lines, markHost)

	return strings.TrimSpace(line), err
}

// differingWord is the word of a that b does not have at the same place.
func differingWord(a, b string) string {
	wordsA, wordsB := strings.Fields(a), strings.Fields(b)
	if len(wordsA) != len(wordsB) {
		return ""
	}

	for index := range wordsA {
		if wordsA[index] != wordsB[index] {
			return strings.TrimRight(wordsA[index], ",")
		}
	}

	return ""
}
