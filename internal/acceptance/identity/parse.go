package identity

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/Wintersta7e/stutter/internal/harness"
	"github.com/Wintersta7e/stutter/internal/policy"
	"github.com/Wintersta7e/stutter/internal/report"
)

// head is one consumer block's opening line, read.
type head struct {
	name     string
	bucket   report.Bucket
	admitted int
	total    int
}

// blockHead reads a consumer block's opening line: a bucket word, the name, and what it admitted.
func (v *vocabulary) blockHead(line string) (head, bool) {
	for _, b := range v.buckets {
		rest, ok := strings.CutPrefix(line, b.word+" ")
		if !ok {
			continue
		}

		rest = strings.TrimLeft(rest, " ")

		for _, pattern := range v.head {
			// The name is everything before the widest run of spaces that leaves the rest matching.
			for at := strings.Index(rest, " "); at > 0; at = nextSpace(rest, at) {
				tail := strings.TrimLeft(rest[at:], " ")
				if m := pattern.FindStringSubmatch(tail); m != nil {
					return head{name: rest[:at], bucket: b.value, admitted: atoi(m[1]), total: atoi(m[2])}, true
				}
			}
		}
	}

	return head{}, false
}

// nextSpace is the index of the next space after a run of spaces starting at at, or -1.
func nextSpace(s string, at int) int {
	for at < len(s) && s[at] == ' ' {
		at++
	}

	next := strings.Index(s[at:], " ")
	if next < 0 {
		return -1
	}

	return at + next
}

// atoi reads a count as the report renders it, group separators included.
func atoi(text string) int {
	n, err := strconv.Atoi(strings.ReplaceAll(text, ",", ""))
	if err != nil {
		return 0
	}

	return n
}

// parser is one parse's state.
type parser struct {
	v       *vocabulary
	finding *Finding
	current string
	id      Identity
}

// Parse reads a compose report's identity from its rendered text.
func Parse(stdout string) (Identity, error) {
	v, err := vocab()
	if err != nil {
		return Identity{}, err
	}

	p := &parser{v: v, id: Identity{Exit: unknownExit, Gates: map[string]bool{}, Rows: map[string][]string{}}}
	lines := strings.Split(strings.TrimRight(stdout, "\n"), "\n")

	body := p.header(lines)
	if body < 0 {
		return Identity{}, fmt.Errorf("%w: no scan line and no setup line", errReport)
	}

	if p.id.Setup {
		return p.id, nil
	}

	for _, line := range lines[body:] {
		p.line(line)
	}

	if p.id.Buckets == nil {
		return Identity{}, fmt.Errorf("%w: no closing line", errReport)
	}

	slices.SortStableFunc(p.id.Findings, compareFindings)

	return p.id, nil
}

// header reads the header rows up to the scan line, and returns the index of the first body line;
// -1 when there is none. A whole-check setup line ends the report there.
func (p *parser) header(lines []string) int {
	label := ""

	for index, line := range lines {
		if strings.HasPrefix(line, p.v.setup) {
			p.id.Setup = true
			p.readRows()

			return index
		}

		for _, scan := range p.v.scan {
			if scan.MatchString(line) {
				p.readRows()

				return index + 1
			}
		}

		switch {
		case line == "":
		case strings.HasPrefix(line, " "):
			if label != "" {
				p.id.Rows[label] = append(p.id.Rows[label], strings.TrimSpace(line))
			}
		default:
			name, text, _ := strings.Cut(line, ":")
			label = name + ":"
			p.id.Rows[label] = []string{strings.TrimSpace(text)}
		}
	}

	return -1
}

// readRows reads the mode and the external hosts off the header rows.
func (p *parser) readRows() {
	for label, lines := range p.id.Rows {
		for _, line := range lines[1:] {
			for _, pattern := range p.v.hosts {
				if host, ok := p.host(pattern.FindStringSubmatch(line), pattern.NumSubexp()); ok {
					p.id.Hosts = append(p.id.Hosts, host)
				}
			}
		}

		if mode, _, _ := strings.Cut(lines[0], " "); label != "" && isMode(mode) {
			p.id.Mode = mode
		}
	}

	slices.SortFunc(p.id.Hosts, func(a, b Host) int { return strings.Compare(a.Name, b.Name) })
}

// host reads one external host line's groups: host, calls, transport, routed when routed, off-script.
func (p *parser) host(m []string, groups int) (Host, bool) {
	if m == nil {
		return Host{}, false
	}

	h := Host{Name: m[1], Calls: atoi(m[2]), TLS: m[3] == p.v.tlsWord, OffScript: atoi(m[groups])}
	if groups == 5 { //nolint:mnd // a routed host's line carries one more group.
		h.Routed = atoi(m[4])
	}

	return h, true
}

// isMode reports whether a row's first word names a host-address mode.
func isMode(word string) bool {
	return word == harness.ModeGateway.String() || word == harness.ModeHostAlias.String()
}

// line reads one body line.
func (p *parser) line(line string) {
	if h, ok := p.v.blockHead(line); ok {
		p.startBlock(h)

		return
	}

	if rest, ok := strings.CutPrefix(line, p.v.closing); ok {
		p.closing(rest)

		return
	}

	if p.findingHead(line) {
		return
	}

	trimmed := strings.TrimSpace(line)

	switch {
	case p.finding != nil && strings.HasPrefix(line, p.v.indent):
		p.findingDetail(trimmed)
	case p.current != "" && strings.HasPrefix(line, p.v.gatesHeld):
		names := strings.TrimSuffix(strings.TrimPrefix(line, p.v.gatesHeld), p.v.heldEnd)
		for g := range strings.SplitSeq(names, ", ") {
			p.id.Gates[p.current+" "+g] = true
		}
	case p.current != "":
		p.blockDetail(line, trimmed)
	default:
	}
}

// startBlock opens a consumer's block.
func (p *parser) startBlock(h head) {
	p.current, p.finding = h.name, nil

	if h.name == p.v.unnamed {
		p.id.Unnamed = h.bucket

		return
	}

	p.id.Consumers = append(p.id.Consumers, Consumer{
		Name: h.name, Bucket: h.bucket, Admitted: h.admitted,
		Corpus: h.total,
	})
}

// blockDetail reads a line inside a consumer's block: a violated gate or a coverage line.
func (p *parser) blockDetail(line, trimmed string) {
	if m := p.v.violated.FindStringSubmatch(line); m != nil {
		p.id.Gates[p.current+" "+strings.TrimSpace(m[1])] = false

		return
	}

	for _, pattern := range p.v.coverage {
		if m := pattern.FindStringSubmatch(trimmed); m != nil {
			p.id.Coverage = append(p.id.Coverage, Coverage{
				Consumer: p.current, Fault: p.fault(m[1]), Legal: true, Pairs: atoi(m[2]), Attempted: atoi(m[3]),
				Unexpressed: atoi(m[4]), CutByBudget: atoi(m[5]),
			})

			return
		}
	}

	if m := p.v.illegal.FindStringSubmatch(trimmed); m != nil {
		p.id.Coverage = append(p.id.Coverage, Coverage{Consumer: p.current, Fault: p.fault(m[1])})
	}
}

// fault is the fault a report's words name.
func (p *parser) fault(words string) policy.Fault {
	for _, f := range p.v.faults {
		if f.word == words {
			return f.value
		}
	}

	return policy.Fault(words)
}

// findingHead reads a finding's verdict line and opens it.
func (p *parser) findingHead(line string) bool {
	for _, s := range p.v.statuses {
		rest, ok := strings.CutPrefix(line, s.word+" ")
		if !ok {
			continue
		}

		consumer, afterConsumer, found := strings.Cut(strings.TrimLeft(rest, " "), " ")
		if !found {
			continue
		}

		afterConsumer = strings.TrimLeft(afterConsumer, " ")

		for _, f := range p.v.faults {
			if strings.HasPrefix(afterConsumer, f.word+" ") || afterConsumer == f.word {
				p.openFinding(consumer, s.value, f.value, line)

				return true
			}
		}
	}

	return false
}

// openFinding records a finding, its marks read off the end of its verdict line.
func (p *parser) openFinding(consumer string, status report.Status, fault policy.Fault, line string) {
	p.current = ""
	p.id.Findings = append(p.id.Findings, Finding{Consumer: consumer, Status: status, Fault: fault})
	p.finding = &p.id.Findings[len(p.id.Findings)-1]

	if open := strings.LastIndex(line, "["); open >= 0 && strings.HasSuffix(line, "]") {
		p.finding.Marks = []string{line[open+1 : len(line)-1]}
	}
}

// findingDetail reads one of a finding's detail lines.
func (p *parser) findingDetail(trimmed string) {
	switch {
	case strings.HasPrefix(trimmed, p.v.repro):
		p.finding.Repro, p.finding.Files = reproOf(strings.TrimSpace(strings.TrimPrefix(trimmed, p.v.repro)))
	case strings.HasPrefix(trimmed, p.v.clause):
		p.finding.Clause = strings.TrimSpace(strings.TrimPrefix(trimmed, p.v.clause))
	case strings.HasPrefix(trimmed, p.v.mutated):
		p.finding.Mutated = strings.TrimSpace(strings.TrimPrefix(trimmed, p.v.mutated))
	default:
	}
}

// closing reads the closing line: each bucket's count, and the discovered total.
func (p *parser) closing(rest string) {
	p.id.Buckets = map[report.Bucket]int{}
	p.finding, p.current = nil, ""

	for _, m := range p.v.counts.FindAllStringSubmatch(rest, -1) {
		p.id.Buckets[report.Bucket(m[1])] = atoi(m[2])
	}

	if m := p.v.discovered.FindStringSubmatch(rest); m != nil {
		p.id.Discovered = atoi(m[1])
	}
}
