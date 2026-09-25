package toyservice

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/toyservice/line"
	"github.com/Wintersta7e/stutter/internal/toyservice/streamjob"
)

// defaultExitCode is the code TOY_EXIT_AT exits with unless TOY_EXIT_CODE names another.
const defaultExitCode = 7

// errKnob means a knob's value does not parse. It names the knob, never the value: a value can be a
// secret the compose project interpolated.
var errKnob = errors.New("knob value does not parse")

// The stream modes TOY_STREAM_MODE selects.
const (
	StreamCreate = "create"
	StreamLookup = "lookup"
	StreamWait   = "wait"
	StreamOther  = "other"
)

// ExitAt is when TOY_EXIT_AT makes the service exit.
type ExitAt struct {
	// When is "startup", "consumers", "delivery" (once the N-th delivery is handled, before its ack) or
	// "done" (after its ack); empty never exits.
	When string
	// N is the delivery a "delivery" or "done" exit counts to, process-wide.
	N int
}

// Knobs are the variant switches the service reads once at start, so one image serves every
// variant.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Knobs struct {
	// Ack maps a consumer to the ack policy it is created with instead of AckExplicit.
	Ack map[string]jetstream.AckPolicy
	// SMTPOnRedelivery is an address httpguard dials only when handling a redelivery.
	SMTPOnRedelivery string
	// CallSibling is a URL httpguard also calls.
	CallSibling string
	// ConsumerStream is the stream the consumers are created on; empty is the service's stream.
	ConsumerStream string
	// StreamMode is how the service comes by its stream: StreamCreate, StreamLookup, StreamWait or
	// StreamOther.
	StreamMode string
	// StreamExtra is one extra setting on the created stream: republish, transform, noack or mirror.
	StreamExtra string
	// NameOnly is the consumer created with a Name and no Durable.
	NameOnly string
	// CoreSub is a subject the service also subscribes to with a core subscription.
	CoreSub string
	// Republish is the consumer that republishes its message to its own subject while handling it.
	Republish string
	// SMTPAddr is a mail server the service dials at startup, awaiting its greeting.
	SMTPAddr string
	// SRVLookup and MXLookup are names looked up at startup; an MX lookup is followed by a dial to
	// port 25 of the answer.
	SRVLookup string
	MXLookup  string
	// Nondeterministic is the consumer that also writes a random value.
	Nondeterministic string
	// Hang is the consumer whose handler never returns.
	Hang string
	// Term is the consumer that answers every delivery with Term.
	Term string
	// ExitFirst is an order ID the service exits on, unacknowledged, when it is the first delivery of
	// the start: only a run staging that message first reaches it.
	ExitFirst string
	// Consumers selects the consumers created; nil is all of them.
	Consumers []string
	// BackOff replaces every consumer's redelivery schedule; nil keeps the default.
	BackOff []time.Duration
	// ExitAt is when the service exits by itself.
	ExitAt ExitAt
	// FirstBusDelay is slept before the first bus request.
	FirstBusDelay time.Duration
	// StreamMaxMsgs is MaxMsgs on the created stream; zero leaves it unset.
	StreamMaxMsgs int64
	// MaxDeliver replaces every consumer's MaxDeliver; zero keeps the default.
	MaxDeliver int
	// ExitCode is the code an ExitAt exit uses.
	ExitCode int
	// VaryAckWait jitters BackOff per start.
	VaryAckWait bool
	// IgnoreTerm makes the service ignore SIGTERM.
	IgnoreTerm bool
	// PublishAtStart publishes one message into the stream at startup.
	PublishAtStart bool
	// BadJSRequest makes one JetStream request at startup that the server refuses.
	BadJSRequest bool
	// OwnTrust gives httpguard's client an empty root pool.
	OwnTrust bool
	// DialLineAtStart dials the line dependency at startup and exits when it cannot.
	DialLineAtStart bool
	// SecondDB makes planted also write to the second database.
	SecondDB bool
	// LineHalfClose makes planted's line client half-close once its request is sent.
	LineHalfClose bool
}

// settings is everything the knob table fills.
type settings struct {
	job   streamjob.Config
	line  line.Options
	knobs Knobs
}

// knob is one environment variable the fixture reads, and how it lands.
type knob struct {
	apply func(value string, s *settings) error
	name  string
}

// KnobNames returns every knob the fixture's binary reads, in table order. The migrate job reads its
// own two, MIGRATE_FAIL and MIGRATE_SENTINEL.
func KnobNames() []string {
	table := knobTable()

	names := make([]string, 0, len(table))
	for _, k := range table {
		names = append(names, k.name)
	}

	return names
}

// knobTable is the one statement of the knobs.
func knobTable() []knob {
	return append(append(serveKnobs(), behaviourKnobs()...), dependencyKnobs()...)
}

// serveKnobs shape the stream and the consumers.
func serveKnobs() []knob {
	return []knob{
		{name: "TOY_CONSUMERS", apply: func(v string, s *settings) error {
			s.knobs.Consumers = list(v)
			if v == "none" {
				s.knobs.Consumers = []string{}
			}

			return nil
		}},
		{name: "TOY_CONSUMER_STREAM", apply: text(func(s *settings) *string { return &s.knobs.ConsumerStream })},
		{name: "TOY_STREAM_MODE", apply: func(v string, s *settings) error {
			return oneOf("TOY_STREAM_MODE", v, &s.knobs.StreamMode, StreamCreate, StreamLookup, StreamWait, StreamOther)
		}},
		{name: "TOY_STREAM_EXTRA", apply: func(v string, s *settings) error {
			return oneOf("TOY_STREAM_EXTRA", v, &s.knobs.StreamExtra, "republish", "transform", "noack", "mirror")
		}},
		{name: "TOY_STREAM_MAX_MSGS", apply: func(v string, s *settings) error {
			n, err := strconv.ParseInt(v, 10, 64)
			s.knobs.StreamMaxMsgs = n

			return parsed("TOY_STREAM_MAX_MSGS", err)
		}},
		{name: "TOY_FIRST_BUS_DELAY", apply: duration("TOY_FIRST_BUS_DELAY",
			func(s *settings) *time.Duration { return &s.knobs.FirstBusDelay })},
		{name: "TOY_NAME_ONLY", apply: text(func(s *settings) *string { return &s.knobs.NameOnly })},
		{name: "TOY_MAX_DELIVER", apply: number("TOY_MAX_DELIVER",
			func(s *settings) *int { return &s.knobs.MaxDeliver })},
		{name: "TOY_BACKOFF", apply: backOff},
		{name: "TOY_ACK", apply: ackPolicy},
		{name: "TOY_VARY_ACKWAIT", apply: flag(func(s *settings) *bool { return &s.knobs.VaryAckWait })},
	}
}

// behaviourKnobs change what the running service does.
func behaviourKnobs() []knob {
	return []knob{
		{name: "TOY_EXIT_AT", apply: exitAt},
		{name: "TOY_EXIT_CODE", apply: number("TOY_EXIT_CODE", func(s *settings) *int { return &s.knobs.ExitCode })},
		{name: "TOY_IGNORE_TERM", apply: flag(func(s *settings) *bool { return &s.knobs.IgnoreTerm })},
		{name: "TOY_CORE_SUB", apply: text(func(s *settings) *string { return &s.knobs.CoreSub })},
		{name: "TOY_REPUBLISH", apply: text(func(s *settings) *string { return &s.knobs.Republish })},
		{name: "TOY_PUBLISH_AT_START", apply: flag(func(s *settings) *bool { return &s.knobs.PublishAtStart })},
		{name: "TOY_BAD_JS_REQUEST", apply: flag(func(s *settings) *bool { return &s.knobs.BadJSRequest })},
		{name: "TOY_SMTP_ADDR", apply: text(func(s *settings) *string { return &s.knobs.SMTPAddr })},
		{name: "TOY_SMTP_ON_REDELIVERY", apply: text(func(s *settings) *string { return &s.knobs.SMTPOnRedelivery })},
		{name: "TOY_SRV_LOOKUP", apply: text(func(s *settings) *string { return &s.knobs.SRVLookup })},
		{name: "TOY_MX_LOOKUP", apply: text(func(s *settings) *string { return &s.knobs.MXLookup })},
		{name: "TOY_OWN_TRUST", apply: flag(func(s *settings) *bool { return &s.knobs.OwnTrust })},
		{name: "TOY_DIAL_LINE_AT_START", apply: flag(func(s *settings) *bool { return &s.knobs.DialLineAtStart })},
		{name: "TOY_NONDETERMINISTIC", apply: text(func(s *settings) *string { return &s.knobs.Nondeterministic })},
		{name: "TOY_HANG", apply: text(func(s *settings) *string { return &s.knobs.Hang })},
		{name: "TOY_TERM", apply: text(func(s *settings) *string { return &s.knobs.Term })},
		{name: "TOY_EXIT_FIRST", apply: text(func(s *settings) *string { return &s.knobs.ExitFirst })},
		{name: "TOY_CALL_SIBLING", apply: text(func(s *settings) *string { return &s.knobs.CallSibling })},
		{name: "TOY_SECOND_DB", apply: flag(func(s *settings) *bool { return &s.knobs.SecondDB })},
		{name: "TOY_LINE_HALF_CLOSE", apply: flag(func(s *settings) *bool { return &s.knobs.LineHalfClose })},
	}
}

// dependencyKnobs change the line server and the stream job.
func dependencyKnobs() []knob {
	return []knob{
		{name: "LINE_LISTEN_DELAY", apply: duration("LINE_LISTEN_DELAY",
			func(s *settings) *time.Duration { return &s.line.ListenDelay })},
		{name: "LINE_EXIT_IF_SEEDED", apply: flag(func(s *settings) *bool { return &s.line.ExitIfSeeded })},
		{name: "LINE_EXIT_AFTER", apply: number("LINE_EXIT_AFTER",
			func(s *settings) *int { return &s.line.ExitAfter })},
		{name: "STREAM_JOB_MEMORY_KV", apply: flag(func(s *settings) *bool { return &s.job.MemoryKV })},
		{name: "STREAM_JOB_KV_KEY", apply: text(func(s *settings) *string { return &s.job.KVKey })},
	}
}

// readKnobs applies every knob getenv sets.
func readKnobs(getenv func(string) string) (settings, error) {
	s := settings{knobs: Knobs{StreamMode: StreamCreate, ExitCode: defaultExitCode}}

	for _, k := range knobTable() {
		value := getenv(k.name)
		if value == "" {
			continue
		}

		if err := k.apply(value, &s); err != nil {
			return settings{}, err
		}
	}

	return s, nil
}

// list splits a comma list, dropping empty entries.
func list(v string) []string {
	var out []string

	for part := range strings.SplitSeq(v, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}

	return out
}

// parsed names the knob whose value failed to parse, and drops the value.
func parsed(name string, err error) error {
	if err != nil {
		return fmt.Errorf("%w: %s", errKnob, name)
	}

	return nil
}

// text sets a string field to the value.
func text(field func(*settings) *string) func(string, *settings) error {
	return func(v string, s *settings) error {
		*field(s) = v

		return nil
	}
}

// flag sets a bool field when the value is "1".
func flag(field func(*settings) *bool) func(string, *settings) error {
	return func(v string, s *settings) error {
		*field(s) = v == "1"

		return nil
	}
}

// number sets an int field.
func number(name string, field func(*settings) *int) func(string, *settings) error {
	return func(v string, s *settings) error {
		n, err := strconv.Atoi(v)
		*field(s) = n

		return parsed(name, err)
	}
}

// duration sets a duration field.
func duration(name string, field func(*settings) *time.Duration) func(string, *settings) error {
	return func(v string, s *settings) error {
		d, err := time.ParseDuration(v)
		*field(s) = d

		return parsed(name, err)
	}
}

// oneOf sets field to v when v is one of allowed.
func oneOf(name, v string, field *string, allowed ...string) error {
	if slices.Contains(allowed, v) {
		*field = v

		return nil
	}

	return fmt.Errorf("%w: %s is not one of %v", errKnob, name, allowed)
}

// backOff reads TOY_BACKOFF, a comma list of durations.
func backOff(v string, s *settings) error {
	s.knobs.BackOff = nil

	for _, part := range list(v) {
		d, err := time.ParseDuration(part)
		if err != nil {
			return parsed("TOY_BACKOFF", err)
		}

		s.knobs.BackOff = append(s.knobs.BackOff, d)
	}

	return nil
}

// ackPolicy reads TOY_ACK, <consumer>=none|all|flow.
func ackPolicy(v string, s *settings) error {
	consumer, policy, ok := strings.Cut(v, "=")

	policies := map[string]jetstream.AckPolicy{
		"none": jetstream.AckNonePolicy, "all": jetstream.AckAllPolicy, "flow": jetstream.AckFlowControlPolicy,
	}

	chosen, known := policies[policy]
	if !ok || !known {
		return fmt.Errorf("%w: TOY_ACK is not <consumer>=none|all|flow", errKnob)
	}

	s.knobs.Ack = map[string]jetstream.AckPolicy{consumer: chosen}

	return nil
}

// exitAt reads TOY_EXIT_AT: startup, consumers, delivery:N or done:N.
func exitAt(v string, s *settings) error {
	when, count, counted := strings.Cut(v, ":")

	switch {
	case !counted && (when == "startup" || when == "consumers"):
		s.knobs.ExitAt = ExitAt{When: when}

		return nil
	case counted && (when == "delivery" || when == "done"):
		n, err := strconv.Atoi(count)
		if err != nil || n < 1 {
			return fmt.Errorf("%w: TOY_EXIT_AT counts from 1", errKnob)
		}

		s.knobs.ExitAt = ExitAt{When: when, N: n}

		return nil
	default:
		return fmt.Errorf("%w: TOY_EXIT_AT is not startup, consumers, delivery:N or done:N", errKnob)
	}
}
