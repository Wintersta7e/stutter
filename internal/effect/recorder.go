package effect

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"sync"
)

// Recorder collects the effects of one run, attributing each to the message in flight.
//
// Attribution costs nothing because delivery is serial: exactly one message is outstanding at a
// time, so every effect observed while its window is open provably belongs to it. Effects that
// arrive after the window closes are kept and marked Late — they are a determinism hazard worth
// naming, not something to discard.
//
// Safe for concurrent use: the proxy records from its own goroutines.
type Recorder struct {
	canon   *Canonicaliser
	hashKey []byte
	// awaiting maps a correlation token to the effect still owed an answer, so Reject can find it.
	// An effect is removed once answered, because a correlation token is used exactly once.
	awaiting map[string]int
	effects  []Effect
	// refusals holds what the bus declined before the first delivery.
	refusals []Refusal
	window   window
	// setup counts effects observed before the first message was ever delivered.
	setup int
	// noResponders counts requests the bus answered with "no responders".
	noResponders int
	// closedAfterInfo counts bus clients that hung up after the greeting without sending a byte.
	closedAfterInfo int
	// armed becomes true at the first Open. Before it, nothing is the service's response to traffic.
	armed bool
	mu    sync.Mutex
}

// Field order is dictated by govet's fieldalignment check, not by reading order.
type window struct {
	prov       *Provenance
	consumer   string
	messageSeq uint64
	open       bool
}

// NewRecorder builds a Recorder.
//
// hashKey keys the raw-bytes hash that diagnoses the normaliser when the determinism gate fails.
// Two runs being compared must share a key, or their raw hashes cannot be compared and the
// diagnosis is lost.
func NewRecorder(canon *Canonicaliser, hashKey []byte) *Recorder {
	return &Recorder{canon: canon, hashKey: hashKey, awaiting: make(map[string]int)}
}

// Open begins an attribution window for one message.
//
// The payload is parsed once here rather than per effect: provenance is a property of the message,
// and every effect recorded in this window shares it.
func (r *Recorder) Open(consumer string, messageSeq uint64, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.armed = true
	r.window = window{
		consumer:   consumer,
		messageSeq: messageSeq,
		prov:       NewProvenance(payload),
		open:       true,
	}
}

// Canonicalise returns the comparable form raw would receive if it were recorded in the current
// attribution window. Stub scripts use it as their lookup key so generated identifiers and message
// provenance do not turn a repeated request into a false off-script call.
func (r *Recorder) Canonicalise(raw string) string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.canon.Canonicalise(raw, r.window.prov)
}

// Record adds one observed side effect, canonicalising it against the open window's provenance.
//
// Observation.Printable is the human-readable rendering; Observation.Raw is the text that gets
// canonicalised. They are usually the same, and differ only where a protocol's readable form is
// not its comparable form.
func (r *Recorder) Record(observed Observation) {
	r.mu.Lock()
	defer r.mu.Unlock()

	// An effect seen before the first message was delivered belongs to no message: it is the
	// service opening connections and its dependencies being made ready. Recording it would make
	// the sequence depend on which connection was established first, and on whether a bucket or a
	// schema already existed — neither of which is the service's response to traffic. Counted
	// rather than discarded silently, so a surprising count is visible.
	if !r.armed {
		r.setup++

		return
	}

	mode := ModeNone
	if r.window.prov != nil {
		mode = r.window.prov.Mode()
	}

	if observed.Correlation != "" {
		r.awaiting[observed.Correlation] = len(r.effects)
	}

	r.effects = append(r.effects, Effect{
		Consumer:   r.window.consumer,
		Kind:       observed.Kind,
		Canonical:  r.canon.Canonicalise(observed.Raw, r.window.prov),
		Printable:  observed.Printable,
		RawHash:    r.hash(observed.Raw),
		Provenance: mode,
		MessageSeq: r.window.messageSeq,
		Seq:        len(r.effects),
		Stubbed:    observed.Stubbed,
		OffScript:  observed.OffScript,
		Read:       observed.Read,
		Late:       !r.window.open,
	})
}

// Reject marks the effect awaiting this correlation as refused by its dependency.
//
// Marking rather than removing keeps the sequence's positions stable: a reader still sees what the
// service attempted, and only the comparison ignores it. An unknown token is ignored, because a
// reply to a request observed before the run was armed has no effect to mark.
func (r *Recorder) Reject(correlation string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	at, awaited := r.awaiting[correlation]
	if !awaited {
		return
	}

	delete(r.awaiting, correlation)
	r.effects[at].Rejected = true
}

// Answered forgets a correlation whose reply carried no refusal, so the map does not grow for the
// length of a run.
func (r *Recorder) Answered(correlation string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.awaiting, correlation)
}

// Declined keeps a request the bus refused, if the first message has not been delivered yet.
//
// After the first delivery a refusal is already the Rejected mark on the effect that made the request;
// before it there is no effect to mark, and the refusal is the only record of why the service never
// started consuming.
func (r *Recorder) Declined(refusal Refusal) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.armed {
		r.refusals = append(r.refusals, refusal)
	}
}

// Refusals returns what the bus declined before the first delivery, in the order it declined them.
func (r *Recorder) Refusals() []Refusal {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]Refusal(nil), r.refusals...)
}

// NoResponder counts a request nothing on the bus answered. The request itself stays an effect: it
// was made, and nobody answering is not the bus refusing it.
func (r *Recorder) NoResponder() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.noResponders++
}

// NoResponders reports how many requests nothing answered.
func (r *Recorder) NoResponders() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.noResponders
}

// ClosedAfterInfo counts a bus client that hung up after the server's greeting without sending a
// byte: a client that requires TLS does exactly that, and so does a script waiting for the port.
func (r *Recorder) ClosedAfterInfo() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.closedAfterInfo++
}

// ClosedAfterInfoCount reports how many bus clients hung up after the greeting.
func (r *Recorder) ClosedAfterInfoCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.closedAfterInfo
}

// Close ends the attribution window. Effects recorded afterwards are marked Late.
func (r *Recorder) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.window.open = false
}

// Effects returns the run's effects in the order they were observed.
func (r *Recorder) Effects() []Effect {
	r.mu.Lock()
	defer r.mu.Unlock()

	out := make([]Effect, len(r.effects))
	copy(out, r.effects)

	return out
}

// SetupCount reports how many effects were observed before the first message was delivered, and so
// were attributed to no message. A large count usually means a dependency is being provisioned
// through the proxy rather than beside it.
func (r *Recorder) SetupCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.setup
}

// LateCount reports how many effects arrived after their window closed. A non-zero count is the
// most likely reason the determinism gate fails against a real service.
func (r *Recorder) LateCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()

	var late int

	for _, item := range r.effects {
		if item.Late {
			late++
		}
	}

	return late
}

func (r *Recorder) hash(raw string) string {
	mac := hmac.New(sha256.New, r.hashKey)
	_, _ = mac.Write([]byte(raw)) // A hash never returns a write error.

	return hex.EncodeToString(mac.Sum(nil))
}
