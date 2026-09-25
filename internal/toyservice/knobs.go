package toyservice

import "time"

// Knobs are the variant switches the service reads once at start, so one image serves every
// variant.
type Knobs struct {
	// SMTPOnRedelivery is an address httpguard dials only when handling a redelivery.
	SMTPOnRedelivery string
	// CallSibling is a URL httpguard also calls.
	CallSibling string
	// BackOff replaces every consumer's redelivery schedule; nil keeps the default.
	BackOff []time.Duration
	// MaxDeliver replaces every consumer's MaxDeliver; zero keeps the default.
	MaxDeliver int
}
