// Package toyservice is the service inside the toy compose project: six durable JetStream consumers
// in one process whose handlers write what they read, so a reset that restores less than everything
// changes what they write.
//
// It is test fixture code. Nothing in the product imports it; it is built into the toy's image and
// run by Stutter through its compose path.
package toyservice

import (
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// The consumer configuration every toy consumer carries unless a knob changes it.
const (
	defaultMaxDeliver    = 5
	defaultMaxAckPending = 10
)

// defaultBackOff is every consumer's redelivery schedule unless a knob changes it.
func defaultBackOff() []time.Duration {
	return []time.Duration{time.Second, 2 * time.Second}
}

// Consumer is one of the service's consumers.
type Consumer struct {
	// Handle applies one delivery.
	Handle Handler
	// Name is the consumer's name, and its Durable.
	Name string
	// Subject is the one subject its filter admits.
	Subject string
}

// Consumers returns the service's consumers, in name order.
func Consumers() []Consumer {
	return []Consumer{
		{Name: "headerguard", Subject: "orders.keyed", Handle: headerGuarded},
		{Name: "httpguard", Subject: "orders.quote", Handle: httpGuarded},
		{Name: "idempotent", Subject: "orders.set", Handle: idempotent},
		{Name: "kvguard", Subject: "orders.claim", Handle: kvGuarded},
		{Name: "planted", Subject: "orders.rmw", Handle: planted},
		{Name: "uncovered", Subject: "orders.returned", Handle: uncovered},
	}
}

// Config is the consumer's JetStream configuration under k. AckWait is left unset: the server
// reads back BackOff's first entry.
func (c Consumer) Config(k Knobs) jetstream.ConsumerConfig {
	backOff := k.BackOff
	if backOff == nil {
		backOff = defaultBackOff()
	}

	maxDeliver := k.MaxDeliver
	if maxDeliver == 0 {
		maxDeliver = defaultMaxDeliver
	}

	ack, changed := k.Ack[c.Name]
	if !changed {
		ack = jetstream.AckExplicitPolicy
	}

	// Redelivery settings mean nothing to a consumer that takes no acknowledgement, and the server
	// refuses a schedule longer than the deliveries it may space out.
	if ack == jetstream.AckNonePolicy {
		backOff, maxDeliver = nil, 0
	}

	if maxDeliver > 0 && maxDeliver <= len(backOff) {
		backOff = nil
	}

	config := jetstream.ConsumerConfig{
		Durable:       c.Name,
		FilterSubject: c.Subject,
		AckPolicy:     ack,
		BackOff:       backOff,
		MaxDeliver:    maxDeliver,
		MaxAckPending: defaultMaxAckPending,
	}

	if k.NameOnly == c.Name {
		config.Durable, config.Name = "", c.Name
	}

	return config
}
