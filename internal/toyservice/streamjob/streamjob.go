// Package streamjob is a toy compose project job that creates the service's stream itself, over the
// bus's service name, before the service starts: the path by which a stream can exist before
// Stutter's first start of the service.
package streamjob

import (
	"context"
	"fmt"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Bucket is the key/value bucket the job's knobs create.
const Bucket = "toy-job"

// Config is what the job reads from its environment.
type Config struct {
	// NATSURL is the bus.
	NATSURL string
	// Stream is the stream to create, over orders.>.
	Stream string
	// KVKey, when set, is written once into Bucket.
	KVKey string
	// MemoryKV creates Bucket in memory storage.
	MemoryKV bool
}

// Run creates the stream, then whatever the knobs ask for.
func Run(ctx context.Context, cfg Config) error {
	conn, err := nats.Connect(cfg.NATSURL)
	if err != nil {
		return fmt.Errorf("stream job: connect: %w", err)
	}

	defer conn.Close()

	js, err := jetstream.New(conn)
	if err != nil {
		return fmt.Errorf("stream job: jetstream: %w", err)
	}

	if _, err = js.CreateStream(ctx, jetstream.StreamConfig{
		Name:     cfg.Stream,
		Subjects: []string{"orders.>"},
		Storage:  jetstream.FileStorage,
	}); err != nil {
		return fmt.Errorf("stream job: create %s: %w", cfg.Stream, err)
	}

	if !cfg.MemoryKV && cfg.KVKey == "" {
		return nil
	}

	storage := jetstream.FileStorage
	if cfg.MemoryKV {
		storage = jetstream.MemoryStorage
	}

	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: Bucket, Storage: storage})
	if err != nil {
		return fmt.Errorf("stream job: create bucket %s: %w", Bucket, err)
	}

	if cfg.KVKey == "" {
		return nil
	}

	if _, err := kv.Create(ctx, cfg.KVKey, []byte("seeded")); err != nil {
		return fmt.Errorf("stream job: write %s: %w", cfg.KVKey, err)
	}

	return nil
}
