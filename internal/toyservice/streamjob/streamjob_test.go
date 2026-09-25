package streamjob_test

import (
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/toyservice/streamjob"
)

// embeddedBus starts a real JetStream server: the job's point is what the server ends up holding.
func embeddedBus(t *testing.T) string {
	t.Helper()

	bus, err := server.NewServer(&server.Options{
		Host:      "127.0.0.1",
		Port:      server.RANDOM_PORT,
		JetStream: true,
		StoreDir:  t.TempDir(),
		NoLog:     true,
		NoSigs:    true,
	})
	if err != nil {
		t.Fatalf("server.NewServer() error = %v", err)
	}

	bus.Start()

	t.Cleanup(func() {
		bus.Shutdown()
		bus.WaitForShutdown()
	})

	if !bus.ReadyForConnections(10 * time.Second) {
		t.Fatal("the embedded bus was not ready for connections")
	}

	return bus.ClientURL()
}

//nolint:ireturn // the client library models a JetStream context as an interface.
func open(t *testing.T, url string) jetstream.JetStream {
	t.Helper()

	conn, err := nats.Connect(url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	t.Cleanup(conn.Close)

	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatalf("jetstream.New() error = %v", err)
	}

	return js
}

// stream is the stream every case asks the job for.
const stream = "ORDERS"

func TestStreamJobCreatesTheStreamAndItsKnobs(t *testing.T) {
	t.Parallel()

	t.Run("default", func(t *testing.T) {
		t.Parallel()

		url := embeddedBus(t)
		if err := streamjob.Run(t.Context(), streamjob.Config{NATSURL: url, Stream: stream}); err != nil {
			t.Fatalf("Run() error = %v", err)
		}

		created, err := open(t, url).Stream(t.Context(), stream)
		if err != nil {
			t.Fatalf("the stream is missing: %v", err)
		}

		subjects := created.CachedInfo().Config.Subjects
		if len(subjects) != 1 || subjects[0] != "orders.>" {
			t.Errorf("stream subjects = %v, want [orders.>]", subjects)
		}
	})

	t.Run("memory-kv", func(t *testing.T) {
		t.Parallel()

		url := embeddedBus(t)
		if err := streamjob.Run(t.Context(),
			streamjob.Config{NATSURL: url, Stream: stream, MemoryKV: true}); err != nil {
			t.Fatalf("Run() error = %v", err)
		}

		// A bucket is a stream named after it; its storage is that stream's.
		backing, err := open(t, url).Stream(t.Context(), "KV_"+streamjob.Bucket)
		if err != nil {
			t.Fatalf("the bucket is missing: %v", err)
		}

		if storage := backing.CachedInfo().Config.Storage; storage != jetstream.MemoryStorage {
			t.Errorf("bucket storage = %v, want memory", storage)
		}
	})

	t.Run("kv-key", func(t *testing.T) {
		t.Parallel()

		url := embeddedBus(t)
		if err := streamjob.Run(t.Context(),
			streamjob.Config{NATSURL: url, Stream: stream, KVKey: "seeded"}); err != nil {
			t.Fatalf("Run() error = %v", err)
		}

		kv, err := open(t, url).KeyValue(t.Context(), streamjob.Bucket)
		if err != nil {
			t.Fatalf("the bucket is missing: %v", err)
		}

		entry, err := kv.Get(t.Context(), "seeded")
		if err != nil {
			t.Fatalf("the key is missing: %v", err)
		}

		if entry.Revision() != 1 {
			t.Errorf("key revision = %d, want 1", entry.Revision())
		}
	})
}
