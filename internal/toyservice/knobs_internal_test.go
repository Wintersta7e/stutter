package toyservice

import (
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// idempotentName is the consumer the per-consumer knob cases name.
const idempotentName = "idempotent"

// knobCase is one knob set to a value, and what that value must change.
type knobCase struct {
	check func(t *testing.T, cfg Config)
	value string
}

// consumerConfig is the named consumer's configuration under cfg.
func consumerConfig(t *testing.T, cfg Config, name string) jetstream.ConsumerConfig {
	t.Helper()

	for _, c := range Consumers() {
		if c.Name == name {
			return c.Config(cfg.Knobs)
		}
	}

	t.Fatalf("no consumer %s", name)

	return jetstream.ConsumerConfig{}
}

// equal fails unless got equals want.
func equal[T comparable](t *testing.T, what string, got, want T) {
	t.Helper()

	if got != want {
		t.Errorf("%s = %v, want %v", what, got, want)
	}
}

// knobCases holds one case per knob in the table.
func knobCases() map[string]knobCase {
	// text is a knob whose value lands verbatim in one field.
	text := func(value string, field func(Config) string) knobCase {
		return knobCase{value: value, check: func(t *testing.T, cfg Config) {
			t.Helper()

			t.Helper()
			equal(t, "the knob's field", field(cfg), value)
		}}
	}

	// on is a knob that switches one field on.
	on := func(field func(Config) bool) knobCase {
		return knobCase{value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			t.Helper()
			equal(t, "the knob's switch", field(cfg), true)
		}}
	}

	return map[string]knobCase{
		"TOY_CONSUMERS": {value: "planted," + idempotentName, check: func(t *testing.T, cfg Config) {
			t.Helper()

			names := make([]string, 0, len(Consumers()))
			for _, c := range cfg.selected() {
				names = append(names, c.Name)
			}

			if !slices.Equal(names, []string{idempotentName, "planted"}) {
				t.Errorf("selected = %v, want [idempotent planted]", names)
			}
		}},
		"TOY_CONSUMER_STREAM": text("OTHER", func(c Config) string { return c.Knobs.ConsumerStream }),
		"TOY_STREAM_MODE": {value: StreamOther, check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "the created stream", cfg.streamConfig().Name, "OTHER")
		}},
		"TOY_STREAM_EXTRA": {value: "noack", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "NoAck", cfg.streamConfig().NoAck, true)
		}},
		"TOY_STREAM_MAX_MSGS": {value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "MaxMsgs", cfg.streamConfig().MaxMsgs, 1)
		}},
		"TOY_FIRST_BUS_DELAY": {value: "2s", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "the first bus delay", cfg.Knobs.FirstBusDelay, 2*time.Second)
		}},
		"TOY_NAME_ONLY": {value: idempotentName, check: func(t *testing.T, cfg Config) {
			t.Helper()

			config := consumerConfig(t, cfg, idempotentName)
			if config.Durable != "" || config.Name != idempotentName {
				t.Errorf("durable %q name %q, want a name and no durable", config.Durable, config.Name)
			}
		}},
		"TOY_MAX_DELIVER": {value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			config := consumerConfig(t, cfg, "planted")
			equal(t, "MaxDeliver", config.MaxDeliver, 1)

			// One delivery leaves nothing to space out: the server refuses a schedule beside it.
			equal(t, "BackOff entries", len(config.BackOff), 0)
		}},
		"TOY_BACKOFF": {value: "300ms,600ms", check: func(t *testing.T, cfg Config) {
			t.Helper()

			got := consumerConfig(t, cfg, "planted").BackOff
			if !slices.Equal(got, []time.Duration{300 * time.Millisecond, 600 * time.Millisecond}) {
				t.Errorf("BackOff = %v, want [300ms 600ms]", got)
			}
		}},
		"TOY_ACK": {value: idempotentName + "=flow", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "the ack policy", consumerConfig(t, cfg, idempotentName).AckPolicy, jetstream.AckFlowControlPolicy)
		}},
		"TOY_VARY_ACKWAIT": {value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "VaryAckWait", cfg.Knobs.VaryAckWait, true)

			if slices.Equal(jitter(defaultBackOff()), jitter(defaultBackOff())) {
				t.Error("two jittered schedules are equal")
			}
		}},
		"TOY_EXIT_AT": {value: "delivery:2", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "ExitAt", cfg.Knobs.ExitAt, ExitAt{When: "delivery", N: 2})
		}},
		"TOY_EXIT_CODE": {value: "9", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "ExitCode", cfg.Knobs.ExitCode, 9)
		}},
		"TOY_IGNORE_TERM":      on(func(c Config) bool { return c.Knobs.IgnoreTerm }),
		"TOY_CORE_SUB":         text("orders.>", func(c Config) string { return c.Knobs.CoreSub }),
		"TOY_REPUBLISH":        text("planted", func(c Config) string { return c.Knobs.Republish }),
		"TOY_PUBLISH_AT_START": on(func(c Config) bool { return c.Knobs.PublishAtStart }),
		"TOY_BAD_JS_REQUEST":   on(func(c Config) bool { return c.Knobs.BadJSRequest }),
		"TOY_SMTP_ADDR":        text("mail.example.test:25", func(c Config) string { return c.Knobs.SMTPAddr }),
		"TOY_SMTP_ON_REDELIVERY": text(
			"mail.example.test:25",
			func(c Config) string { return c.Knobs.SMTPOnRedelivery },
		),
		"TOY_SRV_LOOKUP": text("_x._tcp.example.test", func(c Config) string { return c.Knobs.SRVLookup }),
		"TOY_MX_LOOKUP":  text("example.test", func(c Config) string { return c.Knobs.MXLookup }),
		"TOY_OWN_TRUST": {value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			transport, ok := cfg.guardClient().Transport.(*http.Transport)
			if !ok || transport.TLSClientConfig == nil || transport.TLSClientConfig.RootCAs == nil {
				t.Error("httpguard's client trusts the system store; want its own empty pool")
			}
		}},
		"TOY_DIAL_LINE_AT_START": on(func(c Config) bool { return c.Knobs.DialLineAtStart }),
		"TOY_NONDETERMINISTIC":   text("planted", func(c Config) string { return c.Knobs.Nondeterministic }),
		"TOY_HANG":               text("planted", func(c Config) string { return c.Knobs.Hang }),
		"TOY_TERM":               text("planted", func(c Config) string { return c.Knobs.Term }),
		"TOY_EXIT_FIRST":         text("ord-rmw-2", func(c Config) string { return c.Knobs.ExitFirst }),
		"TOY_CALL_SIBLING":       text("http://notifier/", func(c Config) string { return c.Knobs.CallSibling }),
		"TOY_SECOND_DB":          on(func(c Config) bool { return c.Knobs.SecondDB }),
		"TOY_LINE_HALF_CLOSE":    on(func(c Config) bool { return c.Knobs.LineHalfClose }),
		"LINE_LISTEN_DELAY": {value: "2s", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "the listen delay", cfg.Line.ListenDelay, 2*time.Second)
		}},
		"LINE_EXIT_IF_SEEDED": on(func(c Config) bool { return c.Line.ExitIfSeeded }),
		"LINE_EXIT_AFTER": {value: "1", check: func(t *testing.T, cfg Config) {
			t.Helper()

			equal(t, "ExitAfter", cfg.Line.ExitAfter, 1)
		}},
		"STREAM_JOB_MEMORY_KV": on(func(c Config) bool { return c.Job.MemoryKV }),
		"STREAM_JOB_KV_KEY":    text("seeded", func(c Config) string { return c.Job.KVKey }),
	}
}

func TestEveryKnobChangesItsBehaviour(t *testing.T) {
	t.Parallel()

	cases := knobCases()
	names := KnobNames()

	t.Logf("knobs=%d cases=%d", len(names), len(cases))

	if len(names) == 0 {
		t.Fatal("the knob table is empty")
	}

	for _, name := range names {
		c, ok := cases[name]
		if !ok {
			t.Errorf("knob %s has no case", name)

			continue
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			cfg, err := ConfigFromEnv(func(k string) string {
				if k == name {
					return c.value
				}

				return ""
			})
			if err != nil {
				t.Fatalf("ConfigFromEnv() error = %v", err)
			}

			c.check(t, cfg)
		})
	}

	for name := range cases {
		if !slices.Contains(names, name) {
			t.Errorf("case %s names no knob in the table", name)
		}
	}
}

func TestABadKnobValueNamesTheKnobNotTheValue(t *testing.T) {
	t.Parallel()

	const secret = "secret-value-8d2f"

	_, err := ConfigFromEnv(func(k string) string {
		if k == "TOY_MAX_DELIVER" {
			return secret
		}

		return ""
	})
	if err == nil {
		t.Fatal("ConfigFromEnv() accepted a knob that does not parse")
	}

	if !strings.Contains(err.Error(), "TOY_MAX_DELIVER") || strings.Contains(err.Error(), secret) {
		t.Errorf("the error %q must name the knob and never its value", err)
	}
}

func TestADSNFileIsRead(t *testing.T) {
	t.Parallel()

	path := filepath.Join(t.TempDir(), "dsn")
	if err := os.WriteFile(path, []byte("postgres://toy@db:5432/toy\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := ConfigFromEnv(func(k string) string {
		if k == "DATABASE_URL_FILE" {
			return path
		}

		return ""
	})
	if err != nil || cfg.DatabaseURL != "postgres://toy@db:5432/toy" {
		t.Errorf("ConfigFromEnv() = %q, %v; want the DSN the file holds", cfg.DatabaseURL, err)
	}
}
