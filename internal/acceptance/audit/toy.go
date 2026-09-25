package audit

import (
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/policy"
	"github.com/Wintersta7e/stutter/internal/report"
)

// Consumer names, as the toy declares them.
const (
	toyHeaderguard = "headerguard"
	toyHttpguard   = "httpguard"
	toyIdempotent  = "idempotent"
	toyKvguard     = "kvguard"
	toyPlanted     = "planted"
	toyUncovered   = "uncovered"
)

// The toy's shape: its corpus, its consumers, the message the HTTP-guarded consumer admits and how
// many controls pass.
const (
	toyCorpus     = 5
	toyDiscovered = 6
	toyQuoteSeq   = 4
	toyControls   = 3
)

// ToyIdentity is the identity of a check of the toy under its four flags alone, derived from the
// toy's design and the report's rules — never captured from a run. Every consumer admits exactly one
// message, so at the default budget both redelivery faults run and delay and reorder are reached and
// refused by the wire; the planted read-modify-write fails under both, the HTTP-guarded consumer warns
// under both, guard-dependent, and the controls pass.
func ToyIdentity() identity.Identity {
	id := identity.Identity{
		Gates:   map[string]bool{},
		Buckets: map[report.Bucket]int{},
		Consumers: []identity.Consumer{
			{Name: toyHeaderguard, Bucket: report.BucketPass, Admitted: 1, Corpus: toyCorpus},
			{Name: toyHttpguard, Bucket: report.BucketWarn, Admitted: 1, Corpus: toyCorpus},
			{Name: toyIdempotent, Bucket: report.BucketPass, Admitted: 1, Corpus: toyCorpus},
			{Name: toyKvguard, Bucket: report.BucketPass, Admitted: 1, Corpus: toyCorpus},
			{Name: toyPlanted, Bucket: report.BucketFail, Admitted: 1, Corpus: toyCorpus},
			{Name: toyUncovered, Bucket: report.BucketNotCovered, Admitted: 0, Corpus: toyCorpus},
		},
		Findings: []identity.Finding{
			finding(toyHttpguard, policy.FaultCrashBeforeAck, report.StatusWarn, toyQuoteSeq, "4.orders.quote.json",
				guardDependent()),
			finding(toyHttpguard, policy.FaultDuplicate, report.StatusWarn, toyQuoteSeq, "4.orders.quote.json",
				guardDependent()),
			finding(toyPlanted, policy.FaultCrashBeforeAck, report.StatusFail, 1, "1.orders.rmw.json", nil),
			finding(toyPlanted, policy.FaultDuplicate, report.StatusFail, 1, "1.orders.rmw.json", nil),
		},
		Discovered: toyDiscovered,
		Exit:       report.ExitFail,
	}

	for _, name := range []string{toyHeaderguard, toyHttpguard, toyIdempotent, toyKvguard, toyPlanted} {
		id.Gates[name+" "+string(report.GateObservation)] = true
		id.Gates[name+" "+string(report.GateDeterminism)] = true
		id.Coverage = append(id.Coverage, toyCoverage(name)...)
	}

	counts := map[report.Bucket]int{
		report.BucketNotCovered: 1, report.BucketFail: 1, report.BucketWarn: 1,
		report.BucketPass: toyControls,
	}
	for _, bucket := range []report.Bucket{
		report.BucketNotSelected, report.BucketNotCovered, report.BucketSetup, report.BucketGate,
		report.BucketFail, report.BucketWarn, report.BucketHeld, report.BucketPass,
	} {
		id.Buckets[bucket] = counts[bucket]
	}

	return id
}

// toyCoverage is one checked consumer's coverage: both redelivery faults attempted, delay and reorder
// reached and refused by the wire.
func toyCoverage(name string) []identity.Coverage {
	redelivery := []policy.Fault{policy.FaultDuplicate, policy.FaultCrashBeforeAck}
	unexpressed := []policy.Fault{policy.FaultDelay, policy.FaultReorder}
	coverage := make([]identity.Coverage, 0, len(redelivery)+len(unexpressed))

	for _, fault := range redelivery {
		coverage = append(coverage, identity.Coverage{
			Consumer: name, Fault: fault, Legal: true, Pairs: 1,
			Attempted: 1,
		})
	}

	for _, fault := range unexpressed {
		coverage = append(coverage, identity.Coverage{
			Consumer: name, Fault: fault, Legal: true, Pairs: 1,
			Unexpressed: 1,
		})
	}

	return coverage
}

// finding is one expected finding.
func finding(consumer string, fault policy.Fault, status report.Status, seq uint64, file string,
	marks []string,
) identity.Finding {
	return identity.Finding{
		Consumer: consumer, Fault: fault, Status: status, Repro: []uint64{seq},
		Files: []string{file}, Marks: marks,
	}
}

// guardDependent is the mark a finding a stubbed reply may have decided carries.
func guardDependent() []string {
	return []string{string(report.ConfidenceGuardDependent)}
}
