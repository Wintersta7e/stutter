package main

import (
	"flag"
	"fmt"

	"github.com/Wintersta7e/stutter/internal/testgate"
)

// auditedInvocationsRequired arms the counter's audited-invocation condition: a Docker-suite run
// with no audited binary invocation means the binary-level tests did not run through the audit.
const auditedInvocationsRequired = true

// The -audited values: whether the run's package set holds the audited acceptance packages.
const (
	auditedRequired = "required"
	auditedExcluded = "excluded"
)

// staticAuditRequired arms the counter's static-audit condition. It stays false until the static
// audit of the tree's spawners, verbs and mutators lands; from then on a run without its line means
// that audit did not run.
const staticAuditRequired = false

// count counts go test -json on stdin and fails on any skip, failure or missing audit.
func count(args []string, s streams) int {
	opts, ok := countOptions(args, s)
	if !ok {
		return exitUsage
	}

	tally, err := testgate.Count(s.stdin)
	if err != nil {
		fmt.Fprintf(s.stderr, "count: %v\n", err)

		return exitUsage
	}

	if err := tally.Write(s.stdout, opts); err != nil {
		fmt.Fprintf(s.stderr, "count: %v\n", err)

		return exitUsage
	}

	if len(tally.Verdict(opts)) > 0 {
		return exitFail
	}

	return exitPass
}

// countOptions reads count's flags and environment; false means a usage error, already reported.
func countOptions(args []string, s streams) (testgate.Options, bool) {
	flags := flag.NewFlagSet("count", flag.ContinueOnError)
	flags.SetOutput(s.stderr)
	docker := flags.String("docker", string(testgate.DockerSuite),
		"suite: the run includes the Docker suite; excluded: its package set leaves every Docker package out")
	audited := flags.String("audited", auditedRequired,
		auditedRequired+": the run includes the audited acceptance packages; "+auditedExcluded+
			": its package set leaves them to a job of their own")

	if err := flags.Parse(args); err != nil {
		return testgate.Options{}, false
	}

	mode := testgate.DockerMode(*docker)
	if mode != testgate.DockerSuite && mode != testgate.DockerExcluded {
		fmt.Fprintf(s.stderr, "count: -docker=%s is neither %s nor %s\n", mode, testgate.DockerSuite,
			testgate.DockerExcluded)

		return testgate.Options{}, false
	}

	if *audited != auditedRequired && *audited != auditedExcluded {
		fmt.Fprintf(s.stderr, "count: -audited=%s is neither %s nor %s\n", *audited, auditedRequired, auditedExcluded)

		return testgate.Options{}, false
	}

	optOut := s.getenv(testgate.OptOutVariable) == testgate.OptOutValue

	return testgate.Options{
		Docker: mode,
		OptOut: optOut,
		CI:     s.getenv("GITHUB_ACTIONS") == "true",
		RequireAudited: auditedInvocationsRequired && mode == testgate.DockerSuite && !optOut &&
			*audited == auditedRequired,
		RequireStatic: staticAuditRequired && mode == testgate.DockerSuite,
	}, true
}

// expect checks one named test's single outcome in go test -json on stdin.
func expect(args []string, s streams) int {
	flags := flag.NewFlagSet("expect", flag.ContinueOnError)
	flags.SetOutput(s.stderr)
	test := flags.String("test", "", "the test's name, exactly")
	action := flags.String("action", "", "pass, fail or skip")
	reason := flags.String("reason", "", "the prefix a skip's reason must begin with")

	if err := flags.Parse(args); err != nil {
		return exitUsage
	}

	if *test == "" || *action == "" {
		fmt.Fprintln(s.stderr, "expect: -test and -action are required")

		return exitUsage
	}

	got, err := testgate.Expect(s.stdin, *test, *action, *reason)
	if err != nil {
		fmt.Fprintf(s.stderr, "expect: FAIL — %v\n", err)

		return exitFail
	}

	fmt.Fprintf(s.stdout, "expect: %s\n", got)

	return exitPass
}
