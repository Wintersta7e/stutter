package deletion_test

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
)

// Bounds on the process scans around a killed check.
const (
	// secondSignalGap is how long after the first interrupt the second is sent.
	secondSignalGap = 300 * time.Millisecond
	// goneWithin is how soon after the fatal signal nothing of the check may remain.
	goneWithin = time.Second
	// secondSignalBound is how soon after a second interrupt the process must be gone.
	secondSignalBound = 500 * time.Millisecond
	// pluginWait bounds the wait for the compose plugin to block on its model.
	pluginWait = 5 * time.Minute
	// pluginSettle lets the held plugin reach its read of the model before the kill.
	pluginSettle = 500 * time.Millisecond
	procPoll     = 50 * time.Millisecond
	// composePlugin is the compose plugin's process name.
	composePlugin = "docker-compose"
)

// The toy's consumers in the order a check reaches them.
const (
	firstChecked  = "headerguard"
	secondChecked = "httpguard"
	uncoveredName = "uncovered"
)

// reportEnd is the last line of an invocation's report: a setup failure names itself there.
func reportEnd(r audit.Result) string {
	lines := strings.Split(strings.TrimSpace(r.Stdout), "\n")

	return lines[len(lines)-1]
}

func TestAnInterruptAfterTheFirstConsumerKeepsTheReport(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)

	// A run line naming the second consumer is printed when its first run ends: the first consumer's
	// check is complete, and the second's is under way.
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil),
		Actions: []audit.Action{{After: "consumer=" + secondChecked + " ", Signal: os.Interrupt}},
	})

	id := read(t, r)

	for _, c := range id.Consumers {
		want := report.BucketSetup

		switch c.Name {
		case firstChecked:
			want = report.BucketPass
		case uncoveredName:
			want = report.BucketNotCovered
		default:
		}

		t.Logf("%s: %s", c.Name, c.Bucket)

		if c.Bucket != want {
			t.Errorf("%s: bucket %q, want %q", c.Name, c.Bucket, want)
		}
	}

	if id.Buckets[report.BucketFail] != 0 || r.ExitCode != report.ExitSetupError {
		t.Errorf("fail=%d exit %d: with no FAIL and a SETUP, the exit is 3", id.Buckets[report.BucketFail],
			r.ExitCode)
	}

	if !strings.Contains(r.Stderr, "stutter clean") || linesStarting(r.Stderr, "teardown container ") != 1 {
		t.Errorf("stderr carries no interrupt line naming stutter clean, or no teardown line:\n%s\nstdout:\n%s",
			r.Stderr, r.Stdout)
	}
}

func TestASecondInterruptThroughTheBinaryLeavesTheRestToTheSweep(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	stateDir := t.TempDir()

	var second time.Time

	first := audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, DeferResidue: true, Expect: audit.Provisions,
		Args: project.Args("check", nil, consumerFlag, plantedName),
		Actions: []audit.Action{
			{After: "run consumer=" + plantedName, Signal: os.Interrupt},
			{Delay: secondSignalGap, Signal: os.Interrupt, Do: func(string) { second = time.Now() }},
		},
	})

	gone := first.Ended.Sub(second)
	t.Logf("gone %v after the second interrupt; ended by %v", gone, first.Signal)

	// A check the second interrupt did not kill ended by itself and tore itself down: nothing is left
	// for the next invocations to find, so they are not run.
	if first.Signal != syscall.SIGINT {
		t.Fatalf("the check ended by exit %d signal %v, not killed by the second interrupt; its report ends %q",
			first.ExitCode, first.Signal, reportEnd(first))
	}

	if gone > secondSignalBound {
		t.Errorf("gone %v after the second interrupt, want within %v", gone, secondSignalBound)
	}

	t.Logf("ledger ops after the kill: %v", readLedger(t, first))

	audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, Adopt: []string{first.CheckID}, Expect: audit.Provisions,
		Args: project.Args("check", nil, consumerFlag, plantedName),
	})
	audit.Run(t, audit.Invocation{
		Args: []string{cleanCommand}, StateDir: stateDir, Adopt: []string{first.CheckID}, Expect: audit.NoMutation,
	})

	first.Gone(t)
}

func TestAKilledCheckIsSweptByTheNext(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	stateDir := t.TempDir()

	first := audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, DeferResidue: true, Expect: audit.Provisions,
		Args:    project.Args("check", nil, consumerFlag, plantedName),
		Actions: []audit.Action{{After: "run consumer=" + plantedName, Signal: syscall.SIGKILL}},
	})

	left := first.Docker.Listing(t, rules.LabelCheck+"="+first.CheckID)
	t.Logf("the killed check left %d resources", count(left))

	if first.Signal != syscall.SIGKILL || count(left) == 0 {
		t.Fatalf("ended by exit %d signal %v leaving %d resources: the kill must leave something to sweep; "+
			"its report ends %q", first.ExitCode, first.Signal, count(left), reportEnd(first))
	}

	next := audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, Adopt: []string{first.CheckID}, Expect: audit.Provisions,
		Args: project.Args("check", nil, consumerFlag, plantedName),
	})

	if sweep := sweepOf(t, next.Stderr); sweep.swept != 1 {
		t.Errorf("the next check swept %d checks, want the killed one", sweep.swept)
	}

	first.Gone(t)
}

// sweep is what a check's sweep line says: how many dead checks it swept, how many it skipped.
type sweep struct {
	swept, skipped int
}

// sweepOf reads the sweep line off stderr.
func sweepOf(t *testing.T, stderr string) sweep {
	t.Helper()

	for line := range strings.Lines(stderr) {
		rest, ok := strings.CutPrefix(line, "stutter: sweep ")
		if !ok {
			continue
		}

		var read sweep

		for field := range strings.FieldsSeq(rest) {
			key, value, _ := strings.Cut(field, "=")

			n, err := strconv.Atoi(value)

			switch {
			case key == "swept" && err == nil:
				read.swept = n
			case key == "skipped" && err == nil:
				read.skipped = n
			default:
			}
		}

		return read
	}

	t.Fatalf("no sweep line on stderr:\n%s", stderr)

	return sweep{}
}

func TestTwoConcurrentChecksKeepTheirSoloVerdicts(t *testing.T) {
	t.Parallel()

	stateDir := t.TempDir()
	started := make(chan struct{})
	startedOnce := sync.OnceFunc(func() { close(started) })
	results := make([]audit.Result, 2)

	// Judged once both checks have ended: the parent's cleanup runs after its subtests.
	t.Cleanup(func() {
		for i, r := range results {
			sweep := sweepOf(t, r.Stderr)
			t.Logf("check %d: swept=%d skipped=%d", i, sweep.swept, sweep.skipped)

			if sweep.swept != 0 {
				t.Errorf("check %d swept %d checks: a live check is never swept", i, sweep.swept)
			}

			if i == 1 && sweep.skipped == 0 {
				t.Error("the second check's sweep met no live check")
			}

			if got, want := read(t, r), audit.ToyIdentity(); got.Text() != want.Text() {
				t.Errorf("check %d beside another:\n%s\nalone:\n%s", i, got.Text(), want.Text())
			}
		}
	})

	// The second check opens once the first holds its ledger, so its sweep meets a live check.
	for i := range results {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Parallel()

			project := audit.Fixture(t)
			inv := audit.Invocation{
				Project: &project, StateDir: stateDir, Expect: audit.Provisions, Unbounded: true,
				Args: project.Args("check", nil),
			}

			if i == 0 {
				defer startedOnce()

				inv.Actions = []audit.Action{{After: "stutter: check id=", Do: func(string) { startedOnce() }}}
			} else {
				<-started
			}

			results[i] = audit.Run(t, inv)
		})
	}
}

// proc is one process as /proc/<pid>/stat names it.
type proc struct {
	comm       string
	pid, ppid  int
	pgrp       int
	descendant bool
}

// processes reads every process, marking the descendants of root.
func processes(root int) map[int]proc {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return nil
	}

	all := map[int]proc{}

	for _, entry := range entries {
		pid, err := strconv.Atoi(entry.Name())
		if err != nil {
			continue
		}

		stat, err := os.ReadFile(filepath.Join("/proc", entry.Name(), "stat"))
		if err != nil {
			continue
		}

		// comm is parenthesised and may hold spaces; the fields after it are fixed.
		text := string(stat)
		open, closing := strings.IndexByte(text, '('), strings.LastIndexByte(text, ')')

		if open < 0 || closing < open {
			continue
		}

		fields := strings.Fields(text[closing+1:])
		if len(fields) < 3 {
			continue
		}

		ppid, ppidErr := strconv.Atoi(fields[1])
		pgrp, pgrpErr := strconv.Atoi(fields[2])

		if ppidErr != nil || pgrpErr != nil {
			continue
		}

		all[pid] = proc{comm: text[open+1 : closing], pid: pid, ppid: ppid, pgrp: pgrp}
	}

	for pid, p := range all {
		for up, hops := p.ppid, 0; up > 1 && hops < len(all); up, hops = all[up].ppid, hops+1 {
			if up == root {
				p.descendant = true
				all[pid] = p

				break
			}
		}
	}

	return all
}

// building reports whether a compose plugin process was run for a build.
func building(pid int) bool {
	cmdline, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))

	return err == nil && slices.Contains(strings.Split(string(cmdline), "\x00"), "build")
}

// heldBuild is the compose plugin a check left blocked on its model, and the process group it runs in.
type heldBuild struct {
	group  []int
	plugin int
	pgrp   int
}

// awaitHeldBuild waits for this test process's stutter child to run the compose plugin, lets it block
// on its model, and records its process group.
func awaitHeldBuild(t *testing.T) heldBuild {
	t.Helper()

	deadline := time.Now().Add(pluginWait)

	for time.Now().Before(deadline) {
		for _, p := range processes(os.Getpid()) {
			if !p.descendant || p.comm != composePlugin || !building(p.pid) {
				continue
			}

			time.Sleep(pluginSettle)

			held := heldBuild{plugin: p.pid, pgrp: p.pgrp}

			for _, member := range processes(os.Getpid()) {
				if member.pgrp == p.pgrp {
					held.group = append(held.group, member.pid)
				}
			}

			return held
		}

		time.Sleep(procPoll)
	}

	t.Errorf("no %s process of this check within %v", composePlugin, pluginWait)

	return heldBuild{}
}

func TestAKilledBuildLeavesNoDockerChild(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	stateDir := t.TempDir()

	var (
		held        heldBuild
		aliveAtKill bool
		killed      time.Time
	)

	// The build is the check's first change to the engine: killed while it is held, the check has
	// changed nothing yet, and its ledger holds only the build's intent.
	first := audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, Shim: audit.ShimHoldBuild,
		Expect: audit.NoMutation, Args: project.Args("check", nil, consumerFlag, plantedName),
		Actions: []audit.Action{
			{Do: func(string) {
				held = awaitHeldBuild(t)
				aliveAtKill = processes(os.Getpid())[held.plugin].comm == composePlugin
			}},
			{Signal: syscall.SIGKILL, Do: func(string) { killed = time.Now() }},
		},
	})
	defer first.Release()

	if first.CheckID == "" {
		t.Fatalf("the killed check printed no check line:\n%s", first.Stderr)
	}

	t.Logf("compose plugin %d alive at the kill=%v; its group %d: %v", held.plugin, aliveAtKill, held.pgrp,
		held.group)

	if held.plugin == 0 || !aliveAtKill || first.Signal != syscall.SIGKILL {
		t.Fatalf("plugin %d alive=%v, ended by exit %d signal %v: the kill must land while the plugin is held; "+
			"its report ends %q", held.plugin, aliveAtKill, first.ExitCode, first.Signal, reportEnd(first))
	}

	time.Sleep(time.Until(killed.Add(goneWithin)))

	for _, p := range processes(0) {
		if p.pgrp == held.pgrp || p.pid == held.plugin && p.comm == composePlugin {
			t.Errorf("%s %d of the killed check's group %d alive %v after stutter died", p.comm, p.pid, held.pgrp,
				goneWithin)
		}
	}

	first.Release()

	next := audit.Run(t, audit.Invocation{
		Project: &project, StateDir: stateDir, Adopt: []string{first.CheckID}, Expect: audit.Provisions,
		Args: project.Args("check", nil, consumerFlag, plantedName),
	})

	if sweep := sweepOf(t, next.Stderr); sweep.swept != 1 {
		t.Errorf("the next check swept %d checks, want the killed one's build intent resolved", sweep.swept)
	}
}
