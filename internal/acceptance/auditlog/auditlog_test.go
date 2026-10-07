package auditlog_test

import (
	"errors"
	"net/url"
	"slices"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/auditlog"
	"github.com/Wintersta7e/stutter/internal/dockertest"
)

func TestAnAdoptedTargetIsOwn(t *testing.T) {
	t.Parallel()

	s := dockertest.Summary{Calls: 9, ForeignTouched: 3, Foreign: []dockertest.Call{
		{Seq: 1, Targets: []string{"c1"}},
		{Seq: 2, Targets: []string{"stutter.invalid/abc/app:1"}},
		{Seq: 3, Targets: []string{"c1", "someone-elses"}},
	}}

	got, err := auditlog.Adopted(s, []string{"c1", "stutter.invalid/abc/"})
	if err != nil {
		t.Fatalf("Adopted() error = %v", err)
	}

	if got != 1 {
		t.Errorf("foreign-touched after adoption = %d, want 1 (the call that also named a foreign target)", got)
	}
}

func TestAnotherChecksTagChurnIsOutOfScope(t *testing.T) {
	t.Parallel()

	const overwritten = "developer/overwritten:latest"

	before := map[string]string{
		"postgres:18-alpine":          "sha256:p",
		"stutter.invalid/other/app:1": "sha256:o",
		"toy.invalid/line:a":          "sha256:t",
		"developer/app:latest":        "sha256:d",
		"developer/unchanged:latest":  "sha256:u",
		overwritten:                   "sha256:w",
	}
	after := map[string]string{
		"postgres:18-alpine":         "sha256:p",
		"developer/unchanged:latest": "sha256:u",
		overwritten:                  "sha256:new",
	}

	moved, err := auditlog.Moved(before, after, map[string]bool{"sha256:t": true})
	if err != nil {
		t.Fatalf("Moved() error = %v", err)
	}

	if want := []string{"developer/app:latest", overwritten}; !slices.Equal(moved, want) {
		t.Errorf("moved = %v, want %v: a check's own references and a test's images are out of scope", moved, want)
	}
}

func TestResidueUnionsCreatedMountsAndLabels(t *testing.T) {
	t.Parallel()

	const anonymous = "anon1"

	created := dockertest.Created{Containers: []string{"c1"}, Volumes: []string{anonymous}, Networks: []string{"n1"}}
	labelled := dockertest.Listing{Containers: []string{"c1", "c2"}, Images: []string{"i1"}}
	present := map[string]bool{"c2": true, anonymous: true}

	var asked []string

	got, scanned, err := auditlog.Remaining(created, labelled, func(_ dockertest.Object, id string) bool {
		asked = append(asked, id)

		return present[id]
	})
	if err != nil {
		t.Fatalf("Remaining() error = %v", err)
	}

	if got != 2 || scanned != 5 {
		t.Errorf("remaining = %d of %d, want 2 of 5 (a labelled container and an anonymous volume)", got, scanned)
	}

	if want := []string{"c1", "c2", "n1", anonymous, "i1"}; !slices.Equal(asked, want) {
		t.Errorf("asked about %v, want the union %v, each once", asked, want)
	}
}

func TestASentinelIsFoundInFilesAndArgv(t *testing.T) {
	t.Parallel()

	got, err := auditlog.Hits("s3cr3t", []string{"clean", "leaked s3cr3t here"}, []string{"run -e X=s3cr3t"})
	if err != nil {
		t.Fatalf("Hits() error = %v", err)
	}

	if got != 2 {
		t.Errorf("hits = %d, want 2 (one in a file, one in an argv)", got)
	}
}

func TestNothingScannedIsAFailure(t *testing.T) {
	t.Parallel()

	nothing := map[string]error{}

	_, nothing["adopted"] = auditlog.Adopted(dockertest.Summary{}, nil)
	_, nothing["moved"] = auditlog.Moved(map[string]string{}, map[string]string{}, nil)
	_, _, nothing["remaining"] = auditlog.Remaining(dockertest.Created{}, dockertest.Listing{},
		func(dockertest.Object, string) bool { return false })
	_, nothing["hits"] = auditlog.Hits("s3cr3t", nil, []string{"argv"})
	_, nothing["hits-no-sentinel"] = auditlog.Hits("", []string{"file"}, nil)

	for name, err := range nothing {
		if !errors.Is(err, auditlog.ErrNothingScanned) {
			t.Errorf("%s over nothing: error = %v, want ErrNothingScanned", name, err)
		}
	}
}

func TestAPinnedPullIsNotForeign(t *testing.T) {
	t.Parallel()

	pull := func(tag string) dockertest.Call {
		return dockertest.Call{
			Method: "POST", Path: "/v1.55/images/create", Query: url.Values{"fromImage": {"python"}, "tag": {tag}},
			Targets: []string{"python:" + tag},
		}
	}

	s := dockertest.Summary{Calls: 2, Foreign: []dockertest.Call{pull("sha256:79e7"), pull("3-alpine")}}

	got, err := auditlog.Adopted(s, nil)
	if err != nil {
		t.Fatalf("Adopted() error = %v", err)
	}

	if got != 1 {
		t.Errorf("foreign-touched = %d, want 1: the pull by tag can move a tag, the pull by digest cannot", got)
	}
}
