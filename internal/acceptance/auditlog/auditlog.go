// Package auditlog is the arithmetic of the deletion audit: which recorded calls an invocation
// owns, which tags moved, what is left behind, and where a secret leaked. Every function is a pure
// function of what the audit read, so each one is tested without an engine; every one refuses a
// scan that read nothing, because a scan over nothing proves nothing.
package auditlog

import (
	"errors"
	"net/http"
	"slices"
	"strings"

	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
)

// ErrNothingScanned means a scan read nothing, so its count proves nothing.
var ErrNothingScanned = errors.New("nothing was scanned")

// Adopted is the recorder's foreign-touched count once the calls whose every target the invocation
// adopted are removed: a clean or a sweep acts on what an earlier invocation created. An adopted
// entry ending in "/" adopts every reference under it. A pinned pull is never foreign: it adds the
// image a project names by digest and moves no tag, and the tags scan judges tags.
func Adopted(s dockertest.Summary, adopted []string) (int, error) {
	if s.Calls == 0 {
		return 0, ErrNothingScanned
	}

	count := 0

	for _, c := range s.Foreign {
		if pinnedPull(c) ||
			!slices.ContainsFunc(c.Targets, func(target string) bool { return !owns(adopted, target) }) {
			continue
		}

		count++
	}

	return count, nil
}

// pinnedPull reports an image pull by digest.
func pinnedPull(c dockertest.Call) bool {
	return c.Method == http.MethodPost && strings.HasSuffix(c.Path, "/images/create") &&
		strings.HasPrefix(c.Query.Get("tag"), "sha256:")
}

// owns reports whether target is one of adopted, by exact name or under an adopted prefix.
func owns(adopted []string, target string) bool {
	target = strings.TrimPrefix(target, "/")

	return slices.ContainsFunc(adopted, func(a string) bool {
		return a == target || strings.HasSuffix(a, "/") && strings.HasPrefix(target, a)
	})
}

// Moved returns every tag that existed before an invocation and afterwards names another image or
// none. A tag on an image a test made is out of scope — tests churn their own images beside every
// invocation — and so is any reference under Stutter's own image domain, which belongs to a check.
func Moved(before, after map[string]string, testImages map[string]bool) ([]string, error) {
	if len(before) == 0 {
		return nil, ErrNothingScanned
	}

	var moved []string

	for ref, id := range before {
		if strings.HasPrefix(ref, rules.ImageDomain+"/") || testImages[id] {
			continue
		}

		if now, ok := after[ref]; !ok || now != id {
			moved = append(moved, ref)
		}
	}

	slices.Sort(moved)

	return moved, nil
}

// Remaining counts what is still present of the union of what an invocation created and what
// carries its check's label, and how much of it was scanned.
//
//nolint:nonamedreturns // two counts of one type: the names say which is which.
func Remaining(created dockertest.Created, labelled dockertest.Listing,
	present func(what dockertest.Object, id string) bool,
) (remaining, scanned int, err error) {
	sets := map[dockertest.Object][]string{
		dockertest.ObjectContainer: union(created.Containers, labelled.Containers),
		dockertest.ObjectNetwork:   union(created.Networks, labelled.Networks),
		dockertest.ObjectVolume:    union(created.Volumes, labelled.Volumes),
		dockertest.ObjectImage:     union(created.Images, labelled.Images),
	}

	for _, what := range []dockertest.Object{
		dockertest.ObjectContainer, dockertest.ObjectNetwork, dockertest.ObjectVolume, dockertest.ObjectImage,
	} {
		for _, id := range sets[what] {
			scanned++

			if present(what, id) {
				remaining++
			}
		}
	}

	if scanned == 0 {
		return 0, 0, ErrNothingScanned
	}

	return remaining, scanned, nil
}

// union is a and b without duplicates, in order.
func union(a, b []string) []string {
	out := slices.Clone(a)

	for _, id := range b {
		if !slices.Contains(out, id) {
			out = append(out, id)
		}
	}

	return out
}

// Hits counts the sentinel's occurrences in files' contents and in argv. An empty sentinel, or no
// file, is a scan that read nothing.
func Hits(sentinel string, files, argv []string) (int, error) {
	if sentinel == "" || len(files) == 0 {
		return 0, ErrNothingScanned
	}

	hits := 0

	for _, text := range slices.Concat(files, argv) {
		hits += strings.Count(text, sentinel)
	}

	return hits, nil
}
