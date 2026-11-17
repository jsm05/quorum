package main

import (
	"strings"
	"testing"
)

// TestBadFixture is T3.16: every rule fires on a deliberately bad file, and
// the allowed uses do not.
func TestBadFixture(t *testing.T) {
	findings, err := checkDir("testdata/bad")
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`imports "os"`,
		`imports "sync"`,
		"go statement",
		"time.Now",
		"rand.IntN",
	}
	if len(findings) != len(want) {
		t.Fatalf("got %d findings, want %d:\n%s", len(findings), len(want), strings.Join(findings, "\n"))
	}
	for _, w := range want {
		found := false
		for _, f := range findings {
			if strings.Contains(f, w) {
				found = true
			}
		}
		if !found {
			t.Errorf("no finding mentions %q", w)
		}
	}
}

// TestCorePackagesClean runs the checker on the real core packages.
func TestCorePackagesClean(t *testing.T) {
	for _, p := range corePackages {
		findings, err := checkDir("../../internal/" + p)
		if err != nil {
			continue // package does not exist yet
		}
		if len(findings) > 0 {
			t.Errorf("%s:\n%s", p, strings.Join(findings, "\n"))
		}
	}
}
