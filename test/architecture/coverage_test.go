package architecture

import (
	"sort"
	"strings"
	"testing"
)

// TestArchitectureRuleCoverage fails when an internal package has neither a Rule
// nor a SharedRoots entry, so a new package cannot escape the dependency checks.
func TestArchitectureRuleCoverage(t *testing.T) {
	modPath, modDir := moduleInfo(t)
	byPath := loadPackages(t, modDir)

	internalPrefix := modPath + "/internal/"

	var internalPkgs []string
	for path, pkg := range byPath {
		if !strings.HasPrefix(path, internalPrefix) {
			continue
		}
		if len(pkg.GoFiles) == 0 {
			continue
		}
		internalPkgs = append(internalPkgs, path)
	}

	covered := make(map[string]bool, len(Rules))
	for _, r := range Rules {
		covered[r.Package] = true
	}

	var unclassified []string
	for _, path := range internalPkgs {
		if covered[path] || isAllowed(path, SharedRoots) {
			continue
		}
		unclassified = append(unclassified, path)
	}
	sort.Strings(unclassified)

	if len(unclassified) > 0 {
		t.Errorf("internal packages are not classified in test/architecture/rules.go; " +
			"add a Rule declaring each one's allowed dependencies, or a SharedRoots " +
			"entry if it is shared infrastructure:")
		for _, p := range unclassified {
			t.Errorf("  - %s", p)
		}
	}

	for _, shared := range SharedRoots {
		matched := false
		for _, path := range internalPkgs {
			if matchesPrefix(path, shared) {
				matched = true
				break
			}
		}
		if !matched {
			t.Errorf("SharedRoots entry matches no internal package (stale?): %s", shared)
		}
	}
}
