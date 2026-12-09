package engine

import (
	"os/exec"
	"strings"
	"testing"
)

// The shared packages must stay free of Postgres, directly or not: the SQLite entry point
// builds on them and must not pull pgx into a program that only uses SQLite.
func TestSharedPackagesDoNotImportPgx(t *testing.T) {
	for _, pkg := range []string{".", "../model"} {
		out, err := exec.Command("go", "list", "-deps", pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s: %v\n%s", pkg, err, out)
		}
		for _, dep := range strings.Fields(string(out)) {
			if strings.Contains(dep, "jackc/pgx") || strings.Contains(dep, "testcontainers") {
				t.Errorf("%s imports %s", pkg, dep)
			}
		}
	}
}
