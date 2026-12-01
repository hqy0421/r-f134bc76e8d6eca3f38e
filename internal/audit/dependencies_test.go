package audit_test

import (
	"context"
	"path/filepath"
	"testing"

	"servicefederator/internal/audit"
	"servicefederator/internal/store"
)

func openStore(t *testing.T, cluster string) *store.Store {
	t.Helper()
	database, err := store.Open(context.Background(), filepath.Join(t.TempDir(), cluster+".db"), cluster)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func hasCode(report audit.Report, code string) bool {
	for _, finding := range report.Findings {
		if finding.Code == code {
			return true
		}
	}
	return false
}

// TestAuditFlagsOutOfBandDependencyCycle inserts an impossible cycle directly
// into the database to prove the auditor detects what a writer would reject.
func TestAuditFlagsOutOfBandDependencyCycle(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	now := "2026-01-01T00:00:00Z"
	statements := []string{
		`INSERT INTO import_dependencies(namespace,name,dependency_namespace,dependency_name,created_at,updated_at)
			VALUES('default','api','default','db','` + now + `','` + now + `')`,
		`INSERT INTO import_dependencies(namespace,name,dependency_namespace,dependency_name,created_at,updated_at)
			VALUES('default','db','default','api','` + now + `','` + now + `')`,
	}
	for _, statement := range statements {
		if _, err := database.DB().ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !hasCode(report, "DEPENDENCY_CYCLE") {
		t.Fatalf("auditor missed the cycle: %+v", report.Findings)
	}
}

func TestAuditAcceptsHealthyDependencyGraph(t *testing.T) {
	ctx := context.Background()
	database := openStore(t, "consumer")
	if _, err := database.ReplaceDependencies(ctx, store.ServiceKey{Namespace: "default", Name: "api"},
		[]store.ServiceKey{{Namespace: "default", Name: "db"}}); err != nil {
		t.Fatal(err)
	}
	report, err := audit.New(database).Run(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if hasCode(report, "DEPENDENCY_CYCLE") {
		t.Fatalf("false positive cycle finding: %+v", report.Findings)
	}
}
