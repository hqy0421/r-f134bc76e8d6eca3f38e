package store_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"servicefederator/internal/store"
)

func keyOf(namespace, name string) store.ServiceKey {
	return store.ServiceKey{Namespace: namespace, Name: name}
}

func sourceServiceEpoch(name string, epoch int64) string {
	return name + ":" + strconv.FormatInt(epoch, 10)
}

// applyExport delivers one export from source into the consumer's inbox and
// projects it, mirroring the producer/consumer boundary used in production. The
// per-source sequence advances automatically so repeated imports remain
// contiguous.
func applyExport(t *testing.T, database *store.Store, source string, epoch int64, name, endpointUID string) store.Import {
	t.Helper()
	ctx := context.Background()
	if _, err := database.PutPeer(ctx, store.Cluster{ID: source, BaseURL: "http://" + source + ":8080"}); err != nil {
		t.Fatal(err)
	}
	_, _, inboundAck, err := database.PeerWatermarks(ctx, source)
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		t.Fatal(err)
	}
	sequence := inboundAck + 1
	record := store.ExportRecord{
		ID: source + ":" + name + ":" + sourceServiceEpoch(name, epoch), SourceCluster: source, ServiceUID: source + "-" + name,
		Namespace: "default", Name: name, Epoch: epoch, Generation: 1,
		Ports:     []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}},
		Endpoints: []store.Endpoint{{UID: endpointUID, ServiceUID: source + "-" + name, Host: "fixture", InstanceGeneration: 1}},
	}
	record.Digest, _ = record.CalculateDigest()
	result, err := database.Receive(ctx, source, []store.Envelope{{PeerID: "consumer", Sequence: sequence, Record: record}})
	if err != nil {
		t.Fatalf("receive %s: %v (result=%+v)", name, err, result)
	}
	if _, _, err := database.ApplyInbox(ctx, source, sequence); err != nil {
		t.Fatalf("apply %s: %v", name, err)
	}
	imported, err := database.Import(ctx, keyOf("default", name))
	if err != nil {
		t.Fatalf("read import %s: %v", name, err)
	}
	return imported
}

// probeHealthy records a fresh healthy probe for every endpoint the import
// currently owns.
func probeHealthy(t *testing.T, database *store.Store, name string) {
	t.Helper()
	ctx := context.Background()
	targets, err := database.ProbeTargets(ctx, keyOf("default", name))
	if err != nil {
		t.Fatalf("probe targets %s: %v", name, err)
	}
	now := time.Now().UTC()
	for _, target := range targets {
		if err := database.SaveProbe(ctx, store.ProbeResult{Key: target.ProbeKey, Healthy: true, StatusCode: 200,
			CheckedAt: now, LeaseUntil: now.Add(time.Minute)}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReadinessRequiresProbeAndAvailableDependencies(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}

	// Neither side probed yet: not ready.
	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Ready || !result.Blocked || result.Imported == false {
		t.Fatalf("unprobed import should be blocked: %+v", result)
	}
	if len(result.Chain) != 1 || result.Chain[0] != keyOf("default", "api") {
		t.Fatalf("expected chain ending at the import itself: %+v", result.Chain)
	}

	// Probe only the dependency: the import's own probe is still missing.
	probeHealthy(t, consumer, "db")
	result, err = consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Ready {
		t.Fatalf("import without its own probe must not be ready: %+v", result)
	}

	// Probe the import too: now both are healthy.
	probeHealthy(t, consumer, "api")
	result, err = consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Ready || result.Blocked {
		t.Fatalf("healthy import with healthy dependency must be ready: %+v", result)
	}
	if len(result.Dependencies) != 1 || result.Dependencies[0] != keyOf("default", "db") {
		t.Fatalf("dependencies not reported: %+v", result.Dependencies)
	}
}

func TestReadinessIgnoresDependenciesOutsideTheConfiguredSet(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "metrics", "metrics-1")
	probeHealthy(t, consumer, "api")
	// metrics is never probed and nothing depends on it.
	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Ready {
		t.Fatalf("unrelated import degraded readiness: %+v", result)
	}
	// The unrelated import is still reported blocked on its own pages, but it
	// does not affect api.
	metrics, err := consumer.Readiness(ctx, keyOf("default", "metrics"))
	if err != nil {
		t.Fatal(err)
	}
	if metrics.Ready {
		t.Fatalf("metrics has no probe and must not be ready: %+v", metrics)
	}
}

func TestDependencyCycleIsRejectedAndRulesPreserved(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	applyExport(t, consumer, "east", 1, "cache", "cache-1")

	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "db"), []store.ServiceKey{keyOf("default", "api")}); !errors.Is(err, store.ErrDependencyCycle) {
		t.Fatalf("expected cycle rejection, got %v", err)
	}
	// The rejected update must not have altered db's (empty) rules.
	rules, err := consumer.Dependencies(ctx, keyOf("default", "db"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 0 {
		t.Fatalf("failed update left a partial rule: %+v", rules)
	}
	// api's rule is untouched.
	apiRules, err := consumer.Dependencies(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if len(apiRules) != 1 || apiRules[0] != keyOf("default", "db") {
		t.Fatalf("previous rule was lost: %+v", apiRules)
	}
	// A three-node cycle is also rejected without changing rules.
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "db"), []store.ServiceKey{keyOf("default", "cache")}); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "cache"), []store.ServiceKey{keyOf("default", "api")}); !errors.Is(err, store.ErrDependencyCycle) {
		t.Fatalf("expected transitive cycle rejection, got %v", err)
	}
	cacheRules, _ := consumer.Dependencies(ctx, keyOf("default", "cache"))
	if len(cacheRules) != 0 {
		t.Fatalf("cache rule was not preserved after rejection: %+v", cacheRules)
	}
	// A self dependency is rejected.
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "api")}); !errors.Is(err, store.ErrDependencyCycle) {
		t.Fatalf("expected self-cycle rejection, got %v", err)
	}
}

func TestWithdrawalListsFullChainAndReimportRecovers(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	probeHealthy(t, consumer, "api")
	probeHealthy(t, consumer, "db")
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	ready, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil || !ready.Ready {
		t.Fatalf("expected ready before withdrawal: %+v err=%v", ready, err)
	}

	// Withdraw db (epoch 2) from the same source. The single source's next
	// sequence is 3 after api and db were applied as sequences 1 and 2.
	withdraw := store.ExportRecord{ID: "east:db:2", SourceCluster: "east", ServiceUID: "east-db", Namespace: "default",
		Name: "db", Epoch: 2, Generation: 1, Withdrawn: true,
		Ports: []store.PortContract{{Name: "http", Protocol: "http", Port: 80, TargetPort: 18081}}}
	withdraw.Digest, _ = withdraw.CalculateDigest()
	if _, err := consumer.Receive(ctx, "east", []store.Envelope{{PeerID: "consumer", Sequence: 3, Record: withdraw}}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := consumer.ApplyInbox(ctx, "east", 3); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.Import(ctx, keyOf("default", "db")); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("withdrawn dependency still projected: %v", err)
	}

	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Ready || !result.Blocked {
		t.Fatalf("api should be blocked after dependency withdrawal: %+v", result)
	}
	if len(result.Chain) != 2 || result.Chain[0] != keyOf("default", "api") || result.Chain[1] != keyOf("default", "db") {
		t.Fatalf("chain does not lead to the unavailable dependency: %+v", result.Chain)
	}
	if result.Unavailable == nil || *result.Unavailable != keyOf("default", "db") {
		t.Fatalf("unavailable target not reported: %+v", result.Unavailable)
	}

	// Re-import db (epoch 3) and probe: readiness recovers automatically.
	applyExport(t, consumer, "east", 3, "db", "db-1")
	probeHealthy(t, consumer, "db")
	result, err = consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Ready {
		t.Fatalf("api did not recover after re-import and probe: %+v", result)
	}
}

func TestReadinessSurvivesRestartWithSameRules(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/consumer.db"
	consumer, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	probeHealthy(t, consumer, "api")
	probeHealthy(t, consumer, "db")
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	before, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil || !before.Ready {
		t.Fatalf("pre-restart readiness: %+v err=%v", before, err)
	}
	consumer.Close()

	reopened, err := store.Open(ctx, path, "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	rules, err := reopened.Dependencies(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0] != keyOf("default", "db") {
		t.Fatalf("rules did not persist across restart: %+v", rules)
	}
	after, err := reopened.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if !after.Ready {
		t.Fatalf("readiness changed after restart with identical rules: %+v", after)
	}
}

func TestRawProbeResultsRemainQueryableWhenBlocked(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	probeHealthy(t, consumer, "api")
	// db is left unprobed, so api is blocked on the dependency.
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Ready || len(result.Chain) != 2 || result.Chain[1] != keyOf("default", "db") {
		t.Fatalf("expected chain through the unprobed dependency: %+v", result)
	}
	// api's own probe is independent and still healthy and queryable.
	probes, err := consumer.ImportProbes(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if len(probes) != 1 || !probes[0].Healthy {
		t.Fatalf("raw probe result was degraded by dependency state: %+v", probes)
	}
	if !result.ProbeHealthy {
		t.Fatalf("api's own probe verdict was overwritten: %+v", result)
	}
	if len(result.Probes) != 1 || !result.Probes[0].Healthy {
		t.Fatalf("readiness did not expose the raw probe: %+v", result.Probes)
	}
}

func TestConfiguredRuleForMissingDependencyBlocksWithOwnKey(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	probeHealthy(t, consumer, "api")
	// db is configured as a required dependency but never imported.
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if result.Ready {
		t.Fatalf("missing dependency should block: %+v", result)
	}
	if len(result.Chain) != 2 || result.Chain[1] != keyOf("default", "db") {
		t.Fatalf("chain should end at the missing dependency: %+v", result.Chain)
	}
	if result.Unavailable == nil || *result.Unavailable != keyOf("default", "db") {
		t.Fatalf("missing dependency not identified: %+v", result.Unavailable)
	}
	// The rule itself is queryable even though no import exists.
	rules, err := consumer.Dependencies(ctx, keyOf("default", "api"))
	if err != nil || len(rules) != 1 {
		t.Fatalf("configured rule lost: %+v err=%v", rules, err)
	}
}

func TestReadinessChainTraversesNestedDependencies(t *testing.T) {
	ctx := context.Background()
	consumer := openStore(t, "consumer")
	applyExport(t, consumer, "east", 1, "api", "api-1")
	applyExport(t, consumer, "east", 1, "db", "db-1")
	probeHealthy(t, consumer, "api")
	probeHealthy(t, consumer, "db")
	// api -> db. Add a third hop so a chain of length 3 must appear.
	applyExport(t, consumer, "east", 1, "storage", "storage-1")
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "api"), []store.ServiceKey{keyOf("default", "db")}); err != nil {
		t.Fatal(err)
	}
	if _, err := consumer.ReplaceDependencies(ctx, keyOf("default", "db"), []store.ServiceKey{keyOf("default", "storage")}); err != nil {
		t.Fatal(err)
	}
	result, err := consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	// api and db are healthy, storage is unprobed: chain api -> db -> storage.
	if result.Ready || len(result.Chain) != 3 {
		t.Fatalf("nested chain not reported: %+v", result.Chain)
	}
	want := []store.ServiceKey{keyOf("default", "api"), keyOf("default", "db"), keyOf("default", "storage")}
	for index, key := range want {
		if result.Chain[index] != key {
			t.Fatalf("chain[%d]=%v want %v (full=%+v)", index, result.Chain[index], key, result.Chain)
		}
	}
	probeHealthy(t, consumer, "storage")
	result, err = consumer.Readiness(ctx, keyOf("default", "api"))
	if err != nil {
		t.Fatal(err)
	}
	if !result.Ready {
		t.Fatalf("nested recovery failed: %+v", result)
	}
}
