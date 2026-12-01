package app_test

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"servicefederator/internal/app"
	"servicefederator/internal/store"
)

// TestDependencyReadinessAPI drives the consumer's dependency gate over real
// HTTP: two fixtures are published through a producer, a rule api -> db is
// configured, readiness follows the probes, a failing dependency produces a
// complete chain, raw probe results stay queryable, cycle updates are rejected
// and rules survive a restart.
func TestDependencyReadinessAPI(t *testing.T) {
	ctx := context.Background()
	producerStore := openStore(t, "producer")
	consumerStore := openStore(t, "consumer")
	producer := app.New(app.Config{Store: producerStore})
	consumer := app.New(app.Config{Store: consumerStore})
	consumerServer := httptest.NewServer(consumer.Handler())
	defer consumerServer.Close()

	putJSON(t, producer.Handler(), "/v1/peers/consumer", map[string]any{"base_url": consumerServer.URL, "priority": 100}, http.StatusOK)

	apiFixture := newFixture(t)
	defer apiFixture.Close()
	dbFixture := newFixture(t)
	defer dbFixture.Close()

	register := func(uid, name string, targetPort int, host string) {
		postJSON(t, producer.Handler(), "/v1/services", map[string]any{
			"uid": uid, "namespace": "default", "name": name, "generation": 1,
			"ports":     []map[string]any{{"name": "http", "protocol": "http", "port": 80, "target_port": targetPort}},
			"endpoints": []map[string]any{{"uid": uid + "-1", "host": host, "instance_generation": 1}},
		}, http.StatusCreated)
		postJSON(t, producer.Handler(), "/v1/exports/"+uid, map[string]any{"peers": []string{"consumer"}}, http.StatusCreated)
		postJSON(t, producer.Handler(), "/v1/exchange/sync/consumer", map[string]any{}, http.StatusOK)
	}
	register("api-uid", "api", apiFixture.port(), apiFixture.host())
	register("db-uid", "db", dbFixture.port(), dbFixture.host())

	putJSON(t, consumer.Handler(), "/v1/imports/default/api/dependencies", map[string]any{
		"dependencies": []map[string]string{{"namespace": "default", "name": "db"}},
	}, http.StatusOK)

	readinessOf := func(path string, status int) store.Readiness {
		t.Helper()
		body := getJSON(t, consumer.Handler(), path, status)
		var value store.Readiness
		if err := json.Unmarshal(body, &value); err != nil {
			t.Fatal(err)
		}
		return value
	}

	if value := readinessOf("/v1/imports/default/api/ready", http.StatusOK); value.Ready || !value.Blocked {
		t.Fatalf("unprobed import should be blocked: %+v", value)
	}

	postJSON(t, consumer.Handler(), "/v1/imports/default/api/probe", map[string]any{}, http.StatusOK)
	postJSON(t, consumer.Handler(), "/v1/imports/default/db/probe", map[string]any{}, http.StatusOK)

	value := readinessOf("/v1/imports/default/api/ready", http.StatusOK)
	if !value.Ready || len(value.Chain) != 0 {
		t.Fatalf("api should be ready after probing both: %+v", value)
	}
	getJSON(t, consumer.Handler(), "/v1/ready", http.StatusOK)

	// Degrade the dependency and re-probe: api must transmit the full chain.
	dbFixture.setHealthy(false)
	postJSON(t, consumer.Handler(), "/v1/imports/default/db/probe", map[string]any{}, http.StatusOK)
	value = readinessOf("/v1/imports/default/api/ready", http.StatusOK)
	if value.Ready {
		t.Fatalf("api should be blocked after dependency probe failure: %+v", value)
	}
	want := []store.ServiceKey{{Namespace: "default", Name: "api"}, {Namespace: "default", Name: "db"}}
	if len(value.Chain) != len(want) {
		t.Fatalf("chain does not lead to the failing dependency: %+v", value.Chain)
	}
	for index := range want {
		if value.Chain[index] != want[index] {
			t.Fatalf("chain[%d]=%v want %v", index, value.Chain[index], want[index])
		}
	}
	getJSON(t, consumer.Handler(), "/v1/ready", http.StatusServiceUnavailable)

	// api's own raw probe is unaffected and still queryable.
	var probes []store.ProbeResult
	if err := json.Unmarshal(getJSON(t, consumer.Handler(), "/v1/imports/default/api/probes", http.StatusOK), &probes); err != nil {
		t.Fatal(err)
	}
	if len(probes) != 1 || !probes[0].Healthy {
		t.Fatalf("api raw probe should remain healthy: %+v", probes)
	}

	// A cycle is rejected and leaves the existing rules intact.
	putJSON(t, consumer.Handler(), "/v1/imports/default/db/dependencies", map[string]any{
		"dependencies": []map[string]string{{"namespace": "default", "name": "api"}},
	}, http.StatusConflict)

	// The rule survives a restart of the consumer process.
	consumerStore.Close()
	reopened, err := store.Open(ctx, consumerStore.Path(), "consumer")
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var payload struct {
		Dependencies []store.ServiceKey `json:"dependencies"`
	}
	body := getJSON(t, app.New(app.Config{Store: reopened}).Handler(), "/v1/imports/default/api/dependencies", http.StatusOK)
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Dependencies) != 1 || payload.Dependencies[0] != (store.ServiceKey{Namespace: "default", Name: "db"}) {
		t.Fatalf("rules did not persist across restart: %+v", payload.Dependencies)
	}
}

type fixture struct {
	server  *httptest.Server
	healthy atomic.Bool
	portNum int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{portNum: 0}
	f.healthy.Store(true)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if !f.healthy.Load() {
			http.Error(w, "unhealthy", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	_, portText, err := net.SplitHostPort(f.server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range portText {
		f.portNum = f.portNum*10 + int(r-'0')
	}
	return f
}

func (f *fixture) port() int             { return f.portNum }
func (f *fixture) host() string          { return "127.0.0.1" }
func (f *fixture) Close()                { f.server.Close() }
func (f *fixture) setHealthy(value bool) { f.healthy.Store(value) }
