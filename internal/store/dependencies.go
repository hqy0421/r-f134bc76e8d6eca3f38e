package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Dependency rules are local consumer configuration. They are keyed by the
// projected import (namespace/name) and survive both the import and the
// dependency disappearing, so the same rules apply again after a re-import.
// Rules are deliberately not foreign-keyed to imports: an operator may prepare
// a rule before the import exists, and a withdrawal must not erase the rule.

func normalizeDependencyKeys(keys []ServiceKey) ([]ServiceKey, error) {
	seen := make(map[ServiceKey]struct{}, len(keys))
	out := make([]ServiceKey, 0, len(keys))
	for _, key := range keys {
		if err := key.Validate(); err != nil {
			return nil, fmt.Errorf("invalid dependency %q: %w", key.String(), err)
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, key)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Namespace == out[j].Namespace {
			return out[i].Name < out[j].Name
		}
		return out[i].Namespace < out[j].Namespace
	})
	return out, nil
}

// ReplaceDependencies atomically replaces the required dependencies of key. An
// empty list removes the rule. A graph containing a cycle (including a self
// reference) is rejected as ErrDependencyCycle and the previous rules remain.
func (s *Store) ReplaceDependencies(ctx context.Context, key ServiceKey, dependencies []ServiceKey) ([]ServiceKey, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	normalized, err := normalizeDependencyKeys(dependencies)
	if err != nil {
		return nil, err
	}
	for _, dependency := range normalized {
		if dependency == key {
			return nil, fmt.Errorf("%w: %s -> %s", ErrDependencyCycle, key.String(), key.String())
		}
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin dependency transaction: %w", err)
	}
	defer tx.Rollback()
	rules, err := dependencyRulesTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	delete(rules, key)
	if len(normalized) > 0 {
		rules[key] = normalized
	}
	if cycle := dependencyCycle(rules); len(cycle) > 0 {
		return nil, fmt.Errorf("%w: %s", ErrDependencyCycle, formatKeyChain(cycle))
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM import_dependencies WHERE namespace=? AND name=?`, key.Namespace, key.Name); err != nil {
		return nil, fmt.Errorf("replace dependencies: %w", err)
	}
	for _, dependency := range normalized {
		if _, err := tx.ExecContext(ctx, `INSERT INTO import_dependencies(namespace,name,dependency_namespace,dependency_name,created_at,updated_at)
			VALUES(?,?,?,?,?,?)`, key.Namespace, key.Name, dependency.Namespace, dependency.Name, dbTime(now), dbTime(now)); err != nil {
			return nil, fmt.Errorf("write dependency %q: %w", dependency.String(), err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit dependencies: %w", err)
	}
	return normalized, nil
}

// SetDependencies is an alias for ReplaceDependencies.
func (s *Store) SetDependencies(ctx context.Context, key ServiceKey, dependencies []ServiceKey) ([]ServiceKey, error) {
	return s.ReplaceDependencies(ctx, key, dependencies)
}

func (s *Store) Dependencies(ctx context.Context, key ServiceKey) ([]ServiceKey, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT dependency_namespace,dependency_name FROM import_dependencies
		WHERE namespace=? AND name=? ORDER BY dependency_namespace,dependency_name`, key.Namespace, key.Name)
	if err != nil {
		return nil, fmt.Errorf("read dependencies: %w", err)
	}
	defer rows.Close()
	dependencies := make([]ServiceKey, 0)
	for rows.Next() {
		var dependency ServiceKey
		if err := rows.Scan(&dependency.Namespace, &dependency.Name); err != nil {
			return nil, fmt.Errorf("scan dependency: %w", err)
		}
		dependencies = append(dependencies, dependency)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dependencies: %w", err)
	}
	return dependencies, nil
}

func (s *Store) ClearDependencies(ctx context.Context, key ServiceKey) error {
	_, err := s.ReplaceDependencies(ctx, key, nil)
	return err
}

// DependencyRules returns every configured rule set. A key with an explicit
// but empty rule set is absent, which is equivalent to "no dependencies".
func (s *Store) DependencyRules(ctx context.Context) (map[ServiceKey][]ServiceKey, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT namespace,name,dependency_namespace,dependency_name FROM import_dependencies
		ORDER BY namespace,name,dependency_namespace,dependency_name`)
	if err != nil {
		return nil, fmt.Errorf("list dependency rules: %w", err)
	}
	defer rows.Close()
	rules := make(map[ServiceKey][]ServiceKey)
	for rows.Next() {
		var owner, dependency ServiceKey
		if err := rows.Scan(&owner.Namespace, &owner.Name, &dependency.Namespace, &dependency.Name); err != nil {
			return nil, fmt.Errorf("scan dependency rule: %w", err)
		}
		rules[owner] = append(rules[owner], dependency)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dependency rules: %w", err)
	}
	return rules, nil
}

func dependencyRulesTx(ctx context.Context, tx *sql.Tx) (map[ServiceKey][]ServiceKey, error) {
	rows, err := tx.QueryContext(ctx, `SELECT namespace,name,dependency_namespace,dependency_name FROM import_dependencies
		ORDER BY namespace,name,dependency_namespace,dependency_name`)
	if err != nil {
		return nil, fmt.Errorf("list dependency rules: %w", err)
	}
	defer rows.Close()
	rules := make(map[ServiceKey][]ServiceKey)
	for rows.Next() {
		var owner, dependency ServiceKey
		if err := rows.Scan(&owner.Namespace, &owner.Name, &dependency.Namespace, &dependency.Name); err != nil {
			return nil, fmt.Errorf("scan dependency rule: %w", err)
		}
		rules[owner] = append(rules[owner], dependency)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dependency rules: %w", err)
	}
	return rules, nil
}

// DependencyCycleChain exports the cycle detection used by rule writers, so the
// auditor can verify persisted rules with the exact same algorithm.
func DependencyCycleChain(rules map[ServiceKey][]ServiceKey) []ServiceKey {
	return dependencyCycle(rules)
}

// dependencyCycle returns one concrete cycle as a chain that repeats its first
// node at the end, or nil when the graph is acyclic. The traversal is ordered
// so the same persisted rules always report the same cycle.
func dependencyCycle(rules map[ServiceKey][]ServiceKey) []ServiceKey {
	const (
		unvisited = 0
		visiting  = 1
		done      = 2
	)
	state := make(map[ServiceKey]int, len(rules))
	var stack []ServiceKey
	var cycle []ServiceKey
	var visit func(ServiceKey) bool
	visit = func(node ServiceKey) bool {
		state[node] = visiting
		stack = append(stack, node)
		for _, next := range rules[node] {
			switch state[next] {
			case visiting:
				start := 0
				for index, item := range stack {
					if item == next {
						start = index
						break
					}
				}
				cycle = append(cycle, stack[start:]...)
				cycle = append(cycle, next)
				return true
			case unvisited:
				if visit(next) {
					return true
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[node] = done
		return false
	}
	for _, key := range sortedKeys(rules) {
		if state[key] == unvisited {
			if visit(key) {
				return cycle
			}
		}
	}
	return nil
}

func sortedKeys(rules map[ServiceKey][]ServiceKey) []ServiceKey {
	keys := make([]ServiceKey, 0, len(rules))
	for key := range rules {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Namespace == keys[j].Namespace {
			return keys[i].Name < keys[j].Name
		}
		return keys[i].Namespace < keys[j].Namespace
	})
	return keys
}

func formatKeyChain(chain []ServiceKey) string {
	parts := make([]string, 0, len(chain))
	for _, key := range chain {
		parts = append(parts, key.String())
	}
	return strings.Join(parts, " -> ")
}

// Readiness is the consumer's own judgement of an import. It is derived, never
// stored: every query recomputes it from the projected import, its stored probe
// verdicts and the configured rules, so a re-import plus a fresh probe recovers
// automatically and a restart reuses the same rules.
type Readiness struct {
	Key          ServiceKey   `json:"key"`
	Ready        bool         `json:"ready"`
	Blocked      bool         `json:"blocked"`
	Reason       string       `json:"reason"`
	Imported     bool         `json:"imported"`
	ProbeHealthy bool         `json:"probe_healthy"`
	Dependencies []ServiceKey `json:"dependencies"`
	// Chain is the complete path from this import to the unavailable node. It
	// is present only when Blocked is true; the final element is the import
	// whose probe or projection is missing.
	Chain       []ServiceKey `json:"chain,omitempty"`
	Unavailable *ServiceKey  `json:"unavailable,omitempty"`
	// Probes is the raw probe verdict for this import only. It is independent
	// of readiness and is never rewritten by the dependency evaluation.
	Probes    []ProbeResult `json:"probes,omitempty"`
	CheckedAt time.Time     `json:"checked_at"`
}

type readinessNode struct {
	ready        bool
	reason       string
	imported     bool
	probeHealthy bool
	dependencies []ServiceKey
	chain        []ServiceKey
}

type readinessCounts struct {
	ready   int
	blocked int
}

// readinessCounts evaluates only projected imports for the summary counters.
// Configured keys that are not projected are described by ListReadiness but do
// not count as imports.
func (s *Store) readinessCounts(ctx context.Context) (readinessCounts, error) {
	items, err := s.ListReadiness(ctx)
	if err != nil {
		return readinessCounts{}, err
	}
	var counts readinessCounts
	for _, item := range items {
		if !item.Imported {
			continue
		}
		if item.Ready {
			counts.ready++
		} else {
			counts.blocked++
		}
	}
	return counts, nil
}

// Readiness reports whether the instance probe passed and every required
// dependency is currently available, recursively. Imports without configured
// dependencies are judged only by their own probe and are never affected by
// another import's dependency graph.
func (s *Store) Readiness(ctx context.Context, key ServiceKey) (Readiness, error) {
	if err := s.ensureOpen(); err != nil {
		return Readiness{}, err
	}
	if err := key.Validate(); err != nil {
		return Readiness{}, err
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return Readiness{}, fmt.Errorf("begin readiness snapshot: %w", err)
	}
	defer tx.Rollback()
	rules, err := dependencyRulesTx(ctx, tx)
	if err != nil {
		return Readiness{}, err
	}
	node, err := evaluateReadiness(ctx, tx, rules, key, make(map[ServiceKey]*readinessNode), nil)
	if err != nil {
		return Readiness{}, err
	}
	probes, err := importProbesTx(ctx, tx, key)
	if err != nil {
		return Readiness{}, err
	}
	if err := tx.Commit(); err != nil {
		return Readiness{}, fmt.Errorf("finish readiness snapshot: %w", err)
	}
	result := Readiness{
		Key:          key,
		Ready:        node.ready,
		Blocked:      !node.ready,
		Reason:       node.reason,
		Imported:     node.imported,
		ProbeHealthy: node.probeHealthy,
		Dependencies: node.dependencies,
		Chain:        node.chain,
		Probes:       probes,
		CheckedAt:    now,
	}
	if len(node.chain) > 0 {
		unavailable := node.chain[len(node.chain)-1]
		result.Unavailable = &unavailable
	}
	return result, nil
}

// ServiceReady is a convenience wrapper around Readiness.
func (s *Store) ServiceReady(ctx context.Context, key ServiceKey) (bool, error) {
	result, err := s.Readiness(ctx, key)
	if err != nil {
		return false, err
	}
	return result.Ready, nil
}

// ListReadiness evaluates every projected import plus every key that has a
// configured rule, so a rule prepared before its import exists is still
// visible.
func (s *Store) ListReadiness(ctx context.Context) ([]Readiness, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, fmt.Errorf("begin readiness snapshot: %w", err)
	}
	defer tx.Rollback()
	rules, err := dependencyRulesTx(ctx, tx)
	if err != nil {
		return nil, err
	}
	keys, err := readinessKeysTx(ctx, tx, rules)
	if err != nil {
		return nil, err
	}
	memo := make(map[ServiceKey]*readinessNode)
	results := make([]Readiness, 0, len(keys))
	for _, key := range keys {
		node, err := evaluateReadiness(ctx, tx, rules, key, memo, nil)
		if err != nil {
			return nil, err
		}
		results = append(results, Readiness{
			Key: key, Ready: node.ready, Blocked: !node.ready, Reason: node.reason,
			Imported: node.imported, ProbeHealthy: node.probeHealthy, Dependencies: node.dependencies,
			Chain: node.chain, CheckedAt: now,
		})
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("finish readiness snapshot: %w", err)
	}
	return results, nil
}

func readinessKeysTx(ctx context.Context, tx *sql.Tx, rules map[ServiceKey][]ServiceKey) ([]ServiceKey, error) {
	seen := make(map[ServiceKey]struct{})
	rows, err := tx.QueryContext(ctx, `SELECT namespace,name FROM imports`)
	if err != nil {
		return nil, fmt.Errorf("list readiness imports: %w", err)
	}
	for rows.Next() {
		var key ServiceKey
		if err := rows.Scan(&key.Namespace, &key.Name); err != nil {
			rows.Close()
			return nil, err
		}
		seen[key] = struct{}{}
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for key := range rules {
		seen[key] = struct{}{}
	}
	keys := make([]ServiceKey, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Namespace == keys[j].Namespace {
			return keys[i].Name < keys[j].Name
		}
		return keys[i].Namespace < keys[j].Namespace
	})
	return keys, nil
}

func evaluateReadiness(ctx context.Context, tx *sql.Tx, rules map[ServiceKey][]ServiceKey, key ServiceKey,
	memo map[ServiceKey]*readinessNode, stack []ServiceKey) (*readinessNode, error) {
	if node, ok := memo[key]; ok {
		return node, nil
	}
	for index, item := range stack {
		if item == key {
			// Defensive: persisted rules cannot contain a cycle, but never loop
			// if a future writer introduces one.
			chain := append(append([]ServiceKey(nil), stack[index:]...), key)
			return &readinessNode{reason: "dependency cycle: " + formatKeyChain(chain), chain: chain}, nil
		}
	}
	node := &readinessNode{dependencies: rules[key]}
	if node.dependencies == nil {
		node.dependencies = []ServiceKey{}
	}
	imported, probeHealthy, reason, err := ownAvailabilityTx(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	node.imported = imported
	node.probeHealthy = probeHealthy
	if !imported || !probeHealthy {
		node.reason = reason
		node.chain = []ServiceKey{key}
		memo[key] = node
		return node, nil
	}
	stack = append(stack, key)
	for _, dependency := range node.dependencies {
		child, err := evaluateReadiness(ctx, tx, rules, dependency, memo, stack)
		if err != nil {
			return nil, err
		}
		if !child.ready {
			node.reason = fmt.Sprintf("dependency %s is not available: %s", dependency.String(), child.reason)
			node.chain = append([]ServiceKey{key}, child.chain...)
			memo[key] = node
			return node, nil
		}
	}
	node.ready = true
	if len(node.dependencies) == 0 {
		node.reason = "probe passed"
	} else {
		node.reason = "probe passed and all dependencies are available"
	}
	memo[key] = node
	return node, nil
}

func ownAvailabilityTx(ctx context.Context, tx *sql.Tx, key ServiceKey) (imported, probeHealthy bool, reason string, err error) {
	var importID, portsJSON string
	err = tx.QueryRowContext(ctx, `SELECT id,ports_json FROM imports WHERE namespace=? AND name=?`, key.Namespace, key.Name).
		Scan(&importID, &portsJSON)
	if errors.Is(err, sql.ErrNoRows) {
		return false, false, "import is not projected", nil
	}
	if err != nil {
		return false, false, "", fmt.Errorf("read readiness import: %w", err)
	}
	imported = true
	var ports []PortContract
	if err := unmarshalJSON(portsJSON, &ports); err != nil {
		return false, false, "", err
	}
	if len(ports) == 0 {
		return true, false, "import has no port contract", nil
	}
	rows, err := tx.QueryContext(ctx, `SELECT uid,instance_generation FROM import_endpoints WHERE import_id=? ORDER BY uid`, importID)
	if err != nil {
		return false, false, "", fmt.Errorf("read readiness endpoints: %w", err)
	}
	type endpointRef struct {
		uid        string
		generation int64
	}
	var endpoints []endpointRef
	for rows.Next() {
		var endpoint endpointRef
		if err := rows.Scan(&endpoint.uid, &endpoint.generation); err != nil {
			rows.Close()
			return false, false, "", err
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Close(); err != nil {
		return false, false, "", err
	}
	if err := rows.Err(); err != nil {
		return false, false, "", err
	}
	if len(endpoints) == 0 {
		return true, false, "import has no endpoint instances", nil
	}
	for _, endpoint := range endpoints {
		result, err := latestImportProbeTx(ctx, tx, importID, endpoint.uid, endpoint.generation)
		if err != nil {
			return false, false, "", err
		}
		if result == nil {
			return true, false, fmt.Sprintf("endpoint %s has no probe", endpoint.uid), nil
		}
		if !result.Healthy {
			return true, false, fmt.Sprintf("endpoint %s probe failed", endpoint.uid), nil
		}
	}
	return true, true, "", nil
}

// latestImportProbeTx returns the most recent probe verdict that currently owns
// an endpoint of the import. Probes bound to a superseded epoch or a withdrawn
// source are not joined and therefore cannot certify a different incarnation.
func latestImportProbeTx(ctx context.Context, tx *sql.Tx, importID, endpointUID string, generation int64) (*ProbeResult, error) {
	rows, err := tx.QueryContext(ctx, `SELECT p.result_json FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
			AND es.export_epoch=p.export_epoch AND es.endpoint_uid=p.endpoint_uid
		WHERE es.import_id=? AND p.endpoint_uid=? AND p.instance_generation=?`, importID, endpointUID, generation)
	if err != nil {
		return nil, fmt.Errorf("read readiness probe: %w", err)
	}
	defer rows.Close()
	var latest *ProbeResult
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, err
		}
		var result ProbeResult
		if err := unmarshalJSON(encoded, &result); err != nil {
			return nil, err
		}
		if latest == nil || result.CheckedAt.After(latest.CheckedAt) ||
			(result.CheckedAt.Equal(latest.CheckedAt) && result.Healthy && !latest.Healthy) {
			copied := result
			latest = &copied
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return latest, nil
}

// importProbesTx returns the raw stored verdicts for the endpoints that the
// import currently owns. They are the operator-visible probe results and are
// independent of the readiness decision.
func importProbesTx(ctx context.Context, tx *sql.Tx, key ServiceKey) ([]ProbeResult, error) {
	var importID string
	err := tx.QueryRowContext(ctx, `SELECT id FROM imports WHERE namespace=? AND name=?`, key.Namespace, key.Name).Scan(&importID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read import for probes: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.result_json FROM probes p
		JOIN endpoint_sources es ON es.source_cluster=p.source_cluster AND es.service_uid=p.service_uid
			AND es.export_epoch=p.export_epoch AND es.endpoint_uid=p.endpoint_uid
		WHERE es.import_id=? AND p.instance_generation=(
			SELECT ie.instance_generation FROM import_endpoints ie WHERE ie.import_id=es.import_id AND ie.uid=es.endpoint_uid
		)`, importID)
	if err != nil {
		return nil, fmt.Errorf("read import probes: %w", err)
	}
	defer rows.Close()
	seen := make(map[string]struct{})
	results := make([]ProbeResult, 0)
	for rows.Next() {
		var encoded string
		if err := rows.Scan(&encoded); err != nil {
			return nil, err
		}
		var result ProbeResult
		if err := unmarshalJSON(encoded, &result); err != nil {
			return nil, err
		}
		if _, ok := seen[result.Key.String()]; ok {
			continue
		}
		seen[result.Key.String()] = struct{}{}
		results = append(results, result)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(results, func(i, j int) bool { return results[i].Key.String() < results[j].Key.String() })
	return results, nil
}

// ImportProbes returns the raw stored probe results that currently back the
// import. Missing targets are omitted; readiness interprets those separately.
func (s *Store) ImportProbes(ctx context.Context, key ServiceKey) ([]ProbeResult, error) {
	if err := s.ensureOpen(); err != nil {
		return nil, err
	}
	if err := key.Validate(); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	results, err := importProbesTx(ctx, tx, key)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return results, nil
}
