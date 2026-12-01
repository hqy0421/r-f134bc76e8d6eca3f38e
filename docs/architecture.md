# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Dependencies and readiness

Dependency rules are local consumer configuration: a map from an import key to the import keys it requires. They live in their own table keyed by the display key, not by import identity, so a withdrawal never erases a rule and a re-import is judged by the same requirements. A `PUT` replaces a key's whole set atomically and an empty set removes it.

Readiness is derived on every read, never stored. An import is ready when its own probe passed and every dependency is itself ready, recursively. An import with no configured rules is judged only by its own probe, so an unrelated blocked import cannot degrade it. Because the result is recomputed from the import, its probe verdicts and the rules, a re-import plus a fresh probe recovers automatically and a process restart reuses the same rules with no reconciliation step.

A rule set that would make availability depend on itself is rejected as a cycle (including a self reference) and the previous rules remain. Cycle detection runs on the whole graph inside the write transaction, so the rejection is atomic. `/v1/audit` re-checks the persisted graph so an out-of-band edit is reported rather than silently trusted.

When a dependency is unavailable, the readiness result carries a `chain` of import keys from the requesting import to the failing node; its last element is the import whose projection or probe is missing. The raw stored probe verdicts are a separate read (`/v1/imports/{namespace}/{name}/probes`) and are never rewritten by dependency evaluation, so the original instance health stays independently queryable while the import is blocked.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Schema version 4 adds the dependency rule table only; it does not rewrite imports or probes. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
