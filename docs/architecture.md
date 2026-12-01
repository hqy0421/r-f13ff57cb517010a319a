# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

The service UID and cluster identity are carried end to end. Discovery stores them on the service, the exporter stamps them on every epoch, the outbox and inbox round-trip them, and the consumer projects them into `source_name_claims`, the decision, `endpoint_sources`, the import summary and the probe key. At no point is an owning service inferred from a display name.

## Name reuse and reincarnation

A source cluster publishes one active service per display name. When the consumer applies an export whose `(cluster_id, service_uid)` differs from the UID that currently claims `(source_cluster, namespace, name)`, the new UID supersedes the incumbent:

- the previous UID is tombstoned in `source_name_supersessions`;
- `source_name_claims` moves to the new UID with the applied sequence that claimed it;
- the new service's export history is its own, so its first export is epoch 1.

A recreated service therefore starts a fresh generation rather than continuing the old one. A late record from a superseded UID never reclaims the name, regardless of its numerical epoch or arrival sequence: the tombstone makes the claim monotonic. A withdrawal of the current claimant removes that source from the decision and the import; a later recreation claims the name again as a new incarnation.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their full source references `(cluster_id, service_uid, epoch)` remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

The decision records the canonical contract digest. It is a SHA-256 over the sorted port contract and nothing else, so two consumers projecting the same export report an identical digest regardless of peer priority order, arrival order or process instance. The digest is persisted with the import as `contract_digest` and recomputed on migration.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records the source cluster, service UID and export epoch that keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result. An endpoint reference that points at a superseded incarnation rather than the current claimant is stale and is reported by the audit.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. Version 4 adds the source-identity columns that make name reuse safe (`source_refs_json` and `contract_digest` on imports, plus `source_name_claims` and `source_name_supersessions`), backfills one claim per existing name from the most recent received export, and derives each import's contract digest from its stored port contract. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
