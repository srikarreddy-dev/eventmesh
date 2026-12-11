# eventmesh — product guide and edition specification

**Status: public engineering preview.** Reliable event ingestion and integration diagnostics. Intended audience: Integration engineers validating PostgreSQL-backed delivery and replay semantics. No paid edition is currently available. Community and merged preview features are implemented; the remaining edition rows are requirements, not shipped functionality.

## Get started

Java 17+; PostgreSQL for HTTP and destination workflows; follow [deployment](deployment.md) and [demo](demo.md).

### First workflow

Publish a synthetic event using the authenticated API. Send `GET /v1/events/{id}/replay-preview` with the existing authenticated tenant context. Inspect `webhookTargets` and `kafkaTargets`; 404 hides other-tenant or missing sources. A preview performs no replay. Use the existing replay endpoint only when intentionally publishing a new event identity.

### Verification and troubleshooting

- Reproduce the repository's README test commands on your checked-out revision.
- Historical CI for the merged foundation: [workflow 48638791255](https://github.com/srikarreddy-dev/eventmesh/actions/runs/48638791255). This is evidence for that revision, not a warranty of future builds.
- Start with synthetic inputs, keep credentials out of source and issue reports, and retain the revision, configuration and sanitized error output when filing a bug.
- If analysis fails or output is incomplete, do not treat an absent finding as proof of safety.

Reference material: [Replay preview](replay-preview.md), [replay semantics](kafka-replay.md), [architecture](architecture.md).

## Edition boundaries and acceptance criteria

| Edition | Scope | Status and required evidence |
|---|---|---|
| Community | Existing documented core | Available from repository; follow current version and limitations |
| Pro | Tenant-qualified replay preview and delivery status totals; bounded delivery history and controlled replay planning | First capability available as public preview; remaining work requires documented interface, positive/negative regression tests, clean-install verification and versioned export |
| Team | Scoped operator roles, shared runbooks and approval records | Planned; demonstrate two authorized users, denied cross-scope access, configuration versioning and conflict behavior |
| Enterprise | External identity provider, durable audit and verified recovery/retention controls | Planned; threat model, least privilege, retention/recovery tests, independent review and support terms required |
| Commercial/OEM | Separately negotiated support, integration or future proprietary add-ons | Not offered; ownership, dependency review and written agreement required |

## Operational and security limits

At-least-once external effects; no exactly-once claim or guarantee that preview counts remain unchanged. Use trusted local inputs and follow the repository's security boundaries. No service-level agreement, hosted operation, compliance certification or production readiness is promised.

## Licensing and distribution

The existing MIT license continues to apply to the public code and its existing grants. Do not move already-published features behind an exclusive proprietary grant or imply that a paid key is needed to exercise MIT rights. A future paid offer may sell support, managed services, or separately developed proprietary add-ons after ownership and dependency review. No new license, price, entitlement service, checkout or billing system is authorized by this guide. Keep license verification and legal terms separate from runtime configuration.

## Release checklist

- [ ] Complete remaining Pro scope and end-to-end acceptance tests.
- [ ] Complete Team and Enterprise controls; verify isolation and audit claims.
- [ ] Record ownership and third-party notices; obtain maintainer approval of any commercial terms.
- [ ] Publish versioned package, reproducible setup, migration/rollback notes and support/security contact process.
- [ ] Independently review release; do not market unfinished features as available.

## Delivery summary preview

Use authenticated `GET /v1/events/{id}/delivery-summary` to retrieve counts by destination channel and delivery status for existing deliveries belonging to the same tenant. An event with no deliveries returns an empty counts array; a missing or other-tenant event returns 404. The query is read-only with a five-second statement timeout and returns no payload, destination address or secret. Counts are a snapshot, not a reservation or confirmation of an external delivery.

## Versioned review policy (local collaboration preview)

Call the Java service `reviewReplay(tenant, eventId, new ReplayPolicy(1, "ops", 2, 0, 1, true))` from a trusted operator context. The typed profile carries schema, ID, revision, maximum webhook and Kafka fan-out and a require-destination flag. Review uses the existing tenant-qualified read-only preview and returns stable findings. It does not authorize replay, enforce limits on the replay endpoint, or reserve destinations. Keep the reviewed profile in source control; HTTP policy distribution is not implemented.

## Audit evidence preview

Call `replayEvidence(tenant, eventId, policy)` in a trusted service context. SHA-256 binds tenant, event identity/type, counts, policy and advisory decision. No event publication, reservation or payload access. It is not an authenticated operator record or proof of external effects. Length-prefixed UTF-8 fields are hashed; retain the digest independently. Not signed or immutable logging.

## Release source inventory

Run `python3 tools/release_inventory.py > /tmp/source-inventory.json` from a clean repository root and `python3 tools/release_inventory.py --verify /tmp/source-inventory.json` against the same revision. CI tests the inventory tool and archives a bounded, deterministic manifest of tracked regular files, Git blob IDs and SHA-256 hashes of checkout bytes. Dirty tracked files and unsupported file types fail closed; untracked files are intentionally excluded. This requires a trusted checkout with no concurrent writer, and line-ending conversion can change hashes. It is a source inventory, not a dependency SBOM, signed provenance, reproducible binary build or security certification. Retain the manifest independently.

## Tenant-scoped replay history

Authenticated `GET /v1/events/{id}/replay-history?limit=20` returns recent replay request IDs, replay event IDs and timestamps for the caller's tenant, ordered newest first with a stable ID tie-breaker. Limits are 1–100; a truncated flag indicates additional records. Existing events with no replays return an empty list; missing/foreign events return 404. No payloads, idempotency keys or destination secrets are returned. This is read-only operational history, not signed or immutable audit storage or a complete export API.
