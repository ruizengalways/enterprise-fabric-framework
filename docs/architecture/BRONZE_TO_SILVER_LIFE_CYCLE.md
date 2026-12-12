# Bronze-to-Silver lifecycle

**Status: Future design and implementation.**

This page records design considerations for a future Silver processor. The current development
prototype only prepares consumer configurations and checks optional upstream dependencies.
See [Silver preparation](BRONZE_TO_SILVER_CONTROL_PLANE.md#preparation-prototype).

## Consumer and input contracts

- Allow independently versioned Silver consumers to use the same append-only Bronze relation.
  Give each its own target, bounded input selection, and progress. Bronze remains responsible
  for retaining source facts.
- Define the consumer's grain, entity key, event identity, and ordering. For timestamps with
  ties, agree on a stable tie-breaker or an explicit conflict policy.
- Define delete behavior using the evidence the producer actually captured. Examples include
  a CDC delete, tombstone, retained soft-delete marker, or a comparison of complete snapshots.
  Preserve the fidelity limits of timestamp polling and net-change feeds.
- For late SCD2 events, evaluate rejection and rebuild or a bounded correction window. Define
  what evidence is sufficient to correct history and how to prove intervals remain valid.
- Define retention and replay for each Silver contract. The proposed schema policy is strict,
  with a new contract version and target for each schema change.

## Load strategies to design

| Consumer need | Candidate approach | Evidence to define |
|---|---|---|
| Immutable events | APPEND | Stable event identity and conflict policy |
| Current entity state | UPSERT or SCD1 | Entity key, winner ordering, and delete behavior |
| Point-in-time history | SCD2 | Effective ordering and validation of current rows and interval overlap |
| Complete relation refresh | REPLACE | Complete validated candidate and a proven target cutover |
| Changes between snapshots | Snapshot comparison | Two complete, comparable selections |
| Current state derived from history | Current projection | An ordered history at a fixed boundary |

## Publication and migration

A future REPLACE design should validate a run-scoped candidate before publishing it to the
stable relation. The validation and cutover need Spark/Delta and deployment acceptance tests,
including failure before and during publication.

For a breaking contract change, plan an independent Silver version with its own target and
progress. Where the existing Bronze facts remain valid, both consumers can read the same
Bronze relation. When the correction requires different Bronze facts, plan a new producer
configuration and target. Define comparison, consumer acceptance, and retirement before cutover.
