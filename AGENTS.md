# Repository guidance for coding agents

Read [`docs/README.md`](docs/README.md) before changing architecture or runtime behavior. It lists
the canonical document for every topic and the required reading order.

Rules:

1. Read `docs/USAGE_MODEL.md` before adding a capability and identify the use case it serves.
2. Treat the current architecture documents listed in the index as the specification.
   Pages marked future design and implementation describe deferred work.
3. Record unresolved contract choices only in `docs/decisions/OPEN.md`.
4. Update one canonical source instead of copying the same rule into multiple files.
5. Keep production business-data processing in Spark/Delta. Do not introduce a Python/pandas/list
   business engine or test oracle.
6. Domain-specific Gold logic and Fabric workspace items do not belong in this package.
7. Preserve the public runtime path in tests.

When an open decision is resolved, update its canonical architecture section and remove it from
`OPEN.md`.

## Continuing Source-to-Bronze development

After the required reading above, read the [review and implementation checklist](docs/SOURCE_TO_BRONZE_REVIEW.md)
before changing Source-to-Bronze. Use it to track planned work and verification. The indexed
architecture documents remain the specification for current behavior.

1. Check Git status, local changes, and the relevant code against the checklist. Preserve existing
   work. When asked to continue without a specific task, take the next applicable unchecked item
   in order. Respect optional stages and revisit completed items only if evidence shows a gap.
2. Follow the entry-point readability criteria in section 01 and the type guidance in section 03.
   Keep execution order, failure gates, and evidence writes visible. Keep changes local to the
   component that owns the behavior.
3. Verify the change through the public entry points and update the owning specification if
   behavior changed. Record test results, remaining issues, and the next step in the checklist.
   Check off only verified work and leave outstanding platform checks open.
