# Source-to-Bronze lifecycle

Bronze appends source facts and keeps the fidelity of the chosen read. The
[managed reader contract](SOURCE_TO_BRONZE_PIPELINE.md#managed-batch-readers) owns the
actual configuration names and options.

| Batch selection | What Bronze receives |
|---|---|
| `FULL` | Rows selected from the source snapshot. Each invocation appends another batch. |
| `INCREMENTAL` with `TIMESTAMP` | Rows whose source timestamp falls in the pinned interval. A configured lookback can reread previously published rows. Source rows with a retained soft-delete marker can be captured as ordinary rows. A hard-deleted row is no longer visible to timestamp polling. |
| `INCREMENTAL` with `LSN` | Captured change images in the pinned LSN interval, including physical deletes. The source's capture settings and retention determine the history available to Bronze. |
| `INCREMENTAL` with `NUMERIC` or `COMPOSITE` | Rows within the key range. A row that becomes visible behind the committed key can be missed. |
| `INCREMENTAL` with `TOKEN` | Facts delivered by a completed provider batch, including deletion markers only when supplied by the provider. |
| `INCREMENTAL` with `VERSION` | Changes exposed for the selected source versions. Preserve the source operation and version when supplied. |

A read plan identifies what one invocation selected. The checkpoint records the last committed
position for an incremental configuration. See the [control-plane commit rules](SOURCE_TO_BRONZE_CONTROL_PLANE.md#cursor-and-delivery-invariants)
for evidence and rerun behavior.

See the [implementation inventory](../USAGE_MODEL.md#implemented-batch-workflow)
for available readers and adapter requirements.
