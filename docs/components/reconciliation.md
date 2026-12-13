# Reconciliation

## Purpose

Reconciliation verifies bounded evidence for one input-to-output delivery after the layer-owned
Spark/Delta operation has calculated its aggregates. The current workflow uses it for
Source-to-Bronze.

## Contracts

The `reconciliation` package owns its frozen rule, severity, action, status, evidence, and result
contracts. Producer and future consumer plans compose those same types rather than defining
layer-specific copies.

The package publishes `SUPPORTED_RECONCILIATION_RULE_REFS` for discovery. The default
`ReconciliationEvaluatorResolver` supports `row_count_balance@1`. A new released reconciliation
rule and its reference are added here, not to a global registry.

The Bronze runtime checks the completed manifest against the pipeline run, configuration ID
and target table before invoking a `ReconciliationEvaluator`. It passes the counts by name.

```python
result = evaluator.evaluate(
    run_id=execution.pipeline_run_id,
    input_rows=manifest.selected_rows,
    output_rows=manifest.published_rows,
    rejected_rows=manifest.rejected_rows,
)
```

Each supplied count must be nonnegative. Pass `None` for an unknown input or output count.
The row-count rule treats omitted or null `rejected_rows` as zero.
`CompositeReconciliationEvaluator` passes the same three counts to each
`ReconciliationRule.evaluate` and returns a bounded `ReconciliationResult` containing all
`ReconciliationRuleResult` values.

When migrating a custom evaluator or rule, replace the positional `ReconciliationEvidence`
argument with the three keyword-only counts. Only the evaluator receives `run_id`.
The former `input_ref` and `output_ref` remain available on the manifest as `batch_ref`
and `target_commit_ref`. Plugins that require these references must obtain them separately.

The default resolver composes `RowCountReconciliationRule` inside
`CompositeReconciliationEvaluator` to prove the accounting invariant:

`input rows = output rows + rejected rows`

Missing required counts or an imbalance fail the rule. The default Bronze workflow compares the
source and publication-input counts recorded in the manifest. It does not independently count
rows in the Delta target.

A `COMPLETE` Bronze manifest records a finished append. A blocking reconciliation failure
keeps that manifest for recovery, marks the table execution `FAILED`, and prevents checkpoint
commit. A warning can still permit checkpoint commit.

Each rule declares `CRITICAL` or `WARNING` severity with a `FAIL` or `REPORT` action. `FAIL`
requires `CRITICAL` severity and fails that table delivery. A `WARNING` plus `REPORT` preserves
the bounded failure evidence while allowing the table and later tables in the parent execution
group to continue.

## Custom evaluation

Subclass `ReconciliationEvaluator` for aggregate comparisons that require business semantics, such
as key-level completeness, distributed checksums, financial totals, or target-specific mutation
counts. Extend or replace `ReconciliationEvaluatorResolver` to advertise its stable reference in
released code. Compute aggregates with Spark/Delta, retain detailed evidence externally when
required, and return references and aggregate outcomes only.
