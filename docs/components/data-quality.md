# Data quality

## Purpose

Data-quality evaluators assess one Spark DataFrame before a layer publishes or mutates its target.
They return only Spark DataFrames and bounded evidence; they never collect business rows to Python
or make a publication decision themselves. Source-to-Bronze uses this contract today; it can
also serve future Silver processing.

## Contracts

The `quality` package owns its frozen rule, severity, action, status, violation, and result
contracts. Producer and future consumer plans compose those same types; they are not producer
contracts and are not re-exported from the common `contracts` package.

The package publishes `SUPPORTED_QUALITY_RULE_REFS` for discovery. The default
`QualityEvaluatorResolver` supports `not_null@1` and translates its frozen rules into the executable
evaluator. A new released quality rule is added here, not to a global registry.

`DataQualityEvaluator` is the extension point for complex source- or domain-specific checks. Its
`evaluate(dataframe, run_id=...)` method returns `QualityEvaluation`:

- `valid_dataframe`: rows eligible for the next layer operation;
- `quarantine_dataframe`: failed rows retained for a separately configured quarantine sink; and
- `result`: `QualityRunResult`, including bounded per-rule outcomes and aggregate evaluated,
  accepted, and quarantined row counts.

`SparkSqlDataQualityEvaluator` is the standard implementation for rules that can be expressed as
Spark SQL predicates. Each `SparkSqlQualityRule` identifies a rule, a predicate that must evaluate
to `true`, a `QualityFailureAction`, and a severity:

| Action | Valid dataframe | Run status |
|---|---|---|
| `REPORT` | retains failed rows | warning when rows fail |
| `QUARANTINE` | removes failed rows | warning when rows fail |
| `FAIL` | removes failed rows | fails |

`FAIL` requires `CRITICAL` severity and produces a failed table delivery. Null predicate results are
failures. A caller must not publish a failed evaluation. Quarantine remains part of the reusable
layer-neutral contract for a future consumer with an explicit sink, but the current Bronze plan
contract permits only `REPORT` and `FAIL`; the producer also rejects any custom evaluator that
returns quarantined rows.

## Custom evaluation

Subclass `DataQualityEvaluator` when a rule needs joins, reference data, schema-aware checks, or a
source-specific Spark algorithm. Extend or replace `QualityEvaluatorResolver` to advertise its
stable reference in released code. Implementations perform transformations and aggregates in
Spark/Delta, then return a `QualityEvaluation` with bounded `QualityRunResult` evidence.
