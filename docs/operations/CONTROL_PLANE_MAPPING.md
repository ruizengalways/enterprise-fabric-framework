# Company control-plane mapping

Use this guide when a company already owns metadata, operations or audit tables and needs to
adapt them to the framework. A fresh database should use the
[canonical control-plane dictionary and clean-install DDL](../architecture/CONTROL_PLANE.md#clean-database-setup).
This guide owns physical layout adaptation and examples; the standard fields, values and runtime
invariants remain defined once in that canonical document.

## Python deployment module

Keep company SQL statements and mapping constants at the top of a company-owned Python module,
and put overrides in a subclass in the same module. Check it into the company/domain repository
and deploy it alongside the framework. A separate YAML/JSON file or a Lakehouse file copy is not
required. Replacing this company module selects a new physical layout without modifying the
shared framework's schema or business-data components.

The manager separates configuration loading from execution preparation. `load_configurations`
reads enabled configuration rows
through `load_execution_group_configuration` or `load_configuration_by_ids`, allocates one fresh `pipeline_run_id` for the explicit
Run, and returns a `PreparedExecutionGroup` whose table children are keyed by pipeline/configuration.
It does not allocate per-table run IDs, delivery IDs, transaction sequences, or load cursor state
during preparation. A deployment may replace that read/projection for its own
metadata layout. There is no generic mapping-dictionary interpreter or one-click memory mode. A
Python dictionary only affects behavior when company code explicitly reads it; declaring one alone
changes nothing. Capture selections and source positions are separate from manager storage mapping.
The built-in capture methods use typed configuration and the current cursor; readers obtain
connector-specific source versions. See [capture policies](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#capture-policies-and-readers).

## Existing extension points

Choose the smallest extension that fits the deployment:

| Extension | Use |
|---|---|
| Supply `BronzeSqlStatements` to `SqlBronzeControlPlaneManager` | Different schemas, tables, procedures, or column names with the same bounded payload/result shapes |
| Subclass `SqlBronzeControlPlaneManager` and override selected public methods | Different payload/result mappings or custom persistence behavior |
| Subclass `BronzeControlPlaneManager` | A completely different storage implementation without SQL dependencies |

Manager inheritance is linear and phase-owned:
`ControlPlaneManager -> BronzeControlPlaneManager -> SqlBronzeControlPlaneManager`. There is no
`SqlControlPlaneManager` API or SQL-manager branch for future phases. `SqlBronzeControlPlaneManager`
composes a standalone `SqlExecutor`; it has no manager-level forwarding copies of executor methods.
Its connection factory opens a fresh DB-API connection per operation. Queries close resources;
transactional commands commit on success and roll back on failure, and each `write_list` result is
atomic on one connection. The connection factory must support concurrent calls because lease
renewal may run on a background thread.

The default executor binds named values to qmark parameters. To adapt another DB-API paramstyle,
subclass `SqlExecutor` and inject it with `sql_executor_factory`:

```python
from enterprise_fabric_framework.control_plane import SqlBronzeControlPlaneManager, SqlExecutor
from company_db.sql import bind_named_parameters

class CompanySqlExecutor(SqlExecutor):
    def _bind_parameters(self, statement, parameters):
        return bind_named_parameters(statement, parameters)

manager = SqlBronzeControlPlaneManager(
    database.connect,
    sql_executor_factory=CompanySqlExecutor,
)
```

The company binder must recognize placeholders without rewriting question marks in SQL literals,
quoted identifiers, or comments.

This replaces the former `SqlControlPlaneManager` inheritance and manager-level `_fetch_*`/
`_execute_*` hooks. SQL companies should subclass `SqlBronzeControlPlaneManager`; non-SQL
implementations should subclass `BronzeControlPlaneManager`. Parameter-style overrides move to
`SqlExecutor`, while statement profiles, `write_list`, and selected lifecycle/result methods remain
the SQL adapter's extension points. The runtime API is `run(prepared_execution, worker_id=...)`;
the prepared execution supplies run/configuration identity and does not carry attempt state.

`FabricSqlDatabase` supplies a connection factory via `.connect` using `mssql-python` and the
deployment's Entra connection string. It owns physical connection creation and health checks. SQL,
row mapping, and persistence decisions remain in the manager; low-level binding, execution, and
transaction behavior belong to the composed executor. Source credentials and physical source
bindings never enter prepared execution context.

The bundled `default_bronze_sql()` profile uses direct, parameterized SQL against the framework
tables. A team can replace individual statements without changing runtime code:

```python
from dataclasses import replace

from enterprise_fabric_framework.control_plane import (
    SqlBronzeControlPlaneManager,
    default_bronze_sql,
)

statements = replace(
    default_bronze_sql(schema="company_ops"),
    load_execution_group_configuration=(
        "SELECT ... FROM company_config.deliveries "
        "WHERE execution_group_id = :execution_group_id AND enabled = 1"
    ),
    load_configuration_by_ids=(
        "SELECT ... FROM company_config.deliveries WHERE enabled = 1 "
        "AND config_id IN (SELECT value FROM OPENJSON(:config_ids_json))"
    ),
    record_schema_result=(
        "INSERT INTO company_audit.schema_evidence (payload) VALUES (:payload_json)"
    ),
    record_quality_result=(
        "INSERT INTO company_audit.quality_evidence (payload) VALUES (:payload_json)"
    ),
    record_reconciliation_result=(
        "INSERT INTO company_audit.recon_evidence (payload) VALUES (:payload_json)"
    ),
)
manager = SqlBronzeControlPlaneManager(database.connect, statements=statements)
```

Here `database.connect` is the company's connection factory. For a different mapping, inherit the
SQL implementation and override just the write list that differs:

```python
from enterprise_fabric_framework.control_plane import SqlCommand

class CompanyManager(SqlBronzeControlPlaneManager):
    def write_list(self, operation, data):
        if operation == "record_schema_result":
            return (SqlCommand(
                "INSERT INTO company_audit.schema_evidence (payload) VALUES (:payload_json)",
                data,
            ),)
        return super().write_list(operation, data)

manager = CompanyManager(database.connect, statements=statements)
```

Pass `execution_coordinator=manager` and `result_handler=manager.result_handler` to the group runner.
For the example launcher, select it in `build_control_manager`; `main()` passes explicit control
options and uses the manager for
configuration loading, preparation and runner construction. Data components are assembled separately
in `build_dependencies(spark, environment)`. See
[launcher composition](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#public-example).
Override `write_list` to add or replace
transactional table writes, and override `handle_run_result` for a different persistence/logging
policy. Override the `result_handler` property to select a separate per-table result handler; see
[launcher composition](../architecture/SOURCE_TO_BRONZE_PIPELINE.md#public-example).
Override `load_configurations` for company parameter loading and normalization.
Override `prepare_execution` for allocation/audit layout changes; it receives explicit parameters
and must not reload them. Retries reuse the returned prepared context and persisted
source boundary only while its captured cursor version matches the cursor loaded under lease. Each
physical writer invocation is an ordinary append; repeating it may append duplicates. A new
invocation reads current metadata and receives a fresh pipeline ID shared by all selected tables. A procedure-free
Lakehouse deployment must implement the runtime coordinator/result-handler duties. Component
implementations require no changes.

The SQL adapter uses semantic result aliases, not physical column names: configuration reads return
the fields of `_ExecutionConfigurationRow`; allocation confirms each
`source_to_bronze_config_id`; cursor reads return `cursor_schema_ref`, `cursor_payload_json`,
and `row_version`; boundary resolution returns `source_boundary_json` and
`source_boundary_cursor_row_version`; claims return `claim_status` and the fields of `Lease`. Custom reads can
alias company columns to these names. Group preparation queries receive `:execution_group_id` and optional `:config_ids_json`;
ID-only queries receive `:config_ids_json` and require no group lookup. Allocation receives
`:payload_json` with a nullable `execution_group_id`; other default operations receive canonical `:payload_json`. SQL comes
from trusted deployment code, never from metadata-selected Python paths.
Teams own installation of their schemas and tables and must preserve the
[canonical invariants](../architecture/CONTROL_PLANE.md#cursor-delivery-and-lease-invariants).
For a company with no group table, map both `load_configuration_by_ids` and
`allocate_execution_group` to its own layout, allowing a null group identity. The manager never
reads environment settings. Changing a statement profile does not deploy or rename database objects.

The packaged SQL scripts define a clean-install schema only. Existing unreleased development
database schemas are unsupported and have no migration path in this package. Install the current
schema in a fresh database by applying `001_source_to_bronze.sql` followed by
`002_bronze_schema_evidence.sql`.

The adapter validates these result projections with Pydantic row models at the SQL boundary.
Additional company columns are ignored. Required text columns reject null or blank values after
conversion to text and whitespace trimming. Lease fencing tokens must be positive integers;
integer text or bytes are accepted, while booleans and floats are rejected. Invalid fields in a
row are reported together before that row is used by the runtime. Configuration is normalized into
the prepared execution contracts; persisted plan JSON is not a runtime input.

`BronzeControlPlaneManager` is the storage-independent Bronze lifecycle base;
`SqlBronzeControlPlaneManager` is its bundled SQL implementation. The earlier port name was
`BronzeControlPlanePort`.

## Keep column and value mappings in Python

This is an example company-owned normalization helper, not a new framework API. It maps a
configuration-row projection; the manager projection must also provide schema, rules, configured
reader names and the identity fields needed for a `ProducerExecutionSpec`. Cursor state is read later,
after lease acquisition. Capture configuration includes `capture_method_ref`, `watermark_initial_value`, and
`watermark_lookback_seconds`.
Capture policies calculate selections; readers obtain connector-specific source metadata.

```python
CONFIG_MAPPING = {
    "table": "ops.IngestionConfig",
    "fields": {
        "source_to_bronze_config_id": "ConfigId",
        "execution_group_id": "GroupCode",
        "source_object_ref": "SourceTable",
        "source_reader_name": "ReaderName",
        "bronze_relation_ref": "TargetTable",
        "capture_mode": "LoadType",
        "capture_method_ref": "CaptureMethodRef",
    },
    "value_maps": {
        "capture_mode": {"F": "FULL", "I": "WATERMARK"},
    },
}


def normalize_company_config(row):
    values = {
        standard: row[physical]
        for standard, physical in CONFIG_MAPPING["fields"].items()
    }
    for field, allowed in CONFIG_MAPPING["value_maps"].items():
        values[field] = allowed[values[field]]
    values["source_to_bronze_config_id"] = str(values["source_to_bronze_config_id"])
    return values
```

Missing columns and unknown encoded values intentionally fail instead of silently choosing a
different capture mode. Map a company's `I` to WATERMARK only when that is its actual meaning;
it must not represent CDC. The helper handles a bounded configuration row, never business data.
Company queries may join policy/rule tables in trusted deployment code; the manager remains the
only control-plane I/O boundary. A query alias can perform a simple name mapping directly.

Configuration normalization runs during `load_configurations`. It intentionally reads current enabled
metadata for every new Run; within a retry, keep using the returned context. Credentials continue to
are supplied only to configured reader instances in deployment code.

## Writing company results

Read and write mappings are separate operations. For example, a company may project
`pipeline_run_id` to `RunId`, `source_to_bronze_config_id` to `ConfigId`, `worker_id` to `AttemptId`,
`status` to `RunStatus`, and `manifest.published_rows` to `RowsWritten`. A projection does not supply transaction or retry semantics. Keep multi-table
result/audit writes inside a transaction, preserve identity-based evidence replay checks, and
implement cursor/lease operations according to the canonical contracts. Optional commit metadata
is an audit association, not an append-deduplication mechanism. Use `write_list` for company-specific
transactional statements or override the corresponding manager method when a statement replacement
is insufficient.

An organization can adapt only its configuration source while retaining the framework's default
runtime tables. Adopting existing company runtime tables requires implementing every manager
operation, including preparation, group selection, evidence, leases, source-boundary persistence and
cursors; matching column names alone is insufficient.

## Verification

Exercise the company manager through the public ProducerRuntime and group-runner path. Verify
configuration normalization, fresh logical identities, retry reuse of one prepared context,
boundary replay against the same cursor version, stale-boundary rejection, identical/conflicting
evidence replay, claim conflicts and stale fencing, cursor compare-and-swap using the lease-time
version, ordinary duplicate append behavior, and per-table failure isolation.
Run the relevant [Fabric UAT](FABRIC_UAT.md) checks against the deployed company procedures.
Changing a Python statement profile neither creates company tables nor installs procedures.

## Explicit manager data boundary

The outer runner calls `load_source_cursor`, `resolve_source_boundary` and
`build_commit_metadata` separately. Team overrides return standard `SourceCursor`, `SourceBoundary`
and optional string values. Runtime receives those values explicitly; it never receives the
company manager or SQL connection. Override individual manager methods for semantic changes, or
map SQL projections for layout-only changes. Runtime also returns evidence to the runner rather
than calling the result handler itself.

SQL cursor read and advancement payloads include boolean `cursor_lease_enabled`. Default SQL
requires held leases when true, validates any supplied lease identities, and always uses cursor
version CAS for advancement. Company mappings must preserve these protections or implement their
own explicit lease policy. See the canonical lifecycle in Source-to-Bronze pipeline.

## Inline parameter preparation

The example supports `CONFIG_SOURCE=inline` with a Python development profile or optional
`INLINE_CONFIGURATIONS` JSON/dict. The SQL adapter accepts unregistered IDs without creating
metadata rows. Its allocation payload includes `config_source` and full per-table `execution_spec`
objects; the default schema stores these as parent origin and `execution_spec_json` audit fields.
Company mappings must persist inline parameters and allow unregistered execution identities if
inline operation is supported. Existing deployments with mandatory execution-to-metadata FKs must
adapt that layout rather than silently registering development parameters in production metadata.
Configuration-table eligibility checks apply only to control-table mode. Cursor state, leases and
result persistence remain independent of the configuration source.
