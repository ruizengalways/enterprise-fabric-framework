# Schema management

Schema validation is a layer-neutral boundary. The `schema` package owns `SchemaMode`,
the frozen schema policy and columns, and validation status/result evidence. Producer execution
specs and future consumer plans compose those contracts rather than defining layer-specific copies.
The current Spark implementation compares the DataFrame schema with the columns supplied in the
prepared execution context and
returns bounded evidence; it never updates metadata or audit tables.

`SchemaValidator` is a direct runtime dependency. The current execution spec selects a schema policy,
not a validator implementation, so schema validation needs no implementation reference or resolver.

Bronze supports two modes:

- `STRICT`: name, order, Spark data type, and nullability must exactly match.
- `ADDITIVE_NULLABLE`: all declared columns must remain exactly compatible; new columns are allowed
  only when nullable.

A mismatch fails before DQ and publication. Schema evolution is a manager-preparation/governance action, not a
writer side effect. Silver remains strict: every Silver schema change requires an independent
contract version, target relation, and checkpoint.
