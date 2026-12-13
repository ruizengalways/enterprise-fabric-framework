"""Compatibility imports for the PostgreSQL single-activity template."""
from examples.source_to_bronze.postgresql_single_activity.ingest_postgresql_to_bronze import (
    bronze_features, ingest_postgresql, main,
)

__all__ = ["bronze_features", "ingest_postgresql", "main"]

if __name__ == "__main__" and "__file__" in globals():
    raise SystemExit("Launch PostgreSQL with python -m examples.run_postgresql_pipeline")
