from __future__ import annotations

import pytest

from enterprise_fabric_framework.producer.readers import JdbcReader


class _Reader:
    def __init__(self) -> None:
        self.values: dict[str, object] = {}

    def format(self, value: str) -> _Reader:
        self.values["format"] = value
        return self

    def option(self, name: str, value: object) -> _Reader:
        self.values[name] = value
        return self

    def options(self, **values: object) -> _Reader:
        self.values.update(values)
        return self

    def load(self) -> object:
        return object()


class _Spark:
    def __init__(self) -> None:
        self.read = _Reader()


def test_jdbc_connector_owns_only_physical_spark_options() -> None:
    spark = _Spark()
    connector = JdbcReader(
        spark,
        url="jdbc:sqlserver://crm.example:1433;databaseName=crm",
        username="runtime-user",
        password="runtime-password",
        options={"driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver", "fetchsize": "1000"},
    )

    connector.read_full("dbo.customer")

    assert spark.read.values == {
        "format": "jdbc",
        "url": "jdbc:sqlserver://crm.example:1433;databaseName=crm",
        "dbtable": "dbo.customer",
        "driver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
        "fetchsize": "1000",
        "user": "runtime-user",
        "password": "runtime-password",
    }


@pytest.mark.parametrize(
    "table_ref",
    (
        "(SELECT * FROM dbo.customer) source_query",
        "dbo.customer; DROP TABLE dbo.customer",
        "dbo.[customer]",
        "",
    ),
)
def test_jdbc_connector_rejects_executable_or_non_identifier_table_refs(
    table_ref: str,
) -> None:
    connector = JdbcReader(
        _Spark(),
        url="jdbc:sqlserver://crm.example:1433",
        username="runtime-user",
        password="runtime-password",
        options={},
    )

    with pytest.raises(ValueError, match="dotted identifier"):
        connector.read_full(table_ref)


def test_jdbc_connector_rejects_options_that_override_owned_fields() -> None:
    with pytest.raises(ValueError, match="reserved names"):
        JdbcReader(
            _Spark(),
            url="jdbc:sqlserver://crm.example:1433",
            username="runtime-user",
            password="runtime-password",
            options={"dbtable": "(SELECT secret FROM dbo.customer) query"},
        )
