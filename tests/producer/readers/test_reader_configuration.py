from unittest.mock import MagicMock

import pytest

from enterprise_fabric_framework.producer.readers import (
    DeltaSharingReader,
    JdbcReader,
    SourceCaptureMode,
    SourceReadPlan,
    SourceReadRequest,
)


@pytest.mark.parametrize("password", ["  runtime-password\t", "   "])
def test_configured_jdbc_reader_preserves_password(password):
    spark = MagicMock()
    spark.read.format.return_value = spark.read
    spark.read.option.return_value = spark.read
    spark.read.options.return_value = spark.read
    reader = JdbcReader(
        spark, url="jdbc:test", username="user", password=password, options={"driver": "sqlserver"}
    )
    result = reader.read(
        SourceReadRequest.for_snapshot(
            SourceReadPlan(source_object="dbo.customer", capture_mode=SourceCaptureMode.FULL),
        )
    )
    assert result.dataframe is spark.read.load.return_value
    spark.read.options.assert_called_once_with(driver="sqlserver", user="user", password=password)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("url", None),
        ("url", " "),
        ("username", 123),
        ("username", ""),
        ("password", None),
        ("password", ""),
        ("password", 123),
        ("options", []),
        ("options", {"fetchsize": 1000}),
        ("options", {"password": "override"}),
    ],
)
def test_invalid_jdbc_parameters_fail_during_construction_without_exposing_secrets(field, value):
    parameters = {"url": "jdbc:test", "username": "user", "password": "do-not-log", field: value}
    with pytest.raises(ValueError) as error:
        JdbcReader(object(), **parameters)
    assert "do-not-log" not in str(error.value)


@pytest.mark.parametrize("profile_path", [None, "", " \t", 123])
def test_delta_sharing_requires_a_profile_path_during_construction(profile_path):
    with pytest.raises(ValueError, match="profile_path must not be empty"):
        DeltaSharingReader(object(), profile_path=profile_path)
