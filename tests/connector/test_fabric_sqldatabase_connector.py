"""Fabric SQL is accessed through the control manager and its lazy DB-API factory."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from enterprise_fabric_framework.control_plane import build_source_to_bronze_control_manager
from enterprise_fabric_framework.control_plane.source_to_bronze_control_plane.sql_statements import (
    COMMON_SQL_STATEMENTS_DIRECTORY,
)


@pytest.mark.parametrize("probe", ["healthy", "empty", "error"])
def test_fabric_probe_uses_notebook_identity_and_closes_resources(monkeypatch, caplog, probe):
    driver = Mock()
    cursor = Mock(spec=["execute", "description", "fetchone", "close"])
    cursor.description = (("healthy",),)
    cursor.fetchone.side_effect = [(1,), None] if probe == "healthy" else [None]
    connection = driver.connect.return_value
    connection.cursor.return_value = cursor
    credentials = Mock()
    credentials.getToken.return_value = "fixture-token"
    monkeypatch.setitem(sys.modules, "mssql_python", driver)
    monkeypatch.setitem(sys.modules, "notebookutils", SimpleNamespace(credentials=credentials))
    manager = build_source_to_bronze_control_manager(
        "FABRIC", "Server=fixture", sql_statements_directory=COMMON_SQL_STATEMENTS_DIRECTORY,
    )
    driver.connect.assert_not_called()
    caplog.set_level("INFO")
    if probe == "error":
        cursor.execute.side_effect = RuntimeError("secret-bearing driver detail")
        with pytest.raises(RuntimeError, match="driver detail"):
            manager.health_check(verbose=True)
        connection.rollback.assert_called_once()
    else:
        assert manager.health_check(verbose=True) is (probe == "healthy")
    driver.connect.assert_called_once()
    assert driver.connect.call_args.args == ("Server=fixture",)
    assert driver.connect.call_args.kwargs["autocommit"] is False
    provider = driver.connect.call_args.kwargs["token_provider"]
    assert provider.get_token("https://database.windows.net/.default").token == "fixture-token"
    credentials.getToken.assert_called_once_with("https://database.windows.net/")
    cursor.execute.assert_called_once_with("SELECT 1 AS healthy", ())
    cursor.close.assert_called_once()
    connection.close.assert_called_once()
    assert "secret-bearing" not in caplog.text and "fixture-token" not in caplog.text
