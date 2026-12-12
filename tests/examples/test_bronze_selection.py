"""Selection through the managed loader. Only SQL result projections are substituted."""

import json
from unittest.mock import Mock, patch

import pytest

from tests.helpers import NO_CHECKS, execution, sql_manager


def row(name):
    spec = execution(name).execution_spec
    return dict(source_to_bronze_config_id=name, source_reader=spec.source_reader, source_ref=spec.source_ref,
                read_mode=spec.read_mode, bronze_target=spec.bronze_target, bronze_writer=spec.bronze_writer,
                reader_options_json="{}")


@pytest.mark.parametrize("group,ids", [
    (None, None), (" ", None), ("daily", []), ("daily", "orders"), (None, ["orders", "orders"]),
    ("daily", [""]), ("daily", [None]), ("daily", ["x" * 129]), ("x" * 129, ["orders"]),
])
def test_invalid_selection_never_falls_back_to_all_tables(group, ids):
    manager = sql_manager()
    with patch.object(manager._sql, "read_consistently") as read, pytest.raises(ValueError):
        manager.load_configurations(group, source_to_bronze_config_ids=ids)
    read.assert_not_called()


@pytest.mark.parametrize("group,ids", [(None, ["customers", "orders"]), ("daily", ["customers", "orders"]),
                                       ("daily", None)])
def test_group_direct_and_subset_queries_preserve_requested_order(group, ids):
    manager = sql_manager()
    rows = [row("orders"), row("customers")]
    if ids:
        rows.append(row("unselected") | {"read_mode": "retired"})
    fetch = Mock(return_value=rows)
    with patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(fetch)):
        loaded = manager.load_configurations(group, source_to_bronze_config_ids=ids, features=NO_CHECKS)
    assert list(loaded) == (ids or ["orders", "customers"])
    fetch.assert_called_once()
    sql, params = fetch.call_args.args
    assert "c.enabled = 1" in sql
    assert ("metadata.execution_group" in sql) == bool(group)
    assert ("g.enabled = 1" in sql) == bool(group)
    assert params["execution_group_id"] == group
    assert (json.loads(params["config_ids_json"]) if ids else params["config_ids_json"]) == ids


@pytest.mark.parametrize("rows,ids,error", [
    ([], None, LookupError), ([row("orders")], ["orders", "missing"], LookupError),
    ([row("orders"), row("orders")], None, ValueError),
])
def test_incomplete_or_duplicate_projection_cannot_start_run(rows, ids, error):
    manager = sql_manager()
    with (
        patch.object(manager._sql, "read_consistently", side_effect=lambda load: load(Mock(return_value=rows))),
        patch.object(manager._sql, "execute_fetch_all") as allocate,
        pytest.raises(error),
    ):
        manager.load_configurations("daily", source_to_bronze_config_ids=ids, features=NO_CHECKS)
    allocate.assert_not_called()
