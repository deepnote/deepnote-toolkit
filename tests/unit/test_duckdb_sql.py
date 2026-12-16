from contextlib import contextmanager
from unittest import mock

import duckdb
import pandas as pd
import pytest

from deepnote_toolkit.logging import LoggerManager
from deepnote_toolkit.sql.duckdb_sql import (
    _apply_sql_version,
    _get_duckdb_connection,
    _set_sample_size,
    _set_scan_all_frames,
    execute_duckdb_sql,
)


@contextmanager
def fresh_duckdb_connection():
    import deepnote_toolkit.sql.duckdb_sql as duckdb_sql_module

    duckdb_sql_module._DEEPNOTE_DUCKDB_CONNECTION = None
    conn = _get_duckdb_connection()

    try:
        yield conn
    finally:
        conn.close()
        duckdb_sql_module._DEEPNOTE_DUCKDB_CONNECTION = None


@pytest.fixture(scope="function")
def duckdb_connection():
    with fresh_duckdb_connection() as conn:
        yield conn


@pytest.mark.parametrize("extension_name", ["spatial", "excel"])
def test_extension_installed_and_loadable(duckdb_connection, extension_name):
    result = duckdb_connection.execute(
        f"SELECT installed FROM duckdb_extensions() WHERE extension_name = '{extension_name}'"
    ).fetchone()

    assert (
        result is not None
    ), f"{extension_name} extension should be found in duckdb_extensions()"
    assert result[0] is True, f"{extension_name} extension should be installed"

    loaded_result = duckdb_connection.execute(
        f"SELECT loaded FROM duckdb_extensions() WHERE extension_name = '{extension_name}'"
    ).fetchone()
    assert loaded_result[0] is True, f"{extension_name} extension should be loaded"


def test_connection_singleton_pattern():
    conn1 = _get_duckdb_connection()
    conn2 = _get_duckdb_connection()

    assert conn1 is conn2, "Connection should be a singleton"


def test_set_sample_size(duckdb_connection):
    _set_sample_size(duckdb_connection, 50000)
    result = duckdb_connection.execute(
        "SELECT value FROM duckdb_settings() WHERE name = 'pandas_analyze_sample'"
    ).fetchone()
    assert int(result[0]) == 50000


def test_set_scan_all_frames(duckdb_connection):
    _set_scan_all_frames(duckdb_connection, False)
    result = duckdb_connection.execute(
        "SELECT value FROM duckdb_settings() WHERE name = 'python_scan_all_frames'"
    ).fetchone()
    assert result[0] == "false"

    _set_scan_all_frames(duckdb_connection, True)
    result = duckdb_connection.execute(
        "SELECT value FROM duckdb_settings() WHERE name = 'python_scan_all_frames'"
    ).fetchone()
    assert result[0] == "true"


@mock.patch("deepnote_toolkit.sql.duckdb_sql.import_extension")
def test_connection_returns_successfully_when_import_extension_fails(
    mock_import_extension,
):
    mock_import_extension.side_effect = Exception("Failed to import extension")

    with fresh_duckdb_connection() as conn:
        assert conn is not None
        result = conn.execute(
            "SELECT extension_name, loaded FROM duckdb_extensions()"
        ).df()
        assert result is not None
        # check that spatial and excel extensions are not loaded as import extension failed
        result = result[result["extension_name"].isin(["spatial", "excel"])]
        assert all(result["loaded"]) is False


@mock.patch("duckdb.DuckDBPyConnection.load_extension")
def test_connection_returns_successfully_when_load_extension_fails(mock_load_extension):
    mock_load_extension.side_effect = Exception("Failed to load extension")

    with fresh_duckdb_connection() as conn:
        assert conn is not None
        result = conn.execute(
            "SELECT extension_name, loaded FROM duckdb_extensions()"
        ).df()
        assert result is not None
        # check that spatial and excel extensions are not loaded as import extension failed
        result = result[result["extension_name"].isin(["spatial", "excel"])]
        assert all(result["loaded"]) is False


def test_excel_extension_roundtrip(duckdb_connection, tmp_path):
    test_data = pd.DataFrame(
        {
            "id": [1, 2, 3],
            "name": ["Alice", "Bob", "Charlie"],
            "score": [95.5, 87.3, 91.2],
        }
    )
    duckdb_connection.register("test_table", test_data)
    excel_path = tmp_path / "test_data.xlsx"
    duckdb_connection.execute(
        f"COPY test_table TO '{excel_path}' WITH (FORMAT xlsx, HEADER true)"
    )
    duckdb_connection.unregister("test_table")

    assert excel_path.exists(), "Excel file should be created"

    # read with spatial extension, which since 2.0 prepends GDAL's feature id
    result = duckdb_connection.execute(
        f"SELECT * EXCLUDE (OGC_FID) FROM st_read('{excel_path}')"
    ).df()
    diff = test_data.compare(result)
    assert diff.empty, "Data should be the same"

    # read with excel extension
    result = duckdb_connection.execute(f"SELECT * FROM read_xlsx('{excel_path}')").df()
    diff = test_data.compare(result)
    assert diff.empty, "Data should be the same"


def test_tilde_operator_follows_the_block_sql_version(duckdb_connection):
    query = "SELECT 'abc' ~ 'b' AS v"

    assert execute_duckdb_sql(query, {})["v"].tolist() == [False]
    assert execute_duckdb_sql(query, {}, sql_version=2)["v"].tolist() == [True]
    assert execute_duckdb_sql(query, {}, sql_version=1)["v"].tolist() == [False]


def test_untyped_null_column_follows_the_block_sql_version(duckdb_connection):
    query = "SELECT NULL AS v"

    assert execute_duckdb_sql(query, {})["v"].dtype == "Int32"
    assert execute_duckdb_sql(query, {}, sql_version=2)["v"].dtype == "object"
    assert execute_duckdb_sql(query, {}, sql_version=1)["v"].dtype == "Int32"


def test_sql_version_sends_no_settings_to_duckdb_before_2_0():
    conn = mock.create_autospec(duckdb.DuckDBPyConnection, instance=True)

    with mock.patch.object(duckdb, "__version__", "1.4.4"):
        _apply_sql_version(conn, None)
        _apply_sql_version(conn, 2)

    conn.execute.assert_not_called()


def test_unsupported_sql_version_raises(duckdb_connection):
    with pytest.raises(ValueError, match="Unsupported deepnote_sql_version: 3"):
        execute_duckdb_sql("SELECT 1", {}, sql_version=3)


def test_retries_with_a_full_sample_when_an_unsampled_value_breaks_type_detection(
    duckdb_connection,
):
    # At the default sample size DuckDB inspects only every 10th of these rows.
    values = [1] * 200_001
    values[12_347] = "x"
    duckdb_connection.register(
        "mixed_values", pd.DataFrame({"v": pd.Series(values, dtype=object)})
    )

    result = execute_duckdb_sql("SELECT count(v) AS c FROM mixed_values", {})

    assert result["c"].tolist() == [200_001]


def test_division_by_zero_does_not_rerun_earlier_statements(duckdb_connection):
    execute_duckdb_sql("CREATE TABLE log (i INTEGER)", {})

    with pytest.raises(duckdb.InvalidInputException, match="Division by zero"):
        execute_duckdb_sql("INSERT INTO log VALUES (1); SELECT i // 0 FROM log", {})

    assert execute_duckdb_sql("SELECT count(*) AS c FROM log", {})["c"].tolist() == [1]


@pytest.fixture
def toolkit_log(caplog):
    logger = LoggerManager().get_logger()
    logger.addHandler(caplog.handler)
    yield caplog
    logger.removeHandler(caplog.handler)


def test_connection_attaches_warehouse_from_env_once(monkeypatch, toolkit_log):
    monkeypatch.setenv(
        "DEEPNOTE_WAREHOUSE_ATTACH_SQL",
        "ATTACH ':memory:' AS warehouse; CREATE TABLE warehouse.t AS SELECT 1 AS a",
    )

    with fresh_duckdb_connection():
        result = execute_duckdb_sql("SELECT a FROM warehouse.t", {})

    assert result["a"].tolist() == [1]
    assert "Failed to attach" not in toolkit_log.text


def test_connection_without_warehouse_env_logs_no_attach_warning(
    monkeypatch, toolkit_log
):
    monkeypatch.delenv("DEEPNOTE_WAREHOUSE_ATTACH_SQL", raising=False)

    with fresh_duckdb_connection():
        pass

    assert "Failed to attach" not in toolkit_log.text


def test_connection_survives_warehouse_attach_failure_and_warns_without_error_text(
    monkeypatch, toolkit_log
):
    monkeypatch.setenv(
        "DEEPNOTE_WAREHOUSE_ATTACH_SQL",
        "ATTACH '/nonexistent/password=hunter2.db' AS warehouse",
    )

    with fresh_duckdb_connection() as conn:
        result = conn.execute("SELECT 1").fetchone()

    assert result == (1,)
    assert "Failed to attach the workspace warehouse" in toolkit_log.text
    assert "hunter2" not in toolkit_log.text
