import sys
from typing import Optional

import duckdb
from duckdb_extensions import import_extension
from packaging.version import Version

from deepnote_toolkit import env as dnenv
from deepnote_toolkit.logging import LoggerManager

_DEEPNOTE_DUCKDB_CONNECTION = None
_DEFAULT_DUCKDB_SAMPLE_SIZE = 20_000


def execute_duckdb_sql(query, bind_params, sql_version: Optional[int] = None):
    """
    Executes a SQL query using DuckDB and returns the result as a DataFrame.

    Args:
        query (str): The SQL query to execute.
        bind_params (dict): A dictionary of parameters to bind to the query.
        sql_version (int, optional): The SQL block's `deepnote_sql_version`. None or 1
            keeps the DuckDB 1.4 results of blocks created before DuckDB 2.0; 2 uses
            DuckDB's defaults.

    Raises:
        ValueError: If sql_version is not None, 1 or 2.
    """
    duckdb_connection = _get_duckdb_connection()
    _apply_sql_version(duckdb_connection, sql_version)
    try:
        return duckdb_connection.execute(query, parameters=bind_params).df()
    except duckdb.InvalidInputException as e:
        # duckdb raises a InvalidInputException when it cannot correctly infer
        # a column type from the first 1000 rows. We'll retry the query with a larger sample size
        # https://stackoverflow.com/q/75352219/2761695
        # Since DuckDB 2.0 division by zero raises it too, and a rerun would repeat the
        # block's earlier statements.
        if "Division by zero" in str(e):
            raise
        try:
            _set_sample_size(duckdb_connection, sys.maxsize)
            return duckdb_connection.execute(query, parameters=bind_params).df()
        finally:
            _set_sample_size(duckdb_connection, _DEFAULT_DUCKDB_SAMPLE_SIZE)


def _get_duckdb_connection():
    """
    Returns a connection to the DuckDB database - singleton pattern.

    If a connection has already been established, it returns the existing connection.
    Otherwise, it creates a new connection to an in-memory database and installs the spatial extension.

    Returns:
      duckdb.Connection: A connection to the DuckDB database.
    """
    global _DEEPNOTE_DUCKDB_CONNECTION
    logger = LoggerManager().get_logger()

    if not _DEEPNOTE_DUCKDB_CONNECTION:
        _DEEPNOTE_DUCKDB_CONNECTION = duckdb.connect(
            database=":memory:", read_only=False
        )

        # DuckDB extensions are loaded from included wheels to prevent loading them
        # from the internet on every notebook start
        #
        # Install and load the spatial extension. Primary use case: reading xlsx files
        # e.g. SELECT * FROM st_read('excel.xlsx')
        # there is also official excel extension, which mentions that Excel support from spatial extension
        # may be removed in the future (see: https://duckdb.org/docs/stable/core_extensions/excel)
        for extension_name in ["spatial", "excel"]:
            try:
                import_extension(
                    name=extension_name,
                    force_install=True,
                    con=_DEEPNOTE_DUCKDB_CONNECTION,
                )
                _DEEPNOTE_DUCKDB_CONNECTION.load_extension(extension_name)
            except Exception as e:
                # Extensions are optional and connection still works, users are able to load
                # them manually if needed (pulling them from internet in this case as fallback)
                logger.warning(f"Failed to load DuckDB {extension_name} extension: {e}")

        _set_sample_size(_DEEPNOTE_DUCKDB_CONNECTION, _DEFAULT_DUCKDB_SAMPLE_SIZE)

        # Since 1.1.0, DuckDB finds only frames from current scope by default.
        # `python_scan_all_frames` restores old behavior of scanning all frames in a replacement scan.
        # https://github.com/duckdb/duckdb/issues/14961#issuecomment-2577942761
        if Version(duckdb.__version__) >= Version("1.1.0"):
            _set_scan_all_frames(_DEEPNOTE_DUCKDB_CONNECTION, True)

        _attach_warehouse(_DEEPNOTE_DUCKDB_CONNECTION)

    return _DEEPNOTE_DUCKDB_CONNECTION


def _attach_warehouse(conn: duckdb.DuckDBPyConnection) -> None:
    attach_sql = dnenv.get_env("DEEPNOTE_WAREHOUSE_ATTACH_SQL")
    if not attach_sql:
        return

    try:
        # The platform sets the attach SQL, and kernel users can already run any SQL.
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query
        conn.execute(attach_sql)
    except Exception as e:
        # DuckDB errors can quote the attach SQL, which carries credentials.
        LoggerManager().get_logger().warning(
            "Failed to attach the workspace warehouse: %s", type(e).__name__
        )


def _apply_sql_version(
    conn: duckdb.DuckDBPyConnection, sql_version: Optional[int]
) -> None:
    if sql_version not in (None, 1, 2):
        raise ValueError(f"Unsupported deepnote_sql_version: {sql_version}")
    # A DuckDB installed in the project can shadow the toolkit's; before 2.0 it has
    # the 1.4 results and neither setting.
    if Version(duckdb.__version__) < Version("2.0.0"):
        return

    # DuckDB 2.0 changed these results without raising an error.
    if sql_version == 2:
        conn.execute(
            "RESET regex_match_operator_semantics; RESET legacy_disable_null_type"
        )
    else:
        conn.execute(
            "SET regex_match_operator_semantics = 'full'; "
            "SET legacy_disable_null_type = true"
        )


def _set_sample_size(conn: duckdb.DuckDBPyConnection, sample_size: int) -> None:
    conn.execute(f"SET GLOBAL pandas_analyze_sample={sample_size}")


def _set_scan_all_frames(
    conn: duckdb.DuckDBPyConnection, scan_all_frames: bool
) -> None:
    conn.execute(f"SET python_scan_all_frames={scan_all_frames}")
