"""Open the observer's tables blocks, txs and polls as DuckDB views.

DATA is the observer's --out directory (CSV files) or a window written by
export_window.py (Parquet files); a Parquet file takes precedence over the CSV
file of the same name.
"""
import os

import duckdb

TXS_COLUMNS = ("{'txid':'VARCHAR','first_poll':'BIGINT','first_ts':'DOUBLE',"
               "'block':'BIGINT','block_pos':'BIGINT'}")


def lit(path):
    return "'" + str(path).replace("'", "''") + "'"


def source(data, name):
    parquet = os.path.join(data, f"{name}.parquet")
    if os.path.exists(parquet):
        return f"read_parquet({lit(parquet)})"
    columns = f", columns={TXS_COLUMNS}" if name == "txs" else ""
    return (f"read_csv({lit(os.path.join(data, name + '.csv'))}, header=true, "
            f"ignore_errors=true{columns})")


def connect(data, threads=8, memory_limit="8GB"):
    con = duckdb.connect()
    con.execute(f"SET memory_limit='{memory_limit}'; SET threads={threads}; SET TimeZone='UTC'")
    for name in ("blocks", "txs", "polls"):
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM {source(data, name)}")
    return con


def window(con, start, end):
    """[start, end) as Unix seconds; start and end are UTC timestamps."""
    return con.execute(f"SELECT epoch(TIMESTAMP {lit(start)}), "
                       f"epoch(TIMESTAMP {lit(end)})").fetchone()
