"""Database plumbing.

Connections run in autocommit mode, so the ONLY transaction boundaries are the
explicit `with transaction(pool) as conn:` blocks you see in the code. That makes
it easy to read exactly what is atomic and what isn't.
"""

from contextlib import contextmanager
from typing import Iterator

from psycopg import Connection
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool


def make_pool(url: str, min_size: int = 1, max_size: int = 20, **conn_kwargs) -> ConnectionPool:
    kwargs = {"autocommit": True, "row_factory": dict_row, **conn_kwargs}
    return ConnectionPool(url, min_size=min_size, max_size=max_size, kwargs=kwargs, open=True,
                          check=ConnectionPool.check_connection)

@contextmanager
def transaction(pool: ConnectionPool) -> Iterator[Connection]:
    """Everything inside commits together, or not at all."""
    with pool.connection() as conn:
        with conn.transaction():
            yield conn
