"""The database behind the API: a small pool, read-only sessions, and errors a client can act on."""
from __future__ import annotations

import os
from typing import Any

from psycopg import errors
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool, PoolTimeout

POOL_SIZE = int(os.environ.get("API_POOL_SIZE", "8"))
WAIT_S = 3.0        # for a free connection, before the answer is 503


class Unavailable(Exception):
    """The database cannot answer now. `status` is the HTTP status that says so."""

    def __init__(self, status: int, detail: str) -> None:
        super().__init__(detail)
        self.status, self.detail = status, detail


class Database:
    def __init__(self, pool: Any = None) -> None:
        # Host, user, password and database come from the PG* variables. The role itself is read-only
        # and has a statement timeout (api/init.sql); nothing here can lift that.
        self._pool = pool or ConnectionPool(
            "application_name=gip-api connect_timeout=3", min_size=1, max_size=POOL_SIZE, timeout=WAIT_S,
            check=ConnectionPool.check_connection, open=False,
            kwargs={"row_factory": dict_row, "autocommit": True})

    def open(self) -> None:
        self._pool.open(wait=False)     # the API starts, and says 503, without the database

    def close(self) -> None:
        self._pool.close()

    def rows(self, sql: str, params: dict | None = None) -> list[dict]:
        try:
            with self._pool.connection() as connection:
                return connection.execute(sql, params or {}).fetchall()
        except errors.QueryCanceled as exc:
            raise Unavailable(504, "the query took too long: ask for less") from exc
        except (errors.UndefinedTable, errors.InvalidSchemaName) as exc:
            raise Unavailable(503, "this data is not built yet: dbt has not run") from exc
        except (PoolTimeout, errors.OperationalError) as exc:
            raise Unavailable(503, "the database is not available") from exc
