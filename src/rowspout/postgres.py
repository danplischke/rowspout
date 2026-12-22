from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import anyio
from psycopg import AsyncConnection
from psycopg.abc import Params, Query
from psycopg.rows import dict_row

from rowspout.response import Row


@asynccontextmanager
async def postgres_rows(
    conninfo: str,
    query: Query,
    params: Params | None = None,
    *,
    batch_size: int = 256,
) -> AsyncGenerator[AsyncIterator[Row]]:
    """Fetch batches through a PostgreSQL server-side cursor on a dedicated connection."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    connection = await AsyncConnection.connect(conninfo)
    try:
        cursor = connection.cursor(name="rowspout", row_factory=dict_row)
        await cursor.execute(query, params)
        if cursor.description is None:
            raise ValueError("query must return rows")
        names = [column.name for column in cursor.description]
        if len(set(names)) != len(names):
            raise ValueError("query must return unique column names")

        async def rows() -> AsyncIterator[Row]:
            while batch := await cursor.fetchmany(batch_size):
                for row in batch:
                    yield row

        yield rows()
    finally:
        with anyio.CancelScope(shield=True):
            await connection.close()
