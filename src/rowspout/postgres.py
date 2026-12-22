import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Coroutine
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any, TypeVar

import anyio
from psycopg import AsyncConnection
from psycopg.abc import Params, Query
from psycopg.rows import dict_row

from rowspout.response import Row

T = TypeVar("T")

_CLEANUP_TIMEOUT = 10


async def _run(operation: Coroutine[Any, Any, T]) -> T:
    """Await a psycopg call; on cancellation, wait for psycopg to cancel the query."""
    # anyio cancels every await in this task, which would cut psycopg's cancel request short.
    task = asyncio.create_task(operation)
    try:
        await asyncio.wait([task])
    except asyncio.CancelledError:
        task.cancel()
        with anyio.move_on_after(_CLEANUP_TIMEOUT, shield=True):
            await asyncio.gather(task, return_exceptions=True)
        raise
    return task.result()


@asynccontextmanager
async def _shield_exit(context: AbstractAsyncContextManager[T]) -> AsyncGenerator[T]:
    with anyio.CancelScope() as scope:
        async with context as value:
            try:
                yield value
            finally:
                scope.shield = True
                scope.deadline = anyio.current_time() + _CLEANUP_TIMEOUT
    if scope.cancelled_caught:
        raise TimeoutError("PostgreSQL did not respond while closing the stream")


@asynccontextmanager
async def postgres_rows(
    connection: AbstractAsyncContextManager[AsyncConnection[Any]],
    query: Query,
    params: "Params | None" = None,  # A plain string at runtime in psycopg 3.2.0.
    *,
    batch_size: int = 256,
) -> AsyncGenerator[AsyncIterator[Row]]:
    """Fetch batches through a server-side cursor, holding the connection until the stream ends.

    Pass `pool.connection()` to borrow from a psycopg pool. Cancellation cancels the
    running query and rolls back, so the connection goes back to the pool usable.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    async with (
        _shield_exit(connection) as conn,
        _shield_exit(conn.transaction()),
        _shield_exit(conn.cursor(name="rowspout", row_factory=dict_row)) as cursor,
    ):
        await _run(cursor.execute(query, params))
        if cursor.description is None:
            raise ValueError("query must return rows")
        names = [column.name for column in cursor.description]
        if len(set(names)) != len(names):
            raise ValueError("query must return unique column names")

        async def rows() -> AsyncIterator[Row]:
            while batch := await _run(cursor.fetchmany(batch_size)):
                for row in batch:
                    yield row

        yield rows()
