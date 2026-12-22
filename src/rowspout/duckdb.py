import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from functools import partial
from typing import Any, TypeVar

import anyio
import duckdb

from rowspout.response import Row

T = TypeVar("T")


@asynccontextmanager
async def duckdb_rows(
    database: str,
    query: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    batch_size: int = 256,
) -> AsyncGenerator[AsyncIterator[Row]]:
    """Fetch batches on one worker thread; on-disk databases are opened read-only.

    Cancellation interrupts the running query.
    """
    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as worker:
        with anyio.CancelScope(shield=True):
            connection = await loop.run_in_executor(
                worker,
                partial(duckdb.connect, database, read_only=database != ":memory:"),
            )

        async def run(call: Callable[[], T]) -> T:
            work = loop.run_in_executor(worker, call)
            try:
                await asyncio.wait([work])
            except asyncio.CancelledError:
                with anyio.CancelScope(shield=True):
                    # DuckDB ignores an interrupt that arrives before the query starts.
                    while not work.done():
                        connection.interrupt()
                        await asyncio.wait([work], timeout=0.05)
                work.exception()  # Mark as retrieved so asyncio doesn't log it.
                raise
            return work.result()

        try:

            def execute() -> list[str]:
                result = connection.execute(query, params)
                if result.description is None:
                    raise ValueError("query must return rows")
                return [column[0] for column in result.description]

            names = await run(execute)
            if len(set(names)) != len(names):
                raise ValueError("query must return unique column names")

            async def rows() -> AsyncIterator[Row]:
                while batch := await run(partial(connection.fetchmany, batch_size)):
                    for row in batch:
                        yield dict(zip(names, row, strict=True))

            yield rows()
        finally:
            with anyio.CancelScope(shield=True):
                await loop.run_in_executor(worker, connection.close)
