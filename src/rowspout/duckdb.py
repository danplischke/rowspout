import asyncio
from collections.abc import AsyncGenerator, AsyncIterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from functools import partial
from typing import Any

import anyio
import duckdb

from rowspout.response import Row


@asynccontextmanager
async def duckdb_rows(
    database: str,
    query: str,
    params: Sequence[Any] | Mapping[str, Any] | None = None,
    *,
    batch_size: int = 256,
) -> AsyncGenerator[AsyncIterator[Row]]:
    """Fetch batches on one worker thread; on-disk databases are opened read-only."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")

    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor(max_workers=1) as worker:
        with anyio.CancelScope(shield=True):
            connection = await loop.run_in_executor(
                worker,
                partial(duckdb.connect, database, read_only=database != ":memory:"),
            )
        try:

            def execute() -> list[str]:
                result = connection.execute(query, params)
                if result.description is None:
                    raise ValueError("query must return rows")
                return [column[0] for column in result.description]

            names = await loop.run_in_executor(worker, execute)
            if len(set(names)) != len(names):
                raise ValueError("query must return unique column names")

            async def rows() -> AsyncIterator[Row]:
                while batch := await loop.run_in_executor(
                    worker, connection.fetchmany, batch_size
                ):
                    for row in batch:
                        yield dict(zip(names, row, strict=True))

            yield rows()
        finally:
            with anyio.CancelScope(shield=True):
                await loop.run_in_executor(worker, connection.close)
