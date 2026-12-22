# Rowspout

Stream database results as JSON over ASGI without buffering the full result in the web process.

Rowspout works with Starlette and FastAPI. It starts the response only after the
first row has been fetched and encoded, then sends a JSON array in chunks. It
doesn't build SQL, expose a query endpoint, or manage your connection pool.

## Try it

Clone this repo and run `uv sync --all-extras`. PostgreSQL support uses psycopg
and requires `libpq` (or install `psycopg[binary]`). Python 3.11+ is required.

```python
from starlette.applications import Starlette
from starlette.routing import Route

from rowspout import JSONStreamResponse
from rowspout.duckdb import duckdb_rows


async def readings(request):
    source = duckdb_rows(
        ":memory:",
        "SELECT i AS reading FROM range(?) AS r(i)",
        [100_000],
    )
    return JSONStreamResponse(source)


app = Starlette(routes=[Route("/readings", readings)])
```

For PostgreSQL, open a [psycopg pool](https://www.psycopg.org/psycopg3/docs/advanced/pool.html)
(`psycopg-pool`) in your app's lifespan and lend a connection to each stream:

```python
from contextlib import asynccontextmanager

from psycopg_pool import AsyncConnectionPool
from starlette.applications import Starlette
from starlette.routing import Route

from rowspout import JSONStreamResponse
from rowspout.postgres import postgres_rows


@asynccontextmanager
async def lifespan(app):
    async with AsyncConnectionPool("postgresql://localhost/app") as pool:
        yield {"pool": pool}


async def readings(request):
    source = postgres_rows(
        request.state.pool.connection(),
        "SELECT i AS reading FROM generate_series(1, %s) AS r(i)",
        [100_000],
    )
    return JSONStreamResponse(source)


app = Starlette(routes=[Route("/readings", readings)], lifespan=lifespan)
```

Each stream holds its connection until it ends, so the pool size caps concurrent
streams; further requests wait for the pool's `timeout`. A disconnect cancels the
query on the server and returns the connection to the pool. If PostgreSQL stops
responding, each cleanup step gives up after 10 seconds. DuckDB holds one
dedicated worker thread per stream and interrupts the running query on disconnect.
Use application-level concurrency limits for long or expensive queries.

## Streaming contract

- Both adapters take trusted SQL and bound parameter values and require unique
  result column names. Do not send untrusted SQL to either adapter.
- A query or encoding error before the first row can still become an ordinary
  HTTP error. After headers have been sent, a failure aborts the response rather
  than closing the JSON array and making incomplete results look successful.
- The adapters fetch one batch at a time; the response waits for ASGI sends before
  pulling more data. Memory still depends on row size, driver buffering, and the
  query plan. `batch_size` tunes driver fetches; `chunk_bytes` is a target, not a
  maximum single-row size.
- Dates, times, and timestamps are encoded as ISO 8601 strings, and `UUID` and
  `Decimal` as strings, so decimals keep their exact value. Other types, such as
  bytes and intervals, and non-finite numbers raise an error. Pass `dumps=` to
  encode rows differently.
- Other sources can supply an async context manager yielding an async iterator
  of row mappings. The context manager must release its resources on cancellation.

## Development

```sh
uv sync --locked --all-extras
uv run --locked --all-extras pytest
uv run --locked --all-extras ruff check
uv run --locked --all-extras ruff format --check
uv run --locked --all-extras ty check
uv build
```

Set `ROWSPOUT_TEST_POSTGRES` to a test connection string to run the PostgreSQL
integration tests. Otherwise only those tests are skipped.