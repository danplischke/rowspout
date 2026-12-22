# Rowspout

Stream database results as JSON over ASGI without buffering the full result in the web process.

Rowspout works with Starlette and FastAPI. It starts the response only after the
first row has been fetched and encoded, then sends a JSON array in chunks. It
doesn't build SQL, expose a query endpoint, or manage an application-wide pool.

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

For PostgreSQL, pass `postgres_rows(conninfo, query, params)` from
`rowspout.postgres` instead. It uses a server-side cursor and holds one dedicated
connection until the stream ends. DuckDB holds one dedicated worker thread per
stream; closing on disconnect waits for an in-flight DuckDB call to finish.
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
- JSON-native values work out of the box. Pass `dumps=` to define how values such
  as `Decimal`, timestamps, or bytes are represented.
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