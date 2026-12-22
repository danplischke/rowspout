import json
import os
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import timedelta
from decimal import Decimal
from typing import Any, LiteralString

import anyio
import pytest
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool
from starlette.types import Message

from rowspout import JSONStreamResponse
from rowspout.duckdb import duckdb_rows
from rowspout.postgres import postgres_rows
from rowspout.response import Row

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@pytest.fixture
def postgres_conninfo() -> str:
    conninfo = os.environ.get("ROWSPOUT_TEST_POSTGRES")
    if not conninfo:
        pytest.skip("set ROWSPOUT_TEST_POSTGRES to run against PostgreSQL")
    return conninfo


async def collect(response: JSONStreamResponse, messages: list[Message]) -> None:
    async def receive() -> Message:
        await anyio.sleep_forever()
        raise AssertionError("unexpected wakeup")

    async def send(message: Message) -> None:
        messages.append(message)

    await response({"type": "http"}, receive, send)


def body(messages: list[Message]) -> bytes:
    return b"".join(
        message["body"]
        for message in messages
        if message["type"] == "http.response.body"
    )


async def disconnect_mid_query(
    response: JSONStreamResponse, after: float = 0.5
) -> float:
    """Disconnect while the query is running and return how long the response took to stop."""
    disconnected_at = 0.0

    async def receive() -> Message:
        nonlocal disconnected_at
        await anyio.sleep(after)
        disconnected_at = time.perf_counter()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        assert message.get("more_body", True), "query finished before the disconnect"

    await response({"type": "http"}, receive, send)
    return time.perf_counter() - disconnected_at


@asynccontextmanager
async def failing_rows(fail_early: bool) -> AsyncGenerator[AsyncIterator[Row]]:
    async def rows() -> AsyncIterator[Row]:
        if not fail_early:
            yield {"value": 1}
        raise RuntimeError("fetch failed")

    yield rows()


@pytest.mark.parametrize("fail_early", [True, False])
async def test_failure_does_not_send_a_complete_response(fail_early: bool) -> None:
    messages: list[Message] = []
    with pytest.raises(RuntimeError, match="fetch failed"):
        await collect(JSONStreamResponse(failing_rows(fail_early)), messages)
    if fail_early:
        assert messages == []
    else:
        assert body(messages) == b'[{"value":1}'
        assert messages[-1]["more_body"] is True


async def test_disconnect_closes_source_while_first_fetch_is_pending() -> None:
    fetching = anyio.Event()
    closed = anyio.Event()
    messages: list[Message] = []

    @asynccontextmanager
    async def source() -> AsyncGenerator[AsyncIterator[Row]]:
        async def rows() -> AsyncIterator[Row]:
            fetching.set()
            await anyio.sleep_forever()
            yield {}

        try:
            yield rows()
        finally:
            closed.set()

    async def receive() -> Message:
        await fetching.wait()
        return {"type": "http.disconnect"}

    async def send(message: Message) -> None:
        messages.append(message)

    with anyio.fail_after(2):
        await JSONStreamResponse(source())({"type": "http"}, receive, send)
    assert closed.is_set()
    assert messages == []


async def test_stream_applies_backpressure_at_every_flush() -> None:
    fetched = 0
    sizes: list[int] = []

    @asynccontextmanager
    async def source() -> AsyncGenerator[AsyncIterator[Row]]:
        async def rows() -> AsyncIterator[Row]:
            nonlocal fetched
            for _ in range(10_000):
                fetched += 1
                yield {"value": 0}

        yield rows()

    async def receive() -> Message:
        await anyio.sleep_forever()
        raise AssertionError("unexpected wakeup")

    async def send(message: Message) -> None:
        if message["type"] != "http.response.body":
            return
        before_send = fetched
        if not sizes:
            assert fetched == 1
        await anyio.sleep(0)
        assert fetched == before_send
        sizes.append(len(message["body"]))

    await JSONStreamResponse(source(), chunk_bytes=128)({"type": "http"}, receive, send)
    assert fetched == 10_000
    assert max(sizes) <= 129
    assert sum(sizes) == len(b'[{"value":0}]') + 9_999 * len(b',{"value":0}')


async def test_default_encoding_of_common_database_types() -> None:
    source = duckdb_rows(
        ":memory:",
        """
        SELECT
            DATE '2024-01-02' AS date,
            TIME '03:04:05' AS time,
            TIMESTAMP '2024-01-02 03:04:05.678' AS timestamp,
            12345678901234567.89::DECIMAL(19, 2) AS decimal,
            '5b0c1f6e-0f0e-4b0e-9d5b-0a1b2c3d4e5f'::UUID AS uuid,
            [DATE '2024-01-02', NULL] AS dates
        """,
    )
    messages: list[Message] = []
    await collect(JSONStreamResponse(source), messages)
    assert json.loads(body(messages)) == [
        {
            "date": "2024-01-02",
            "time": "03:04:05",
            "timestamp": "2024-01-02T03:04:05.678000",
            "decimal": "12345678901234567.89",
            "uuid": "5b0c1f6e-0f0e-4b0e-9d5b-0a1b2c3d4e5f",
            "dates": ["2024-01-02", None],
        }
    ]


@asynccontextmanager
async def one_row(row: Row) -> AsyncGenerator[AsyncIterator[Row]]:
    async def rows() -> AsyncIterator[Row]:
        yield row

    yield rows()


@pytest.mark.parametrize(
    ("value", "error"),
    [
        (b"x", TypeError),
        (timedelta(seconds=1), TypeError),
        (float("nan"), ValueError),
        (Decimal("NaN"), ValueError),
        (Decimal("-Infinity"), ValueError),
    ],
)
async def test_default_encoding_rejects_values_without_an_obvious_json_form(
    value: object, error: type[Exception]
) -> None:
    messages: list[Message] = []
    with pytest.raises(error):
        await collect(JSONStreamResponse(one_row({"value": value})), messages)
    assert messages == []


async def test_default_encoding_writes_decimals_without_an_exponent() -> None:
    messages: list[Message] = []
    row = {"zero": Decimal("0E-10"), "small": Decimal("1E-8")}
    await collect(JSONStreamResponse(one_row(row)), messages)
    assert json.loads(body(messages)) == [
        {"zero": "0.0000000000", "small": "0.00000001"}
    ]


@pytest.mark.parametrize("count", [0, 17])
async def test_duckdb_batches_and_binds_parameters(count: int) -> None:
    source = duckdb_rows(
        ":memory:", "SELECT i AS value FROM range(?) AS r(i)", [count], batch_size=3
    )
    messages: list[Message] = []
    await collect(JSONStreamResponse(source, chunk_bytes=30), messages)
    assert json.loads(body(messages)) == [{"value": i} for i in range(count)]
    assert messages[0]["status"] == 200
    assert messages[-1]["more_body"] is False
    if count:
        assert len(messages) > 3


@pytest.mark.parametrize(
    "query",
    [
        pytest.param(
            "SELECT count(*) AS n FROM range(300000) a(i), range(8000) b(j) "
            "WHERE (i * j) % 7 = 3",
            id="before-first-row",
        ),
        pytest.param(
            "SELECT i FROM range(4000000000) r(i) WHERE i < 5000 OR i = 3999999999",
            id="mid-stream",
        ),
    ],
)
@pytest.mark.parametrize("after", [0, 0.5])
async def test_duckdb_disconnect_interrupts_the_query(query: str, after: float) -> None:
    response = JSONStreamResponse(duckdb_rows(":memory:", query))
    assert await disconnect_mid_query(response, after) < 2


async def backend_pid(pool: AsyncConnectionPool) -> int:
    messages: list[Message] = []
    source = postgres_rows(
        pool.connection(timeout=10), "SELECT pg_backend_pid() AS pid"
    )
    await collect(JSONStreamResponse(source), messages)
    return json.loads(body(messages))[0]["pid"]


@pytest.mark.parametrize("autocommit", [False, True])
async def test_postgres_batches_and_binds_parameters_on_a_pooled_connection(
    postgres_conninfo: str, autocommit: bool
) -> None:
    async with AsyncConnectionPool(
        postgres_conninfo, kwargs={"autocommit": autocommit}, min_size=1, max_size=1
    ) as pool:
        pid = await backend_pid(pool)
        source = postgres_rows(
            pool.connection(timeout=10),
            "SELECT i AS value FROM generate_series(1, %s) AS r(i)",
            [17],
            batch_size=3,
        )
        messages: list[Message] = []
        await collect(JSONStreamResponse(source), messages)
        assert json.loads(body(messages)) == [{"value": i} for i in range(1, 18)]
        assert await backend_pid(pool) == pid


@pytest.mark.parametrize(
    "query",
    [
        pytest.param("SELECT pg_sleep(20)::text AS value", id="before-first-row"),
        pytest.param(
            "SELECT i, CASE WHEN i > 5000 THEN pg_sleep(20)::text END AS value "
            "FROM generate_series(1, 5001) AS r(i)",
            id="mid-stream",
        ),
    ],
)
async def test_postgres_disconnect_cancels_the_query_and_keeps_the_connection(
    postgres_conninfo: str, query: LiteralString
) -> None:
    async with AsyncConnectionPool(postgres_conninfo, min_size=1, max_size=1) as pool:
        pid = await backend_pid(pool)
        response = JSONStreamResponse(postgres_rows(pool.connection(timeout=10), query))
        # psycopg opens a new connection to cancel, so allow well over the usual 0.1-0.7 s.
        assert await disconnect_mid_query(response) < 5
        # The same backend answers only if its query stopped and the pool kept it.
        assert await backend_pid(pool) == pid


async def test_postgres_cleanup_gives_up_when_the_server_stops_responding(
    postgres_conninfo: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("rowspout.postgres._CLEANUP_TIMEOUT", 0.2)

    @asynccontextmanager
    async def stuck_on_release(
        connection: AbstractAsyncContextManager[AsyncConnection[Any]],
    ) -> AsyncGenerator[AsyncConnection[Any]]:
        async with connection as conn:
            try:
                yield conn
            finally:
                await anyio.sleep_forever()

    connection = stuck_on_release(await AsyncConnection.connect(postgres_conninfo))
    response = JSONStreamResponse(postgres_rows(connection, "SELECT 1 AS value"))
    with anyio.fail_after(5), pytest.raises(TimeoutError, match="PostgreSQL"):
        await collect(response, [])
