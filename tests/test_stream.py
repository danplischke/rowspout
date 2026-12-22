import json
import os
import time
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import anyio
import pytest
from starlette.types import Message

from rowspout import JSONStreamResponse
from rowspout.duckdb import duckdb_rows
from rowspout.postgres import postgres_rows
from rowspout.response import Row

pytestmark = pytest.mark.anyio


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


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


async def disconnect_mid_query(response: JSONStreamResponse) -> float:
    """Disconnect while the query is running and return how long the response took to stop."""
    disconnected_at = 0.0

    async def receive() -> Message:
        nonlocal disconnected_at
        await anyio.sleep(0.5)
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
async def test_duckdb_disconnect_interrupts_the_running_query(query: str) -> None:
    response = JSONStreamResponse(duckdb_rows(":memory:", query))
    assert await disconnect_mid_query(response) < 1


async def test_postgres_server_cursor_batches_and_binds_parameters() -> None:
    conninfo = os.environ.get("ROWSPOUT_TEST_POSTGRES")
    if not conninfo:
        pytest.skip("set ROWSPOUT_TEST_POSTGRES to run against PostgreSQL")
    source = postgres_rows(
        conninfo,
        "SELECT i AS value FROM generate_series(1, %s) AS r(i)",
        [17],
        batch_size=3,
    )
    messages: list[Message] = []
    await collect(JSONStreamResponse(source), messages)
    assert json.loads(body(messages)) == [{"value": i} for i in range(1, 18)]
