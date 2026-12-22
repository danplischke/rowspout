import json
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import AbstractAsyncContextManager
from datetime import date, time
from decimal import Decimal
from typing import Any
from uuid import UUID

import anyio
from starlette.responses import Response
from starlette.types import Receive, Scope, Send

Row = Mapping[str, Any]


def _encode_value(value: object) -> str:
    match value:
        case date() | time():
            return value.isoformat()
        case Decimal():
            if not value.is_finite():
                raise ValueError(f"{value} has no JSON representation")
            return format(value, "f")
        case UUID():
            return str(value)
    raise TypeError(
        f"{type(value).__name__} has no default JSON encoding; pass dumps= to define one"
    )


def _dump(row: Row) -> str:
    return json.dumps(
        dict(row),
        default=_encode_value,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    )


async def _watch_disconnect(receive: Receive, cancel_scope: anyio.CancelScope) -> None:
    while (await receive())["type"] != "http.disconnect":
        pass
    cancel_scope.cancel()


class JSONStreamResponse(Response):
    """Stream a single JSON array from a context-managed, incremental row source."""

    media_type = "application/json"

    def __init__(
        self,
        source: AbstractAsyncContextManager[AsyncIterator[Row]],
        *,
        dumps: Callable[[Row], str] = _dump,
        chunk_bytes: int = 16_384,
    ) -> None:
        if chunk_bytes < 1:
            raise ValueError("chunk_bytes must be positive")
        self._source = source
        self._dump = dumps
        self._chunk_bytes = chunk_bytes
        self.status_code = 200
        self.background = None
        self.init_headers()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        failure: Exception | None = None
        async with anyio.create_task_group() as tasks:
            tasks.start_soon(_watch_disconnect, receive, tasks.cancel_scope)
            try:
                await self._send_rows(send)
            except Exception as exc:
                # Re-raise outside the task group so framework exception handlers see the original type.
                failure = exc
            finally:
                tasks.cancel_scope.cancel()
        if failure is not None:
            raise failure

    async def _send_rows(self, send: Send) -> None:
        pending = bytearray()
        async with self._source as rows:
            first = await anext(rows, None)
            opening = b"[" if first is None else b"[" + self._dump(first).encode()
            await send(
                {
                    "type": "http.response.start",
                    "status": self.status_code,
                    "headers": self.raw_headers,
                }
            )
            await send(
                {"type": "http.response.body", "body": opening, "more_body": True}
            )

            async for row in rows:
                encoded = b"," + self._dump(row).encode()
                if pending and len(pending) + len(encoded) > self._chunk_bytes:
                    await send(
                        {
                            "type": "http.response.body",
                            "body": bytes(pending),
                            "more_body": True,
                        }
                    )
                    pending.clear()
                if len(encoded) >= self._chunk_bytes:
                    await send(
                        {
                            "type": "http.response.body",
                            "body": encoded,
                            "more_body": True,
                        }
                    )
                else:
                    pending.extend(encoded)

        pending.extend(b"]")
        await send(
            {"type": "http.response.body", "body": bytes(pending), "more_body": False}
        )
