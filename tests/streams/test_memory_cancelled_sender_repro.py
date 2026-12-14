"""
Regression test: MemoryObjectReceiveStream.receive_nowait() must not consume
an item from a waiting sender whose task already has a pending cancellation,
mirroring the existing has_pending_cancellation() guard in send_nowait().
"""
from __future__ import annotations

import pytest

import anyio
from anyio import (
    BrokenResourceError,
    CancelScope,
    WouldBlock,
    create_memory_object_stream,
)

pytestmark = pytest.mark.anyio


async def test_receive_nowait_skips_cancelled_sender() -> None:
    send, recv = create_memory_object_stream[str](0)
    sender_cancelled = False
    scope = CancelScope()

    async def sender() -> None:
        nonlocal sender_cancelled
        with scope:
            try:
                await send.send("stale-item")
            except anyio.get_cancelled_exc_class():
                sender_cancelled = True
                raise

    async def cancel_then_receive() -> None:
        while send.statistics().tasks_waiting_send == 0:
            await anyio.lowlevel.checkpoint()
        scope.cancel()
        with pytest.raises(WouldBlock):
            recv.receive_nowait()

    with send, recv:
        async with anyio.create_task_group() as tg:
            tg.start_soon(sender)
            tg.start_soon(cancel_then_receive)

    assert sender_cancelled


async def test_receive_nowait_skips_cancelled_sender_and_gets_next_live_sender() -> None:
    send, recv = create_memory_object_stream[str](0)
    scope1 = CancelScope()
    got: list[str] = []

    async def sender1() -> None:
        with scope1:
            await send.send("cancelled-item")

    async def sender2() -> None:
        while send.statistics().tasks_waiting_send < 1:
            await anyio.lowlevel.checkpoint()
        try:
            await send.send("live-item")
        except BrokenResourceError:
            pass

    async def cancel_and_receive() -> None:
        while send.statistics().tasks_waiting_send < 2:
            await anyio.lowlevel.checkpoint()
        scope1.cancel()
        try:
            got.append(recv.receive_nowait())
        finally:
            recv.close()

    with send, recv:
        async with anyio.create_task_group() as tg:
            tg.start_soon(sender1)
            tg.start_soon(sender2)
            tg.start_soon(cancel_and_receive)

    assert got == ["live-item"]
