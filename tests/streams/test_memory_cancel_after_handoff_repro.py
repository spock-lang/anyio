"""
Regression test: If a task blocked in MemoryObjectReceiveStream.receive() is
cancelled after send_nowait() already handed off an item to its receiver slot,
the item must not be silently dropped: it must be handed off to the next
uncancelled waiting receiver or re-queued at the head of the stream buffer.
"""
from __future__ import annotations

import asyncio

from anyio import EndOfStream, create_memory_object_stream


def test_asyncio_task_cancel_after_handoff_preserves_item_in_buffer() -> None:
    async def main() -> None:
        send, recv = create_memory_object_stream[str](10)
        received: list[str] = []

        async def receiver() -> None:
            received.append(await recv.receive())

        with send, recv:
            task = asyncio.create_task(receiver())
            while recv.statistics().tasks_waiting_receive == 0:
                await asyncio.sleep(0)

            # Hand off item to the parked receiver, then cancel the task before it resumes
            send.send_nowait("critical-message")
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

            send.close()
            while True:
                try:
                    received.append(recv.receive_nowait())
                except EndOfStream:
                    break

        assert received == ["critical-message"]

    asyncio.run(main())


def test_asyncio_task_cancel_after_handoff_forwards_to_second_receiver() -> None:
    async def main() -> None:
        send, recv = create_memory_object_stream[str](0)
        received_by_r2: list[str] = []

        async def receiver1() -> None:
            await recv.receive()

        async def receiver2() -> None:
            received_by_r2.append(await recv.receive())

        with send, recv:
            t1 = asyncio.create_task(receiver1())
            while recv.statistics().tasks_waiting_receive < 1:
                await asyncio.sleep(0)
            t2 = asyncio.create_task(receiver2())
            while recv.statistics().tasks_waiting_receive < 2:
                await asyncio.sleep(0)

            send.send_nowait("handoff-msg")
            t1.cancel()
            try:
                await t1
            except asyncio.CancelledError:
                pass
            await asyncio.wait_for(t2, timeout=1.0)

        assert received_by_r2 == ["handoff-msg"]

    asyncio.run(main())
