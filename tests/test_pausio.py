import anyio
import pytest
from anyio import sleep as nap

import pausio
from pausio import pausable, sleep

pytestmark = pytest.mark.anyio


@pausable
async def worker(entered, advance, steps, *, limit=3):
    entered.set()
    await advance.wait()
    for index in range(limit):
        steps.append(index)
    return len(steps)


@pausable
async def cancellable(entered, advance, steps):
    try:
        entered.set()
        await advance.wait()
        steps.append("advanced")
        await anyio.sleep_forever()
    finally:
        steps.append("cleanup")

async def test_pause_before_start_and_between_statements():
    entered = anyio.Event()
    advance = anyio.Event()
    steps = []
    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(worker, entered, advance, steps))
            task.pause()
            await anyio.wait_all_tasks_blocked()
            assert not entered.is_set()

            task.resume()
            await entered.wait()
            task.pause()
            advance.set()
            await anyio.wait_all_tasks_blocked()
            assert steps == []

            task.resume()
            task.pause()
            await anyio.wait_all_tasks_blocked()
            assert steps == []

            task.resume()
            assert await task == 3
            assert steps == [0, 1, 2]


async def test_pause_inside_loop_body():
    entered = anyio.Event()
    advance = anyio.Event()
    steps = []

    @pausable
    async def loop():
        for index in range(2):
            if index == 0:
                entered.set()
                await advance.wait()
            steps.append(index)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(loop))
            await entered.wait()
            task.pause()
            advance.set()
            await anyio.wait_all_tasks_blocked()
            assert steps == []
            task.resume()
            await task
            assert steps == [0, 1]


async def test_cancel_while_paused_runs_cleanup():
    entered = anyio.Event()
    advance = anyio.Event()
    steps = []
    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(cancellable, entered, advance, steps))
            await entered.wait()
            task.pause()
            advance.set()
            await anyio.wait_all_tasks_blocked()
            assert steps == []

            task.handle.cancel()
            await task.handle.wait()
            with pytest.raises(anyio.TaskCancelled):
                await task
            assert steps == ["cleanup"]


async def test_wrap_handle_from_start():
    advance = anyio.Event()
    steps = []

    @pausable
    async def ready_worker(*, task_status):
        task_status.started("ready")
        await advance.wait()
        steps.append("finished")
        return 42

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            handle = await group.start(ready_worker, return_handle=True)
            task = pausable(handle)
            assert task.handle is handle
            assert handle.start_value == "ready"

            task.pause()
            advance.set()
            await anyio.wait_all_tasks_blocked()
            assert steps == []

            pausable(handle).resume()
            assert await task == 42


async def test_reject_handle_from_undecorated_function():
    async def ordinary_worker():
        return 42

    async with anyio.create_task_group() as group:
        handle = group.start_soon(ordinary_worker)
        with pytest.raises(TypeError, match="@pausable"):
            pausable(handle)
        assert await handle == 42


def test_sleep_preserves_exact_remaining_time():
    from trio.testing import MockClock

    clock = MockClock()

    async def scenario():
        finished = anyio.Event()

        @pausable
        async def sleeper():
            await sleep(10)
            finished.set()

        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(sleeper))
            await anyio.wait_all_tasks_blocked()
            clock.jump(3)
            task.pause()
            await anyio.wait_all_tasks_blocked()
            clock.jump(100)
            task.resume()
            await anyio.wait_all_tasks_blocked()
            clock.jump(6)
            await anyio.wait_all_tasks_blocked()
            assert not finished.is_set()
            clock.jump(1)
            await anyio.wait_all_tasks_blocked()
            assert finished.is_set()

    anyio.run(scenario, backend="trio", backend_options={"clock": clock})


@pytest.mark.parametrize("kind", ["qualified", "alias", "forever", "nested"])
async def test_sleep_interrupts_and_restarts_the_timer(monkeypatch, kind):
    started = anyio.Event()
    restarted = anyio.Event()
    finish = anyio.Event()
    delays = []

    async def timer(delay):
        delays.append(delay)
        if len(delays) == 1:
            started.set()
            await anyio.sleep_forever()
        restarted.set()
        await finish.wait()

    monkeypatch.setattr(pausio, "_anyio_sleep", timer)

    @pausable
    async def sleeper():
        if kind == "qualified":
            await anyio.sleep(60)
        elif kind == "alias":
            await nap(60)
        elif kind == "nested":
            async def helper():
                await anyio.sleep(60)

            await helper()
        else:
            await anyio.sleep_forever()

    original_delay = float("inf") if kind == "forever" else 60

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(sleeper))
            await started.wait()
            task.pause()
            await anyio.wait_all_tasks_blocked()
            assert delays == [original_delay]
            task.resume()
            await restarted.wait()
            assert 0 < delays[1] <= original_delay
            finish.set()
            await task


async def test_cancel_during_paused_sleep():
    @pausable
    async def sleeper():
        await sleep(60)

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(sleeper))
            await anyio.wait_all_tasks_blocked()
            task.pause()
            await anyio.wait_all_tasks_blocked()
            task.handle.cancel()
            with pytest.raises(anyio.TaskCancelled):
                await task


async def test_sleep_rewrite_preserves_shadowed_name():
    async def sleep(value):
        return value

    @pausable
    async def worker():
        return await sleep("original")

    async with anyio.create_task_group() as group:
        assert await group.start_soon(worker) == "original"


async def test_nested_function_can_be_paused_independently():
    entered = anyio.Event()
    proceed = anyio.Event()
    steps = []

    @pausable
    async def parent():
        async def child():
            entered.set()
            await proceed.wait()
            steps.append("child")

        async with anyio.create_task_group() as group:
            handle = pausable(group.start_soon(child))
            await entered.wait()
            handle.pause()
            proceed.set()
            await anyio.wait_all_tasks_blocked()
            steps.append("parent")
            handle.resume()
            await handle

    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            await group.start_soon(parent)
    assert steps == ["parent", "child"]
