import anyio
import pytest

from pausio import create_task_group, pausable

pytestmark = pytest.mark.anyio


@pausable
async def worker(entered, advance):
    entered.set()
    await advance.wait()
    return 42


@pausable
async def ready_worker(*, task_status):
    task_status.started("ready")
    return 42


async def test_group_and_individual_pause_are_independent():
    first_entered, second_entered, advance = (anyio.Event() for _ in range(3))
    with anyio.fail_after(5):
        async with create_task_group() as group:
            first = group.start_soon(worker, first_entered, advance)
            second = group.start_soon(worker, second_entered, advance)
            await first_entered.wait()
            await second_entered.wait()

            first.pause()
            group.pause()
            second.resume()
            advance.set()
            await anyio.wait_all_tasks_blocked()
            assert first.handle.status is anyio.TaskHandle.Status.PENDING
            assert second.handle.status is anyio.TaskHandle.Status.PENDING

            group.resume()
            assert await second == 42
            assert first.handle.status is anyio.TaskHandle.Status.PENDING
            first.resume()
            assert await first == 42


async def test_new_workers_wait_while_group_is_paused():
    entered, advance, starting, ready = (anyio.Event() for _ in range(4))

    with anyio.fail_after(5):
        async with create_task_group() as group:
            async def start_and_check_readiness():
                starting.set()
                task = await group.start(ready_worker, return_handle=True)
                assert task.handle.start_value == "ready"
                assert await task == 42
                ready.set()

            async with anyio.create_task_group() as controller:
                group.pause()
                task = group.start_soon(worker, entered, advance)
                controller.start_soon(start_and_check_readiness)
                await starting.wait()
                await anyio.wait_all_tasks_blocked()
                assert not entered.is_set()
                assert not ready.is_set()

                group.resume()
                advance.set()
                assert await task == 42
                await ready.wait()
                assert await group.start(ready_worker) == "ready"


async def test_cancel_group_while_paused():
    entered, advance = anyio.Event(), anyio.Event()
    with anyio.fail_after(5):
        async with create_task_group() as group:
            group.pause()
            task = group.start_soon(worker, entered, advance)
            await anyio.wait_all_tasks_blocked()
            group.cancel_scope.cancel()

        with pytest.raises(anyio.TaskCancelled):
            await task
        assert not entered.is_set()
