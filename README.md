# pausio

`pausio` adds cooperative pause and resume to AnyIO tasks. It requires AnyIO
4.14 or newer and works with its asyncio and Trio backends.

```python
import anyio

from pausio import pausable


@pausable
async def worker(ready, proceed):
    ready.set()
    await proceed.wait()
    return 42


async def main():
    ready = anyio.Event()
    proceed = anyio.Event()
    async with anyio.create_task_group() as group:
        task = pausable(group.start_soon(worker, ready, proceed))
        await ready.wait()
        task.pause()
        proceed.set()
        await anyio.wait_all_tasks_blocked()
        task.resume()
        print(await task)


anyio.run(main)
```

Schedule a decorated function using AnyIO as usual and pass the returned
handle to `pausable(handle)` for a `PausableTask`. Await the wrapper for its
result, or access
`task.handle` for AnyIO's native task handle, including `cancel()`,
`status`, and `wait()`.

For a worker that accepts `task_status` and calls `task_status.started()`,
use `task = pausable(await group.start(worker, return_handle=True))`.
The readiness value is available as `task.handle.start_value`.

The decorator needs access to the function's Python source. It inserts a
checkpoint before each executable statement in the function body, including
inside loops, branches, and exception handlers. Expressions, comprehensions,
and functions called by the decorated body run at their usual granularity.
You can add `await checkpoint()` in an async helper to make that helper honor
the calling task's pause request too.

The inserted checkpoints are scheduling and cancellation points. A pause can
hold a lock or another resource if the decorated function acquired it before
reaching a checkpoint. Pending I/O and independently started child tasks
continue according to their own scheduling. Resume or cancel a paused task
before waiting for its task group to exit normally.

## Pause-aware sleep

Inside a decorated function, calls to `anyio.sleep()` and
`anyio.sleep_forever()` automatically honor pauses. If a pause interrupts a
timed sleep, it waits for resume and then sleeps for the remaining time.
Direct imports and aliases work too. Nested async functions are instrumented
automatically. A direct await shares the calling task's pause state. When
you start a nested function as a separate AnyIO task, wrap its handle with
`pausable(handle)` to control it independently. Use `from pausio import sleep`
in external helpers that need pause-aware timing when called by a decorated task.

## Pause a task group

Use `pausio.create_task_group()` to control a group of instrumented workers.
Its `start_soon()` returns a pausable handle directly. Its `start()` returns
the readiness value by default, or a pausable handle with `return_handle=True`.

```python
from pausio import create_task_group

async with create_task_group() as group:
    task = group.start_soon(worker, ready, proceed)
    await ready.wait()
    group.pause()
    proceed.set()
    group.resume()
    print(await task)
```

Group and individual pauses are independent. Workers added while the group
is paused wait before running their bodies. If you call `await group.start()`
while paused, another task must resume the group before the worker can signal
readiness. Resume or cancel the group before waiting for it to exit normally.

## Instrument a package

Register the package before importing it to make its coroutine functions
pausable without adding decorators to the source files.

```python
from pausio import instrument_package

instrument_package("my_app", exclude=["my_app.transport"])
import my_app
```

The hook covers Python source modules loaded from the filesystem under the
named package. Each exclusion is a fully qualified module or subpackage name.
Async generators are skipped. Use `pausable(handle)` to control a task as usual.

## Tests

```sh
python -m pip install -e '.[test]'
python -m pytest
```
