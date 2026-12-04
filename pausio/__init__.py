"""Cooperative task pausing for AnyIO."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Coroutine, Generator
from contextlib import asynccontextmanager
from contextvars import ContextVar
from functools import wraps
from inspect import iscoroutinefunction, isfunction
from sys import exc_info
from typing import Any, Generic, Literal, ParamSpec, TypeVar, overload
from weakref import WeakKeyDictionary, WeakSet

from anyio import (
    CancelScope,
    Event,
    TaskHandle,
    current_time,
    get_cancelled_exc_class,
    get_current_task,
)
from anyio import create_task_group as _create_task_group
from anyio import sleep as _anyio_sleep
from anyio import sleep_forever as _anyio_sleep_forever
from anyio.abc import TaskGroup as _AnyIOTaskGroup
from anyio.lowlevel import checkpoint as _yield_to_scheduler

from ._instrument import instrument
from ._imports import instrument_package as instrument_package

__all__ = [
    "PausableTask",
    "PausableTaskGroup",
    "checkpoint",
    "create_task_group",
    "instrument_package",
    "pausable",
    "sleep",
]

P = ParamSpec("P")
T = TypeVar("T")
S = TypeVar("S")


class _PauseGate:
    event: Event | None = None
    sleep_scope: CancelScope | None = None
    sleep_interrupted_at: float | None = None
    task_paused = False
    group_paused = False

    def set_task_paused(self, paused: bool) -> None:
        self.task_paused = paused
        self._update()

    def set_group_paused(self, paused: bool) -> None:
        self.group_paused = paused
        self._update()

    def _update(self) -> None:
        if self.task_paused or self.group_paused:
            if self.event is None:
                self.event = Event()
                if self.sleep_scope is not None and not self.sleep_scope.cancel_called:
                    self.sleep_interrupted_at = current_time()
                    self.sleep_scope.cancel()
        elif self.event is not None:
            self.event.set()
            self.event = None

    async def wait(self) -> None:
        # A new pause can replace the event before a woken task runs.
        while self.event is not None:
            await self.event.wait()


_current_gate: ContextVar[tuple[int, _PauseGate] | None] = ContextVar(
    "pausio_current_gate", default=None
)
_gates: WeakKeyDictionary[Coroutine[Any, Any, Any], _PauseGate] = WeakKeyDictionary()
_original_anyio_sleep = _anyio_sleep
_wrapped_functions: WeakSet[Callable[..., Any]] = WeakSet()


class PausableTask(Generic[T, S]):
    """A pause gate paired with an AnyIO task handle."""

    def __init__(self, handle: TaskHandle[T, S], gate: _PauseGate) -> None:
        self._handle = handle
        self._gate = gate

    @property
    def handle(self) -> TaskHandle[T, S]:
        """The native AnyIO handle for cancellation, status and results."""
        return self._handle

    def pause(self) -> None:
        """Request suspension at the task's next checkpoint."""
        self._gate.set_task_paused(True)

    def resume(self) -> None:
        """Release the pause so the task can continue."""
        self._gate.set_task_paused(False)

    def __await__(self) -> Generator[Any, Any, T]:
        return self._handle.__await__()


class PausableTaskGroup:
    """An AnyIO task group whose members can be paused together."""

    def __init__(self, group: _AnyIOTaskGroup) -> None:
        self._group = group
        self._members: WeakSet[_PauseGate] = WeakSet()
        self._paused = False

    @property
    def cancel_scope(self) -> CancelScope:
        return self._group.cancel_scope

    def pause(self) -> None:
        """Request suspension of current and newly started members."""
        self._set_paused(True)

    def resume(self) -> None:
        """Release the group pause on every member."""
        self._set_paused(False)

    def _set_paused(self, paused: bool) -> None:
        self._paused = paused
        for gate in self._members:
            gate.set_group_paused(paused)

    def _register(
        self, func: Callable[P, Coroutine[Any, Any, T]]
    ) -> Callable[P, Coroutine[Any, Any, T]]:
        @wraps(func)
        def prepare(*args: P.args, **kwargs: P.kwargs) -> Coroutine[Any, Any, T]:
            coro = func(*args, **kwargs)
            if not isinstance(coro, Coroutine):
                raise TypeError("expected an instrumented coroutine function")
            try:
                gate = _gates[coro]
            except KeyError:
                coro.close()
                raise TypeError("expected an instrumented coroutine function") from None
            self._members.add(gate)
            gate.set_group_paused(self._paused)
            return coro

        return prepare

    def start_soon(
        self, func: Callable[..., Coroutine[Any, Any, T]], /, *args: object,
        name: object = None,
    ) -> PausableTask[T, None]:
        """Schedule an instrumented worker and return its pausable handle."""
        return pausable(self._group.start_soon(self._register(func), *args, name=name))

    @overload
    async def start(
        self, func: Callable[..., Coroutine[Any, Any, T]], /, *args: object,
        name: object = None, return_handle: Literal[False] = False,
    ) -> Any: ...

    @overload
    async def start(
        self, func: Callable[..., Coroutine[Any, Any, T]], /, *args: object,
        name: object = None, return_handle: Literal[True],
    ) -> PausableTask[T, Any]: ...

    async def start(
        self, func: Callable[..., Coroutine[Any, Any, T]], /, *args: object,
        name: object = None, return_handle: bool = False,
    ) -> Any:
        """Wait for readiness and return its value or a pausable handle."""
        handle = await self._group.start(
            self._register(func), *args, name=name, return_handle=True
        )
        return pausable(handle) if return_handle else handle.start_value


@asynccontextmanager
async def create_task_group() -> AsyncIterator[PausableTaskGroup]:
    """Create a task group with shared pause and resume controls."""
    async with _create_task_group() as group:
        yield PausableTaskGroup(group)


def _task_gate() -> _PauseGate | None:
    current = _current_gate.get()
    # Child tasks inherit context variables, but own their scheduling.
    if current is not None and current[0] == get_current_task().id:
        return current[1]
    return None


async def checkpoint() -> None:
    """Yield to AnyIO and honor the current task's pause request."""
    await _yield_to_scheduler()
    gate = _task_gate()
    if gate is not None:
        await gate.wait()


async def sleep(delay: float) -> None:
    """Sleep for the given number of seconds while the task is unpaused."""
    gate = _task_gate()
    if gate is None:
        await _anyio_sleep(delay)
        return

    while True:
        await gate.wait()
        started = current_time()
        try:
            with CancelScope() as scope:
                gate.sleep_scope = scope
                await _anyio_sleep(delay)
            interrupted_at = gate.sleep_interrupted_at
        finally:
            gate.sleep_scope = None
            gate.sleep_interrupted_at = None

        if interrupted_at is None:
            return
        delay = max(0.0, delay - (interrupted_at - started))


async def _sleep_forever() -> None:
    await sleep(float("inf"))


def _resolve_sleep(target: Any) -> Any:
    if target is _original_anyio_sleep:
        return sleep
    if target is _anyio_sleep_forever:
        return _sleep_forever
    return target


async def _statement_checkpoint() -> None:
    # Let synchronous cleanup finish while cancellation is unwinding the stack.
    if not isinstance(exc_info()[1], get_cancelled_exc_class()):
        await checkpoint()


@overload
def pausable(func: TaskHandle[T, S], /) -> PausableTask[T, S]: ...


@overload
def pausable(
    func: Callable[P, Coroutine[Any, Any, T]], /
) -> Callable[P, Coroutine[Any, Any, T]]: ...


def pausable(
    func: Callable[P, Coroutine[Any, Any, T]] | TaskHandle[T, S], /
) -> Callable[P, Coroutine[Any, Any, T]] | PausableTask[T, S]:
    """Instrument an async function, or add pause control to its task handle."""
    if isinstance(func, TaskHandle):
        try:
            gate = _gates[func.coro]
        except KeyError:
            raise TypeError("the task handle must come from a @pausable function") from None
        return PausableTask(func, gate)

    if isfunction(func) and func in _wrapped_functions:
        return func
    if not iscoroutinefunction(func):
        raise TypeError("@pausable requires an async function")
    transformed = instrument(func, _statement_checkpoint, _resolve_sleep, _wrap_nested)
    return _wrap_coroutine(func, transformed)


def _wrap_nested(func: Callable[..., Any]) -> Callable[..., Any]:
    if iscoroutinefunction(func):
        return _wrap_coroutine(func, func)
    return func


def _wrap_coroutine(
    func: Callable[P, Coroutine[Any, Any, T]],
    transformed: Callable[P, Coroutine[Any, Any, T]],
) -> Callable[P, Coroutine[Any, Any, T]]:
    @wraps(func)
    def create_coroutine(*args: P.args, **kwargs: P.kwargs) -> Coroutine[Any, Any, T]:
        gate = _PauseGate()

        async def run() -> T:
            if _task_gate() is not None:
                # Direct awaits run in the calling task and share its controls.
                return await transformed(*args, **kwargs)
            token = _current_gate.set((get_current_task().id, gate))
            try:
                return await transformed(*args, **kwargs)
            finally:
                _current_gate.reset(token)

        coro = run()
        _gates[coro] = gate
        return coro

    _wrapped_functions.add(create_coroutine)
    return create_coroutine
