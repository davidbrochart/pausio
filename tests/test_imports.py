import importlib
import py_compile
import sys
from textwrap import dedent

import anyio
import pytest

from pausio import instrument_package, pausable


@pytest.fixture
def example_package(tmp_path, monkeypatch):
    name = "pausio_example_package"
    package = tmp_path / name
    package.mkdir()
    (package / "__init__.py").write_text(
        dedent('''\
            """Example package."""
            from __future__ import annotations
            from .child import child

            async def parent(entered, proceed, steps):
                await child(entered, proceed, steps)

            class Worker:
                async def run(self):
                    return 42

            async def items():
                yield 42
            '''),
        encoding="utf-8",
    )
    child_source = package / "child.py"
    child_source.write_text(
        dedent("""\
            async def child(entered, proceed, steps):
                entered.set()
                await proceed.wait()
                steps.append("child")
            """),
        encoding="utf-8",
    )
    py_compile.compile(str(child_source), doraise=True)
    (package / "excluded.py").write_text(
        "async def worker():\n    return 'excluded'\n", encoding="utf-8"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "meta_path", list(sys.meta_path))
    yield name
    for module in tuple(sys.modules):
        if module == name or module.startswith(name + "."):
            del sys.modules[module]


@pytest.mark.anyio
async def test_package_instruments_functions_across_modules(example_package):
    instrument_package(example_package)
    package = importlib.import_module(example_package)
    assert package.__doc__ == "Example package."
    assert [item async for item in package.items()] == [42]

    entered = anyio.Event()
    proceed = anyio.Event()
    steps = []
    with anyio.fail_after(5):
        async with anyio.create_task_group() as group:
            task = pausable(group.start_soon(package.parent, entered, proceed, steps))
            await entered.wait()
            task.pause()
            proceed.set()
            await anyio.wait_all_tasks_blocked()
            assert steps == []
            task.resume()
            await task
            assert steps == ["child"]

            method = pausable(group.start_soon(package.Worker().run))
            assert await method == 42


@pytest.mark.anyio
async def test_excluded_module_is_loaded_normally(example_package):
    excluded = f"{example_package}.excluded"
    instrument_package(example_package, exclude=[excluded])
    module = importlib.import_module(excluded)
    async with anyio.create_task_group() as group:
        handle = group.start_soon(module.worker)
        with pytest.raises(TypeError, match="@pausable"):
            pausable(handle)
        assert await handle == "excluded"


def test_registration_requires_an_unimported_package(example_package):
    importlib.import_module(example_package)
    with pytest.raises(RuntimeError, match="before importing"):
        instrument_package(example_package)
