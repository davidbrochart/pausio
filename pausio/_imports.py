"""Opt-in import-time instrumentation for source packages."""

import sys
from collections.abc import Iterable
from importlib.abc import MetaPathFinder
from importlib.machinery import PathFinder, SourceFileLoader

from ._instrument import instrument_module


def _within(name: str, package: str) -> bool:
    return name == package or name.startswith(package + ".")


class _PausableLoader(SourceFileLoader):
    def get_code(self, fullname):
        filename = self.get_filename(fullname)
        # Compile from source so ordinary and instrumented imports cannot share a pyc.
        return instrument_module(self.get_data(filename), filename)


class _PausableFinder(MetaPathFinder):
    def __init__(self, package: str, exclude: tuple[str, ...]) -> None:
        self.package = package
        self.exclude = exclude

    def matches(self, fullname: str) -> bool:
        return _within(fullname, self.package) and not any(
            _within(fullname, excluded) for excluded in self.exclude
        )

    def find_spec(self, fullname, path=None, target=None):
        if not self.matches(fullname):
            return None
        spec = PathFinder.find_spec(fullname, path, target)
        if spec is not None and type(spec.loader) is SourceFileLoader:
            spec.loader = _PausableLoader(fullname, spec.loader.path)
            return spec
        return None


def instrument_package(package: str, *, exclude: Iterable[str] = ()) -> None:
    """Instrument the named package's Python source modules on first import."""
    excluded = (exclude,) if isinstance(exclude, str) else tuple(exclude)
    finder = _PausableFinder(package, excluded)
    for existing in sys.meta_path:
        if isinstance(existing, _PausableFinder) and existing.package == package:
            if existing.exclude != excluded:
                raise ValueError(f"{package!r} already has a different exclusion list")
            return

    for name in tuple(sys.modules):
        if finder.matches(name):
            raise RuntimeError(f"register instrumentation before importing {name!r}")

    sys.meta_path.insert(sys.meta_path.index(PathFinder), finder)
