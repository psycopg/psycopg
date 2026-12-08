from __future__ import annotations

import os
import sys
import ctypes
from typing import NamedTuple
from pathlib import Path
from tempfile import TemporaryFile
from collections.abc import Iterator

import pytest

from .utils import check_libpq_version

try:
    from psycopg import pq
except ImportError:
    pq = None  # type: ignore


def pytest_report_header(config):
    try:
        from psycopg import pq
    except ImportError:
        return []

    return [
        f"libpq wrapper implementation: {pq.__impl__}",
        f"libpq used: {pq.version()}",
        f"libpq compiled: {pq.__build_version__}",
    ]


def pytest_configure(config):
    # register libpq marker
    config.addinivalue_line(
        "markers",
        "libpq(version_expr): run the test only with matching libpq"
        " (e.g. '>= 10', '< 9.6')",
    )


def pytest_runtest_setup(item):
    for m in item.iter_markers(name="libpq"):
        assert len(m.args) == 1

        if msg := check_libpq_version(pq.version(), m.args[0]):
            pytest.skip(msg)


@pytest.fixture
def libpq():
    """Return a ctypes wrapper to access the libpq."""
    try:
        from psycopg.pq.misc import find_libpq_full_path

        # Not available when testing the binary package
        if not (libname := _find_bundled_libpq()):
            libname = find_libpq_full_path()
        assert libname, "libpq libname not found"
        return ctypes.cdll.LoadLibrary(libname)
    except Exception as e:
        if pq.__impl__ == "binary":
            pytest.skip(f"can't load libpq for testing: {e}")
        else:
            raise


def _find_bundled_libpq() -> str | None:
    """Return the path of the libpq bundled with the pq implementation, if any.

    A repaired wheel (as the C one tested on Windows) uses its own copy of the
    libpq, with its own global state: the one found on the system is a
    different library, which wouldn't see, for instance, the hooks installed.
    """
    pkg = sys.modules[pq.PGconn.__module__.split(".")[0]]
    if not (fn := getattr(pkg, "__file__", None)):
        return None
    pkgdir = Path(fn).parent
    # The dirs used by auditwheel/delvewheel and by delocate
    for libdir in (pkgdir.parent / f"{pkgdir.name}.libs", pkgdir / ".dylibs"):
        for path in sorted(libdir.glob("libpq[-.]*")):
            return str(path.resolve())
    return None


@pytest.fixture
def setpgenv(monkeypatch):
    """Replace the PG* env vars with the vars provided."""

    def setpgenv_(env):
        ks = [k for k in os.environ if k.startswith("PG")]
        for k in ks:
            monkeypatch.delenv(k)

        if env:
            for k, v in env.items():
                monkeypatch.setenv(k, v)

    return setpgenv_


@pytest.fixture
def trace(libpq):
    if (pqver := pq.__build_version__) < 140000:
        pytest.skip(f"trace not available on libpq {pqver}")
    if sys.platform != "linux":
        pytest.skip(f"trace not available on {sys.platform}")

    yield Tracer()


class Tracer:
    def trace(self, conn):
        pgconn: pq.abc.PGconn

        if hasattr(conn, "exec_"):
            pgconn = conn
        elif hasattr(conn, "cursor"):
            pgconn = conn.pgconn
        else:
            raise Exception()

        return TraceLog(pgconn)


class TraceLog:
    def __init__(self, pgconn: pq.abc.PGconn):
        self.pgconn = pgconn
        self.tempfile = TemporaryFile(buffering=0)
        pgconn.trace(self.tempfile.fileno())
        pgconn.set_trace_flags(pq.Trace.SUPPRESS_TIMESTAMPS)

    def __del__(self):
        if self.pgconn.status == pq.ConnStatus.OK:
            self.pgconn.untrace()
        self.tempfile.close()

    def __iter__(self) -> Iterator[TraceEntry]:
        self.tempfile.seek(0)
        data = self.tempfile.read()
        yield from self._parse_entries(data)

    def _parse_entries(self, data: bytes) -> Iterator[TraceEntry]:
        for line in data.splitlines():
            direction, length, type, *content = line.split(b"\t")
            yield TraceEntry(
                direction=direction.decode(),
                length=int(length.decode()),
                type=type.decode(),
                # Note: the items encoding is not very solid: no escaped
                # backslash, no escaped quotes.
                # At the moment we don't need a proper parser.
                content=[content[0]] if content else [],
            )


class TraceEntry(NamedTuple):
    direction: str
    length: int
    type: str
    content: list[bytes]
