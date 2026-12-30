"""
Tests for the state shared between threads using separate connections.

Threads using different connections still share the global adapters map, the
types registry, several caches, the lazily initialised globals.
"""

import sys
import threading
import subprocess as sp

import pytest

import psycopg
from psycopg import pq
from psycopg.adapt import AdaptersMap, Dumper, Loader, PyFormat
from psycopg.types import TypeInfo
from psycopg.types.string import StrDumper, TextLoader

from .utils import run_threads

pytestmark = pytest.mark.free_threading

NTHREADS = 8  # default of run_threads()

# Oids not used by any type
OID = 1_000_000
ARRAY_OID = 2_000_000


# Cold start
#
# Each of these scripts runs in a new process, so that the threads race to
# use for the first time caches and lazily initialised objects.

COLD_SCRIPT = """\
import threading
from concurrent.futures import ThreadPoolExecutor

import psycopg
from psycopg import pq

NTHREADS = {nthreads}
barrier = threading.Barrier(NTHREADS)

{setup}

def roundtrip(conn, values, cast=""):
    for fmt in "tb":
        for binary in (False, True):
            cur = conn.cursor(binary=binary)
            ph = ", ".join([f"%{{fmt}}{{cast}}"] * len(values))
            cur.execute(f"select {{ph}}", values)
            rec = cur.fetchone()
            assert list(rec) == list(values), f"{{rec}} != {{values}}"

def worker(i):
    barrier.wait()
    with psycopg.connect({dsn!r}, autocommit=True) as conn:
        barrier.wait()
        work(conn, i)

with ThreadPoolExecutor(max_workers=NTHREADS) as tpe:
    futures = [tpe.submit(worker, i) for i in range(NTHREADS)]
    for f in futures:
        f.result()
"""

cold_cases = {}

cold_cases["connect"] = """
def work(conn, i):
    assert conn.execute("select 1").fetchone() == (1,)
"""

cold_cases["uuid"] = """
from uuid import UUID

def work(conn, i):
    roundtrip(conn, [UUID("12345678123456781234567812345678")])
"""

cold_cases["numeric"] = """
import enum
from decimal import Decimal

class MyEnum(enum.IntEnum):
    FOO = 42

def work(conn, i):
    roundtrip(conn, [1, -1, 2**40, 10**20, -(10**30), 1.5, True])
    roundtrip(conn, [Decimal("1.5"), Decimal("-1e100"), Decimal("123456789.0000")])
    assert conn.execute("select %s", [MyEnum.FOO]).fetchone() == (42,)
    assert conn.execute("select 'nan'::numeric").fetchone()[0].is_nan()
    with pytest_raises(psycopg.DataError):
        conn.execute("select %b", [10 ** 200_000])
"""

cold_cases["load_caches"] = """
import struct
from decimal import Decimal
from psycopg.adapt import PyFormat, Transformer

# Values filling the module caches of the loaders, with no round trip to
# narrow the race: a decimal context for each precision, a timezone for each
# offset.
dumper = Transformer().get_dumper(Decimal(1), PyFormat.BINARY)
numerics = [
    dumper.dump(Decimal(f"1e{w}") + Decimal(f"1e-{s}"))
    for w in range(0, 120, 4)
    for s in range(1, 40, 3)
]
timetzs = [struct.pack("!qi", 0, off) for off in range(-50400, 50401, 900)]

def work(conn, i):
    tx = Transformer(conn)
    loader = tx.get_loader(conn.adapters.types["numeric"].oid, pq.Format.BINARY)
    for data in numerics:
        loader.load(data)
    loader = tx.get_loader(conn.adapters.types["timetz"].oid, pq.Format.BINARY)
    for data in timetzs:
        loader.load(data)
"""

cold_cases["array"] = """
from decimal import Decimal

def work(conn, i):
    roundtrip(conn, [[1, 2, 3], [[1, 2], [3, 4]], [2**40, None]])
    roundtrip(conn, [["foo", "bar"], [["a"], ["b"]], []], "::text[]")
    roundtrip(conn, [[Decimal(1), Decimal("2.5")], [1.5, 2.5], [True, False]])
"""

cold_cases["datetime"] = """
import datetime as dt
from zoneinfo import ZoneInfo

def work(conn, i):
    conn.execute("set timezone to 'Europe/Rome'")
    tz = ZoneInfo("Europe/Rome")
    roundtrip(
        conn,
        [
            dt.date(2026, 1, 2),
            dt.time(10, 20, 30),
            dt.datetime(2026, 1, 2, 3, 4, 5, 6),
            dt.datetime(2026, 1, 2, 3, 4, 5, 6, tzinfo=tz),
            dt.timedelta(days=1, seconds=2),
        ],
    )
"""

cold_cases["net"] = """
import ipaddress as ip

def work(conn, i):
    roundtrip(
        conn,
        [
            ip.ip_address("192.168.0.1"),
            ip.ip_address("::1"),
            ip.ip_interface("192.168.0.1/24"),
            ip.ip_interface("::1/64"),
        ],
    )
    roundtrip(conn, [ip.ip_network("10.0.0.0/8"), ip.ip_network("fe80::/10")])
"""

cold_cases["json"] = """
from psycopg.types.json import Json, Jsonb

def work(conn, i):
    obj = {"foo": [1, 2.5, None, "bar"]}
    for wrapper in (Json, Jsonb):
        for fmt in "tb":
            for binary in (False, True):
                cur = conn.cursor(binary=binary)
                cur.execute(f"select %{fmt}", [wrapper(obj)])
                assert cur.fetchone()[0] == obj
"""

cold_cases["range"] = """
from psycopg.types.range import Range, RangeInfo, register_range
from psycopg.types.multirange import Multirange

def work(conn, i):
    roundtrip(conn, [Range(1, 10), Range(None, 10), Range(empty=True)], "::int4range")
    info = RangeInfo.fetch(conn, "ft_range")
    register_range(info, conn)
    roundtrip(conn, [Range("a", "b", "[]")], "::ft_range")
    roundtrip(conn, [Multirange([Range(1, 5), Range(10, 15)])], "::int4multirange")
"""

cold_cases["text"] = """
def work(conn, i):
    roundtrip(conn, ["foo", "", "€"], "::text")
    roundtrip(conn, [b"foo", b"", bytes(range(256))])
    conn.execute("set client_encoding to latin9")
    roundtrip(conn, ["foo", "", "€"], "::text")
"""

cold_cases["rows"] = """
from dataclasses import dataclass
from psycopg import rows

@dataclass
class Point:
    x: int
    y: int

def work(conn, i):
    query = "select 10 as x, 20 as y"
    rec = conn.cursor(row_factory=rows.namedtuple_row).execute(query).fetchone()
    assert (rec.x, rec.y) == (10, 20)
    rec = conn.cursor(row_factory=rows.dict_row).execute(query).fetchone()
    assert rec == {"x": 10, "y": 20}
    rec = conn.cursor(row_factory=rows.class_row(Point)).execute(query).fetchone()
    assert rec == Point(10, 20)
    rec = conn.cursor(row_factory=rows.scalar_row).execute(query).fetchone()
    assert rec == 10
"""

cold_cases["composite"] = """
from psycopg.types.composite import CompositeInfo, register_composite

def work(conn, i):
    info = CompositeInfo.fetch(conn, "ft_comp")
    register_composite(info, conn)
    obj = info.python_type("foo", 10, 1.5)
    roundtrip(conn, [obj, info.python_type(None, None, None)])
    roundtrip(conn, [[obj, obj]])
"""

cold_cases["enum"] = """
import enum
from psycopg.types.enum import EnumInfo, register_enum

class PureTestEnum(enum.Enum):
    FOO = enum.auto()
    BAR = enum.auto()
    BAZ = enum.auto()

def work(conn, i):
    info = EnumInfo.fetch(conn, "ft_enum")
    register_enum(info, conn, PureTestEnum)
    roundtrip(conn, list(PureTestEnum))
    roundtrip(conn, [list(PureTestEnum)])
"""

cold_cases["errors"] = """
from psycopg import errors as e

def work(conn, i):
    with pytest_raises(e.UndefinedTable) as ex:
        conn.execute("select * from nonexistent_table")
    assert ex[0].sqlstate == "42P01"
    assert ex[0].diag.severity
    with pytest_raises(e.DivisionByZero):
        conn.execute("select 1/0")
    with pytest_raises(e.lookup("42601")):
        conn.execute("wat")
    with pytest_raises(e.ProgrammingError):
        conn.execute("select %s", [object()])
"""

cold_cases["query"] = """
from psycopg import sql

def work(conn, i):
    for _ in range(10):
        cur = conn.execute(
            "select %(a)s::int, %(b)s::text, %(a)s::int", {"a": 1, "b": "x"}
        )
        assert cur.fetchone() == (1, "x", 1)
        cur = conn.execute("select %s::int", [1], prepare=True)
        assert cur.fetchone() == (1,)

    query = sql.SQL("select {}, {}, {} as {}").format(
        sql.Literal(10), sql.Literal("foo"), sql.Literal(None), sql.Identifier("x")
    )
    assert conn.execute(query).fetchone() == (10, "foo", None)

    cur = psycopg.ClientCursor(conn)
    assert cur.mogrify("select %s, %s", [1, "foo"]) == "select 1, 'foo'"
    assert cur.execute("select %s, %s", [1, "foo"]).fetchone() == (1, "foo")
"""

cold_cases["copy"] = """
import datetime as dt

def work(conn, i):
    records = [(n, f"foo{n}", dt.date(2026, 1, 1), None) for n in range(100)]
    types = ["int4", "text", "date", "numeric"]
    conn.execute(
        "create temp table testcopy (a int4, b text, c date, d numeric)"
    )
    cur = conn.cursor()
    for fmt in ("text", "binary"):
        with cur.copy(f"copy testcopy from stdin (format {fmt})") as copy:
            copy.set_types(types)
            for rec in records:
                copy.write_row(rec)

        with cur.copy(f"copy testcopy to stdout (format {fmt})") as copy:
            copy.set_types(types)
            assert list(copy.rows()) == records

        conn.execute("truncate testcopy")
"""

cold_cases["pipeline"] = """
def work(conn, i):
    with conn.pipeline():
        curs = [conn.execute("select %s::int", [n]) for n in range(10)]
        cur = conn.cursor()
        cur.executemany("select %s::int", [(n,) for n in range(10)], returning=True)

    assert [c.fetchone() for c in curs] == [(n,) for n in range(10)]
    assert [r for _ in cur.results() for r in cur] == [(n,) for n in range(10)]
"""

cold_cases["pool"] = """
from psycopg_pool import ConnectionPool

pool = ConnectionPool(DSN, min_size=2, max_size=4, open=False)

def work(conn, i):
    pool.open()
    for n in range(20):
        with pool.connection() as pconn:
            assert pconn.execute("select %s::int", [n]).fetchone() == (n,)
    if i == 0:
        pool.wait()
        assert pool.get_stats()["pool_size"] >= 2

import atexit
atexit.register(pool.close)
"""

# Marks to skip the cases if a feature is not available.
cold_marks: dict[str, list[pytest.MarkDecorator]] = {case: [] for case in cold_cases}
cold_marks["pipeline"].append(pytest.mark.pipeline)
cold_marks["copy"].append(pytest.mark.pgbouncer_skip("temp tables"))

COLD_SETUP = """\
from contextlib import contextmanager

DSN = {dsn!r}

@contextmanager
def pytest_raises(cls):
    rv = []
    try:
        yield rv
    except cls as ex:
        rv.append(ex)
    else:
        raise AssertionError(f"{{cls.__name__}} not raised")
"""


@pytest.fixture(scope="session")
def cold_types(svcconn):
    from .fix_crdb import is_crdb

    if is_crdb(svcconn):
        return

    svcconn.execute("""
        drop type if exists ft_comp cascade;
        drop type if exists ft_enum cascade;
        drop type if exists ft_range cascade;
        create type ft_comp as (foo text, bar int8, baz float8);
        create type ft_enum as enum ('FOO', 'BAR', 'BAZ');
        create type ft_range as range (subtype = text, collation = "C");
        """)


@pytest.mark.slow
@pytest.mark.subprocess
@pytest.mark.crdb("skip", reason="the scripts use PostgreSQL types and adapters")
@pytest.mark.parametrize(
    "case",
    [pytest.param(case, marks=cold_marks[case]) for case in cold_cases],
)
def test_cold_start(dsn, case, cold_types):
    setup = COLD_SETUP.format(dsn=dsn) + cold_cases[case]
    script = COLD_SCRIPT.format(dsn=dsn, nthreads=NTHREADS, setup=setup)
    sp.run([sys.executable, "-c", script], check=True)


# Adapters maps
#
# The maps are copy-on-write: a map shares its state with the maps created
# from it until one of them is modified.


def make_dumper(i):
    return type(f"Dumper{i}", (StrDumper,), {})


def make_class(i):
    return type(f"Class{i}", (), {})


@pytest.mark.slow
@pytest.mark.parametrize("own", [True, False])
def test_register_dumper_concurrent(own):
    classes = [make_class(i) for i in range(NTHREADS)]
    dumpers = [make_dumper(i) for i in range(NTHREADS)]

    for _ in range(200):
        amap = AdaptersMap(psycopg.adapters)
        if own:
            amap.register_dumper(str, StrDumper)

        run_threads(lambda i: amap.register_dumper(classes[i], dumpers[i]))

        for i in range(NTHREADS):
            assert amap.get_dumper(classes[i], PyFormat.AUTO) is dumpers[i]
            assert amap.get_dumper(classes[i], PyFormat.TEXT) is dumpers[i]


@pytest.mark.slow
def test_register_loader_concurrent():
    class MyLoader(Loader):
        def load(self, data):
            return data

    loaders = [type(f"Loader{i}", (MyLoader,), {}) for i in range(NTHREADS)]

    for _ in range(200):
        amap = AdaptersMap(psycopg.adapters)
        run_threads(lambda i: amap.register_loader(OID + i, loaders[i]))
        for i in range(NTHREADS):
            assert amap.get_loader(OID + i, pq.Format.TEXT) is loaders[i]


@pytest.mark.slow
def test_register_type_concurrent():
    infos = [TypeInfo(f"type{i}", OID + i, ARRAY_OID + i) for i in range(NTHREADS)]

    for _ in range(200):
        amap = AdaptersMap(psycopg.adapters)
        run_threads(lambda i: amap.types.add(infos[i]))
        for i in range(NTHREADS):
            assert amap.types[f"type{i}"] is infos[i]
            assert amap.types[OID + i] is infos[i]
            assert amap.types[ARRAY_OID + i] is infos[i]


@pytest.mark.slow
def test_iter_types_while_registering():
    registry = psycopg.adapters.types.__class__(psycopg.adapters.types)
    ntypes = len(list(registry))
    stop = threading.Event()

    def work(i):
        if i == 0:
            try:
                for n in range(2000):
                    registry.add(TypeInfo(f"type{n}", OID + n, ARRAY_OID + n))
            finally:
                stop.set()
        else:
            while not stop.is_set():
                assert len(list(registry)) >= ntypes

    run_threads(work)


@pytest.mark.slow
def test_register_dumper_doesnt_leak_to_children():
    # Registering on a map while other maps are created from it must not
    # affect the maps already created, even later.
    classes = [make_class(i) for i in range(50)]
    sentinel = make_class("Sentinel")

    for _ in range(20):
        parent = AdaptersMap(psycopg.adapters)
        children = []

        def work(i):
            if i == 0:
                for cls in classes:
                    parent.register_dumper(cls, StrDumper)
            else:
                rv = [AdaptersMap(parent) for _ in range(200)]
                children.extend(rv)

        run_threads(work)

        parent.register_dumper(sentinel, StrDumper)
        parent.register_loader(OID, TextLoader)
        parent.types.add(TypeInfo("sentinel", OID, ARRAY_OID))
        for child in children:
            with pytest.raises(psycopg.ProgrammingError):
                child.get_dumper(sentinel, PyFormat.AUTO)
            assert child.get_loader(OID, pq.Format.TEXT) is None
            assert child.types.get("sentinel") is None


@pytest.mark.slow
@pytest.mark.usefixtures("global_adapters")
def test_register_global_while_connecting(dsn):
    class MyStr(str):
        pass

    class MyStrDumper(StrDumper):
        def dump(self, obj):
            return super().dump(obj.upper())

    stop = threading.Event()

    def work(i):
        if i == 0:
            try:
                for n in range(200):
                    psycopg.adapters.register_dumper(make_class(n), StrDumper)
                    psycopg.adapters.register_loader(OID + n, TextLoader)
                    psycopg.adapters.types.add(
                        TypeInfo(f"type{n}", OID + n, ARRAY_OID + n)
                    )
            finally:
                stop.set()
            return

        while not stop.is_set():
            with psycopg.connect(dsn, autocommit=True) as conn:
                conn.adapters.register_dumper(MyStr, MyStrDumper)
                cur = conn.execute(
                    "select %s::text, %s::text, %s::int", ["foo", MyStr("bar"), 1]
                )
                assert cur.fetchone() == ("foo", "BAR", 1)

    run_threads(work)


@pytest.mark.slow
def test_register_on_connection_while_in_use(conn):
    conn.autocommit = True

    class MyDumper(Dumper):
        oid = psycopg.adapters.types["text"].oid

        def dump(self, obj):
            return b"dumped"

    stop = threading.Event()

    def work(i):
        if i == 0:
            try:
                for n in range(200):
                    conn.adapters.register_dumper(make_class(n), MyDumper)
            finally:
                stop.set()
            return

        cls = make_class(f"Own{i}")
        while not stop.is_set():
            with conn.cursor() as cur:
                cur.adapters.register_dumper(cls, MyDumper)
                cur.execute("select %s, %s::int", [cls(), i])
                assert cur.fetchone() == ("dumped", i)

    run_threads(work)
