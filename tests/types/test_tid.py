from __future__ import annotations

import copy
import pickle
import weakref
from typing import Any

import pytest

import psycopg
from psycopg import pq, sql
from psycopg.adapt import PyFormat

try:
    from psycopg.types.catalog import Tid
except ImportError:
    # Allow importing the test module with Psycopg < 3.4 installed.
    # (e.g. to run pool compatibility tests).
    Tid = str  # type: ignore

MAX_BLOCK = 2**32 - 1
MAX_OFFSET = 2**16 - 1


def test_right_module_defined() -> None:
    assert Tid.__module__ == "psycopg.types.catalog"


@pytest.mark.parametrize(
    "block, offset", [(0, 0), (0, 1), (42, 7), (MAX_BLOCK, MAX_OFFSET)]
)
def test_from_ints(block: int, offset: int) -> None:
    tid = Tid(block, offset)
    assert tid.block == block
    assert tid.offset == offset
    assert tid == f"({block},{offset})"


def test_from_string() -> None:
    tid = Tid("(42,7)")
    assert tid.block == 42
    assert tid.offset == 7


def test_normalises_leading_zeros() -> None:
    assert Tid("(042,007)") == "(42,7)"
    assert str(Tid("(042,007)")) == "(42,7)"


@pytest.mark.parametrize(
    "s",
    ["", "()", "(1)", "1,2", "(1,2", "1,2)", "(1,2,3)", "(,2)", "(1,)"]
    + ["( 1,2)", "(1, 2)", "(1,2) ", " (1,2)", "(-1,2)", "(+1,2)", "(a,2)"]
    + ["(0x1,2)", "(1_0,2)", "(\uff11,2)"],
)
def test_invalid_string(s: str) -> None:
    with pytest.raises(ValueError, match="invalid Tid"):
        Tid(s)


@pytest.mark.parametrize(
    "args", [(1,), (1.0, 2), (1, 2.0), (None,), (b"(1,2)",), ("(1,2)", 3), ("1", 2)]
)
def test_invalid_type(args: Any) -> None:
    with pytest.raises(TypeError):
        Tid(*args)


@pytest.mark.parametrize(
    "args",
    [(-1, 0), (MAX_BLOCK + 1, 0), (0, -1), (0, MAX_OFFSET + 1)]
    + [("(4294967296,0)",), ("(0,65536)",)],
)
def test_overflow(args: Any) -> None:
    with pytest.raises(OverflowError):
        Tid(*args)


def test_is_str_subclass() -> None:
    tid = Tid(42, 7)
    assert isinstance(tid, str)
    assert f"{tid}" == "(42,7)"
    assert tid.strip("()").split(",") == ["42", "7"]


def test_repr() -> None:
    assert repr(Tid(42, 7)) == "Tid('(42,7)')"


def test_equality() -> None:
    assert Tid(42, 7) == Tid(42, 7)
    assert Tid(42, 7) == "(42,7)"
    assert "(42,7)" == Tid(42, 7)
    assert Tid(42, 7) != Tid(42, 8)
    assert Tid(42, 7) != Tid(43, 7)
    assert not (Tid(42, 7) != "(42,7)")


def test_equality_other_types() -> None:
    assert Tid(42, 7) != "foo"
    assert Tid(42, 7) != (42, 7)
    assert Tid(42, 7) != 42


def test_hash() -> None:
    d: dict[str, int] = {Tid(42, 7): 1}
    assert d["(42,7)"] == 1
    assert d[Tid("(042,07)")] == 1


def test_ordering_is_numeric_not_lexical() -> None:
    # "(9,1)" > "(10,1)" lexically
    assert Tid(9, 1) < Tid(10, 1)
    assert Tid(10, 1) > Tid(9, 1)
    assert Tid(1, 9) < Tid(1, 10)
    assert Tid(1, 10) <= Tid(1, 10)
    assert Tid(1, 10) >= Tid(1, 10)
    assert Tid(1, 65535) < Tid(2, 0)
    tids = [Tid(10, 1), Tid(9, 10), Tid(9, 9)]
    assert sorted(tids) == [Tid(9, 9), Tid(9, 10), Tid(10, 1)]


def test_ordering_with_str() -> None:
    assert Tid(9, 1) < "(10,1)"
    assert "(10,1)" > Tid(9, 1)
    assert Tid(9, 1) <= "(9,1)"
    assert Tid(9, 1) >= "(9,1)"


def test_ordering_with_invalid_str() -> None:
    with pytest.raises(ValueError, match="invalid Tid"):
        Tid(0, 0) < "foo"


def test_ordering_with_other_types() -> None:
    with pytest.raises(TypeError):
        Tid(0, 0) < (0, 1)


@pytest.mark.parametrize("proto", range(pickle.HIGHEST_PROTOCOL + 1))
def test_pickle(proto: int) -> None:
    tid = Tid(42, 7)
    tid2 = pickle.loads(pickle.dumps(tid, proto))
    assert type(tid2) is Tid
    assert tid2 == tid
    assert (tid2.block, tid2.offset) == (42, 7)


@pytest.mark.parametrize("func", [copy.copy, copy.deepcopy])
def test_copy(func: Any) -> None:
    tid = Tid(42, 7)
    tid2 = func(tid)
    assert type(tid2) is Tid
    assert tid2 == tid
    assert (tid2.block, tid2.offset) == (42, 7)


def test_weakref() -> None:
    tid = Tid(42, 7)
    ref = weakref.ref(tid)
    assert ref() is tid


def test_loaders_registered() -> None:
    oid = psycopg.adapters.types["tid"].oid
    for format in pq.Format:
        assert oid in psycopg.adapters._loaders[format]


def test_dumpers_registered() -> None:
    for format in (PyFormat.TEXT, PyFormat.BINARY):
        assert Tid in psycopg.adapters._dumpers[format]


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", ["(0,0)", "(42,7)", "(4294967295,65535)"])
@pytest.mark.parametrize("format", pq.Format)
def test_load(conn: psycopg.Connection[Any], sample: str, format: pq.Format) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select %s::tid", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is Tid
    assert row[0] == Tid(sample)
    assert str(row[0]) == sample


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "sample",
    ["", "x", "1,2", "(1,2", "(1, 2)", " (1,2)", "(1,2) ", "(+1,2)", "(-1,2)"]
    + ["(1,-1)", "(4294967296,1)", "(1,65536)"],
)
def test_load_bad_text(conn: psycopg.Connection[Any], sample: str) -> None:
    # Have the server send arbitrary text to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["tid"].oid, pq.Format.TEXT)
    assert loader
    conn.adapters.register_loader("text", loader)
    cur = conn.execute("select %s::text", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Tid value"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", [b"", b"\x00" * 5, b"\x00" * 7])
def test_load_bad_binary(conn: psycopg.Connection[Any], sample: bytes) -> None:
    # Have the server send arbitrary bytes to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["tid"].oid, pq.Format.BINARY)
    assert loader
    conn.adapters.register_loader("bytea", loader)
    cur = conn.cursor(binary=True)
    cur.execute("select %s::bytea", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Tid data"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("block, offset", [(0, 0), (42, 7), (MAX_BLOCK, MAX_OFFSET)])
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_roundtrip(
    conn: psycopg.Connection[Any],
    block: int,
    offset: int,
    fmt_in: PyFormat,
    fmt_out: pq.Format,
) -> None:
    cur = conn.cursor(binary=bool(fmt_out))
    ph = f"%{fmt_in.value}"
    cur.execute(f"select pg_typeof({ph})::text, {ph}", [Tid(block, offset)] * 2)
    row = cur.fetchone()
    assert row is not None
    assert row[0] == "tid"
    assert type(row[1]) is Tid
    assert (row[1].block, row[1].offset) == (block, offset)


@pytest.mark.crdb_skip("catalog types")
def test_literal(conn: psycopg.Connection[Any]) -> None:
    query = sql.SQL("select pg_typeof({v})::text, {v}").format(v=Tid(42, 7))
    assert conn.execute(query).fetchone() == ("tid", Tid(42, 7))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_array(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("""select '{"(1,2)","(3,4)"}'::tid[]""").fetchone()
    assert row is not None
    assert row[0] == [Tid(1, 2), Tid(3, 4)]
    assert all(type(item) is Tid for item in row[0])


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_system_columns(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    conn.execute("create temp table test_system_columns (id int)")
    conn.execute("insert into test_system_columns values (1), (2)")
    cur = conn.cursor(binary=bool(format))
    cur.execute("select ctid from test_system_columns order by id")
    tids = [row[0] for row in cur.fetchall()]
    assert all(type(tid) is Tid for tid in tids)
    assert tids == [Tid(0, 1), Tid(0, 2)]

    cur.execute("select id from test_system_columns where ctid = %s", [tids[1]])
    assert cur.fetchone() == (2,)
