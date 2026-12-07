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
    from psycopg.types.catalog import Cid
except ImportError:
    # Allow importing the test module with Psycopg < 3.4 installed.
    # (e.g. to run pool compatibility tests).
    Cid = str  # type: ignore

MAX_CID = 2**32 - 1


def test_right_module_defined() -> None:
    assert Cid.__module__ == "psycopg.types.catalog"


@pytest.mark.parametrize("value", [0, 1, 0xABCDEF12, MAX_CID])
def test_from_int(value: int) -> None:
    cid = Cid(value)
    assert int(cid) == value
    assert cid == str(value)


def test_from_string() -> None:
    assert int(Cid("123")) == 123


@pytest.mark.parametrize(
    "s", ["", " ", "01", "1 ", " 1", "+1", "-1", "0x10", "1_0", "1.0", "a", "\uff11"]
)
def test_invalid_string(s: str) -> None:
    with pytest.raises(ValueError, match="invalid Cid value"):
        Cid(s)


@pytest.mark.parametrize("value", [1.0, None, b"1"])
def test_invalid_type(value: Any) -> None:
    with pytest.raises(TypeError):
        Cid(value)


@pytest.mark.parametrize("value", [-1, MAX_CID + 1, "4294967296"])
def test_overflow(value: Any) -> None:
    with pytest.raises(OverflowError):
        Cid(value)


def test_is_str_subclass() -> None:
    assert isinstance(Cid(10), str)
    assert f"{Cid(10)}" == "10"


def test_repr() -> None:
    assert repr(Cid(10)) == "Cid('10')"


def test_bool() -> None:
    assert not Cid(0)
    assert Cid(1)


def test_equality() -> None:
    assert Cid(10) == Cid(10)
    assert Cid(10) == "10"
    assert "10" == Cid(10)
    assert Cid(10) != Cid(11)
    assert Cid(10) != "11"
    assert not (Cid(10) != "10")


def test_equality_other_types() -> None:
    assert Cid(10) != "foo"
    assert Cid(10) != "010"
    assert Cid(10) != 10


def test_hash() -> None:
    d: dict[str, int] = {Cid(10): 1}
    assert d["10"] == 1
    assert d[Cid(10)] == 1


@pytest.mark.parametrize("other", [Cid(2), "2", 2])
def test_no_ordering(other: Any) -> None:
    # PostgreSQL only defines equality for cid.
    cid = Cid(1)
    with pytest.raises(TypeError):
        cid < other
    with pytest.raises(TypeError):
        cid <= other
    with pytest.raises(TypeError):
        other > cid
    with pytest.raises(TypeError):
        other >= cid


def test_no_arithmetic() -> None:
    with pytest.raises(TypeError):
        Cid(1) + 1  # type: ignore[operator]
    with pytest.raises(TypeError):
        Cid(1) - 1  # type: ignore[operator]


@pytest.mark.parametrize("proto", range(pickle.HIGHEST_PROTOCOL + 1))
def test_pickle(proto: int) -> None:
    cid = Cid(12345)
    cid2 = pickle.loads(pickle.dumps(cid, proto))
    assert type(cid2) is Cid
    assert cid2 == cid
    assert int(cid2) == 12345


@pytest.mark.parametrize("func", [copy.copy, copy.deepcopy])
def test_copy(func: Any) -> None:
    cid = Cid(12345)
    cid2 = func(cid)
    assert type(cid2) is Cid
    assert cid2 == cid
    assert int(cid2) == 12345


def test_weakref() -> None:
    cid = Cid(12345)
    ref = weakref.ref(cid)
    assert ref() is cid


def test_loaders_registered() -> None:
    oid = psycopg.adapters.types["cid"].oid
    for format in pq.Format:
        assert oid in psycopg.adapters._loaders[format]


def test_dumpers_registered() -> None:
    for format in (PyFormat.TEXT, PyFormat.BINARY):
        assert Cid in psycopg.adapters._dumpers[format]


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", ["0", "1", "4294967295"])
@pytest.mark.parametrize("format", pq.Format)
def test_load(conn: psycopg.Connection[Any], sample: str, format: pq.Format) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select %s::cid", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is Cid
    assert row[0] == Cid(sample)
    assert str(row[0]) == sample


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "sample", ["", "x", "-1", "1 ", " 1", "01", "+1", "1.0", "4294967296"]
)
def test_load_bad_text(conn: psycopg.Connection[Any], sample: str) -> None:
    # Have the server send arbitrary text to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["cid"].oid, pq.Format.TEXT)
    assert loader
    conn.adapters.register_loader("text", loader)
    cur = conn.execute("select %s::text", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Cid value"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", [b"", b"\x00" * 3, b"\x00" * 5])
def test_load_bad_binary(conn: psycopg.Connection[Any], sample: bytes) -> None:
    # Have the server send arbitrary bytes to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["cid"].oid, pq.Format.BINARY)
    assert loader
    conn.adapters.register_loader("bytea", loader)
    cur = conn.cursor(binary=True)
    cur.execute("select %s::bytea", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Cid data"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("value", [0, 1, MAX_CID])
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_roundtrip(
    conn: psycopg.Connection[Any], value: int, fmt_in: PyFormat, fmt_out: pq.Format
) -> None:
    cur = conn.cursor(binary=bool(fmt_out))
    cur.execute(
        f"select pg_typeof(%{fmt_in.value})::text, %{fmt_in.value}", [Cid(value)] * 2
    )
    row = cur.fetchone()
    assert row is not None
    assert row[0] == "cid"
    assert type(row[1]) is Cid
    assert int(row[1]) == value


@pytest.mark.crdb_skip("catalog types")
def test_literal(conn: psycopg.Connection[Any]) -> None:
    query = sql.SQL("select pg_typeof({v})::text, {v}").format(v=Cid(MAX_CID))
    assert conn.execute(query).fetchone() == ("cid", Cid(MAX_CID))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_array(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select '{1,2}'::cid[]").fetchone()
    assert row is not None
    assert row[0] == [Cid(1), Cid(2)]
    assert all(type(item) is Cid for item in row[0])


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_system_columns(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    conn.execute("create temp table test_system_columns (id int)")
    conn.execute("insert into test_system_columns values (1)")
    conn.execute("insert into test_system_columns values (2)")
    cur = conn.cursor(binary=bool(format))
    cur.execute("select cmin, cmax from test_system_columns order by id")
    rows = cur.fetchall()
    assert all(type(item) is Cid for row in rows for item in row)
    assert int(rows[1][0]) == int(rows[0][0]) + 1
