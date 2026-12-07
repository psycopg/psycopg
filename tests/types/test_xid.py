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
    from psycopg.types.catalog import Xid, Xid8
except ImportError:
    # Allow importing the test module with Psycopg < 3.4 installed.
    # (e.g. to run pool compatibility tests).
    Xid = Xid8 = str  # type: ignore

MAX_XID = 2**32 - 1
MAX_XID8 = 2**64 - 1


def test_right_module_defined() -> None:
    assert Xid.__module__ == "psycopg.types.catalog"
    assert Xid8.__module__ == "psycopg.types.catalog"


@pytest.mark.parametrize("value", [0, 1, 0xABCDEF12, MAX_XID])
def test_xid_from_int(value: int) -> None:
    xid = Xid(value)
    assert int(xid) == value
    assert xid == str(value)


@pytest.mark.parametrize("value", [0, 1, 2**32, 0xABCDEF12_3456789A, MAX_XID8])
def test_xid8_from_int(value: int) -> None:
    xid = Xid8(value)
    assert int(xid) == value
    assert xid == str(value)


def test_from_string() -> None:
    assert int(Xid("123")) == 123
    assert int(Xid8("123")) == 123


@pytest.mark.parametrize(
    "s", ["", " ", "01", "1 ", " 1", "+1", "-1", "0x10", "1_0", "1.0", "a", "\uff11"]
)
def test_invalid_string(s: str) -> None:
    with pytest.raises(ValueError, match="invalid Xid value"):
        Xid(s)
    with pytest.raises(ValueError, match="invalid Xid8 value"):
        Xid8(s)


@pytest.mark.parametrize("value", [1.0, None, b"1"])
def test_invalid_type(value: Any) -> None:
    with pytest.raises(TypeError):
        Xid(value)
    with pytest.raises(TypeError):
        Xid8(value)


@pytest.mark.parametrize("value", [-1, MAX_XID + 1, "4294967296"])
def test_xid_overflow(value: Any) -> None:
    with pytest.raises(OverflowError):
        Xid(value)


@pytest.mark.parametrize("value", [-1, MAX_XID8 + 1, "18446744073709551616"])
def test_xid8_overflow(value: Any) -> None:
    with pytest.raises(OverflowError):
        Xid8(value)


def test_is_str_subclass() -> None:
    assert isinstance(Xid(10), str)
    assert isinstance(Xid8(10), str)
    assert f"{Xid(10)}" == "10"
    assert Xid8(10).zfill(4) == "0010"


def test_repr() -> None:
    assert repr(Xid(10)) == "Xid('10')"
    assert repr(Xid8(10)) == "Xid8('10')"


def test_bool() -> None:
    assert not Xid(0)
    assert Xid(1)
    assert not Xid8(0)
    assert Xid8(1)


def test_equality() -> None:
    assert Xid(10) == Xid(10)
    assert Xid(10) == "10"
    assert "10" == Xid(10)
    assert Xid(10) != Xid(11)
    assert Xid(10) != "11"
    assert not (Xid(10) != "10")
    assert Xid8(10) == Xid8("10")
    assert Xid8(10) != Xid8(11)


def test_equality_other_types() -> None:
    assert Xid(10) != "foo"
    assert Xid(10) != "010"
    assert Xid(10) != 10
    assert Xid8(10) != 10


def test_hash() -> None:
    d: dict[str, int] = {Xid(10): 1, Xid8(20): 2}
    assert d["10"] == 1
    assert d[Xid(10)] == 1
    assert d["20"] == 2


@pytest.mark.parametrize("other", [Xid(2), "2", 2])
def test_xid_no_ordering(other: Any) -> None:
    # PostgreSQL doesn't define an order for xid, because it wraps around.
    xid = Xid(1)
    with pytest.raises(TypeError):
        xid < other
    with pytest.raises(TypeError):
        xid <= other
    with pytest.raises(TypeError):
        other > xid
    with pytest.raises(TypeError):
        other >= xid


def test_xid8_ordering_is_numeric() -> None:
    assert Xid8(9) < Xid8(10)
    assert Xid8(10) > Xid8(9)
    assert Xid8(9) <= Xid8(10)
    assert Xid8(10) <= Xid8(10)
    assert Xid8(10) >= Xid8(10)
    assert sorted([Xid8(10), Xid8(9)]) == [Xid8(9), Xid8(10)]


def test_xid8_ordering_with_str() -> None:
    assert Xid8(9) < "10"
    assert "10" > Xid8(9)
    assert Xid8(10) <= "10"
    assert Xid8(10) >= "10"


def test_xid8_ordering_with_invalid_str() -> None:
    with pytest.raises(ValueError, match="invalid Xid8"):
        Xid8(1) < "foo"


def test_xid8_ordering_with_int() -> None:
    with pytest.raises(TypeError):
        Xid8(1) < 2


def test_no_arithmetic() -> None:
    with pytest.raises(TypeError):
        Xid(1) + 1  # type: ignore[operator]
    with pytest.raises(TypeError):
        Xid8(1) - 1  # type: ignore[operator]


def test_xid8_epoch() -> None:
    xid8 = Xid8((3 << 32) + 12)
    assert xid8.epoch == 3
    assert type(xid8.xid) is Xid
    assert xid8.xid == Xid(12)
    assert Xid8(12).epoch == 0


@pytest.mark.parametrize("cls", [Xid, Xid8])
@pytest.mark.parametrize("proto", range(pickle.HIGHEST_PROTOCOL + 1))
def test_pickle(cls: Any, proto: int) -> None:
    xid = cls(12345)
    xid2 = pickle.loads(pickle.dumps(xid, proto))
    assert type(xid2) is cls
    assert xid2 == xid
    assert int(xid2) == 12345


@pytest.mark.parametrize("cls", [Xid, Xid8])
@pytest.mark.parametrize("func", [copy.copy, copy.deepcopy])
def test_copy(cls: Any, func: Any) -> None:
    xid = cls(12345)
    xid2 = func(xid)
    assert type(xid2) is cls
    assert xid2 == xid
    assert int(xid2) == 12345


def test_weakref() -> None:
    xid = Xid(12345)
    ref = weakref.ref(xid)
    assert ref() is xid


@pytest.mark.parametrize("typname", ["xid", "xid8"])
def test_loaders_registered(typname: str) -> None:
    oid = psycopg.adapters.types[typname].oid
    for format in pq.Format:
        assert oid in psycopg.adapters._loaders[format]


@pytest.mark.parametrize("cls", [Xid, Xid8])
def test_dumpers_registered(cls: type) -> None:
    for format in (PyFormat.TEXT, PyFormat.BINARY):
        assert cls in psycopg.adapters._dumpers[format]


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", ["0", "1", "4294967295"])
@pytest.mark.parametrize("format", pq.Format)
def test_xid_load(
    conn: psycopg.Connection[Any], sample: str, format: pq.Format
) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select %s::xid", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is Xid
    assert row[0] == Xid(sample)
    assert str(row[0]) == sample


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.pg(">= 13")
@pytest.mark.parametrize("sample", ["0", "1", "4294967296", "18446744073709551615"])
@pytest.mark.parametrize("format", pq.Format)
def test_xid8_load(
    conn: psycopg.Connection[Any], sample: str, format: pq.Format
) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select %s::xid8", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is Xid8
    assert row[0] == Xid8(sample)
    assert str(row[0]) == sample


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "sample", ["", "x", "-1", "1 ", " 1", "01", "+1", "1.0", "4294967296"]
)
def test_xid_load_bad_text(conn: psycopg.Connection[Any], sample: str) -> None:
    # Have the server send arbitrary text to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["xid"].oid, pq.Format.TEXT)
    assert loader
    conn.adapters.register_loader("text", loader)
    cur = conn.execute("select %s::text", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Xid value"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", [b"", b"\x00" * 3, b"\x00" * 5])
def test_xid_load_bad_binary(conn: psycopg.Connection[Any], sample: bytes) -> None:
    # Have the server send arbitrary bytes to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["xid"].oid, pq.Format.BINARY)
    assert loader
    conn.adapters.register_loader("bytea", loader)
    cur = conn.cursor(binary=True)
    cur.execute("select %s::bytea", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Xid data"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "sample", ["", "x", "-1", "1 ", " 1", "01", "+1", "1.0", "18446744073709551616"]
)
def test_xid8_load_bad_text(conn: psycopg.Connection[Any], sample: str) -> None:
    # Have the server send arbitrary text to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["xid8"].oid, pq.Format.TEXT)
    assert loader
    conn.adapters.register_loader("text", loader)
    cur = conn.execute("select %s::text", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Xid8 value"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", [b"", b"\x00" * 7, b"\x00" * 9])
def test_xid8_load_bad_binary(conn: psycopg.Connection[Any], sample: bytes) -> None:
    # Have the server send arbitrary bytes to the loader under test.
    loader = conn.adapters.get_loader(conn.adapters.types["xid8"].oid, pq.Format.BINARY)
    assert loader
    conn.adapters.register_loader("bytea", loader)
    cur = conn.cursor(binary=True)
    cur.execute("select %s::bytea", [sample])
    with pytest.raises(psycopg.DataError, match="invalid Xid8 data"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("value", [0, 1, MAX_XID])
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_xid_roundtrip(
    conn: psycopg.Connection[Any], value: int, fmt_in: PyFormat, fmt_out: pq.Format
) -> None:
    cur = conn.cursor(binary=bool(fmt_out))
    cur.execute(
        f"select pg_typeof(%{fmt_in.value})::text, %{fmt_in.value}", [Xid(value)] * 2
    )
    row = cur.fetchone()
    assert row is not None
    assert row[0] == "xid"
    assert type(row[1]) is Xid
    assert int(row[1]) == value


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.pg(">= 13")
@pytest.mark.parametrize("value", [0, 1, 2**32, MAX_XID8])
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_xid8_roundtrip(
    conn: psycopg.Connection[Any], value: int, fmt_in: PyFormat, fmt_out: pq.Format
) -> None:
    cur = conn.cursor(binary=bool(fmt_out))
    cur.execute(
        f"select pg_typeof(%{fmt_in.value})::text, %{fmt_in.value}", [Xid8(value)] * 2
    )
    row = cur.fetchone()
    assert row is not None
    assert row[0] == "xid8"
    assert type(row[1]) is Xid8
    assert int(row[1]) == value


@pytest.mark.crdb_skip("catalog types")
def test_xid_literal(conn: psycopg.Connection[Any]) -> None:
    query = sql.SQL("select pg_typeof({v})::text, {v}").format(v=Xid(MAX_XID))
    assert conn.execute(query).fetchone() == ("xid", Xid(MAX_XID))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.pg(">= 13")
def test_xid8_literal(conn: psycopg.Connection[Any]) -> None:
    query = sql.SQL("select pg_typeof({v})::text, {v}").format(v=Xid8(MAX_XID8))
    assert conn.execute(query).fetchone() == ("xid8", Xid8(MAX_XID8))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_xid_array(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    cur = conn.cursor(binary=bool(format))
    row = cur.execute("select '{1,2}'::xid[]").fetchone()
    assert row is not None
    assert row[0] == [Xid(1), Xid(2)]
    assert all(type(item) is Xid for item in row[0])


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.pg(">= 13")
@pytest.mark.parametrize("format", pq.Format)
def test_xid8_from_db(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    row = conn.execute("select pg_current_xact_id()", binary=bool(format)).fetchone()
    assert row is not None
    assert type(row[0]) is Xid8
    assert row[0].xid == str(int(row[0]) & MAX_XID)


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_system_columns(conn: psycopg.Connection[Any], format: pq.Format) -> None:
    conn.execute("create temp table test_system_columns (id int)")
    conn.execute("insert into test_system_columns values (1)")
    cur = conn.cursor(binary=bool(format))
    cur.execute("select tableoid, xmin, xmax from test_system_columns")
    row = cur.fetchone()
    assert row is not None
    tableoid, xmin, xmax = row
    assert type(tableoid) is int
    assert type(xmin) is Xid
    assert xmin
    assert type(xmax) is Xid
    assert not xmax
