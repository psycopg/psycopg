from __future__ import annotations

import copy
import pickle
from typing import Any

import pytest

import psycopg
from psycopg import pq, sql
from psycopg.adapt import PyFormat

try:
    from psycopg.types.catalog import Int2Vector, OidVector, register_catalog_vectors
except ImportError:
    # Allow importing the test module with Psycopg < 3.4 installed.
    # (e.g. to run pool compatibility tests).
    Int2Vector = OidVector = tuple  # type: ignore

MAX_INT2 = 2**15 - 1
MAX_OID = 2**32 - 1

INT2_SAMPLES = ["", "0", "1 2 3", f"{-MAX_INT2 - 1} {MAX_INT2}"]
OID_SAMPLES = ["", "0", "1 2 3", f"0 {MAX_OID}"]


def ints(s: str) -> list[int]:
    return [int(item) for item in s.split()]


@pytest.fixture
def vconn(conn: psycopg.Connection[Any]) -> psycopg.Connection[Any]:
    register_catalog_vectors(conn)
    return conn


def test_right_module_defined() -> None:
    assert Int2Vector.__module__ == "psycopg.types.catalog"
    assert OidVector.__module__ == "psycopg.types.catalog"


def test_from_iterable() -> None:
    assert Int2Vector([1, 2, 3]) == (1, 2, 3)
    assert Int2Vector((1, 2, 3)) == (1, 2, 3)
    assert Int2Vector(i for i in range(3)) == (0, 1, 2)
    assert OidVector([1, 2, 3]) == (1, 2, 3)


def test_empty() -> None:
    assert Int2Vector() == ()
    assert OidVector([]) == ()
    assert not Int2Vector()
    assert not OidVector()


def test_is_tuple_subclass() -> None:
    vec = OidVector([10, 20, 30])
    assert isinstance(vec, tuple)
    assert len(vec) == 3
    assert vec[1] == 20
    assert list(vec) == [10, 20, 30]
    assert 20 in vec


def test_repr() -> None:
    assert repr(Int2Vector([1, -2])) == "Int2Vector((1, -2))"
    assert repr(OidVector([1])) == "OidVector((1,))"
    assert repr(OidVector()) == "OidVector(())"


@pytest.mark.parametrize("value", ["1 2", [1.0], [None], ["1"], [b"1"]])
def test_invalid_item_type(value: Any) -> None:
    with pytest.raises(TypeError, match="items must be int"):
        Int2Vector(value)
    with pytest.raises(TypeError, match="items must be int"):
        OidVector(value)


@pytest.mark.parametrize("value", [1, None])
def test_invalid_type(value: Any) -> None:
    with pytest.raises(TypeError):
        Int2Vector(value)
    with pytest.raises(TypeError):
        OidVector(value)


@pytest.mark.parametrize("item", [MAX_INT2 + 1, -MAX_INT2 - 2])
def test_int2vector_overflow(item: int) -> None:
    with pytest.raises(OverflowError):
        Int2Vector([0, item])


@pytest.mark.parametrize("item", [MAX_OID + 1, -1])
def test_oidvector_overflow(item: int) -> None:
    with pytest.raises(OverflowError):
        OidVector([0, item])


def test_limits() -> None:
    assert Int2Vector([-MAX_INT2 - 1, MAX_INT2]) == (-MAX_INT2 - 1, MAX_INT2)
    assert OidVector([0, MAX_OID]) == (0, MAX_OID)


def test_equality() -> None:
    assert Int2Vector([1, 2]) == Int2Vector([1, 2])
    assert Int2Vector([1, 2]) == (1, 2)
    assert (1, 2) == Int2Vector([1, 2])
    assert Int2Vector([1, 2]) != Int2Vector([2, 1])
    assert Int2Vector([1, 2]) != Int2Vector([1, 2, 0])
    assert OidVector([1, 2]) == OidVector([1, 2])
    assert OidVector([1, 2]) != OidVector([1])


@pytest.mark.parametrize("other", [[1, 2], "1 2", 1])
def test_equality_other_types(other: Any) -> None:
    assert Int2Vector([1, 2]) != other
    assert OidVector([1, 2]) != other


def test_hash() -> None:
    d: dict[tuple[int, ...], int] = {Int2Vector([1, 2]): 1, OidVector([3]): 2}
    assert d[1, 2] == 1
    assert d[Int2Vector([1, 2])] == 1
    assert d[OidVector([3])] == 2


@pytest.mark.parametrize("other", [Int2Vector([2]), (2,)])
def test_int2vector_no_ordering(other: Any) -> None:
    # PostgreSQL only defines equality for int2vector.
    vec = Int2Vector([1])
    with pytest.raises(TypeError):
        vec < other
    with pytest.raises(TypeError):
        vec <= other
    with pytest.raises(TypeError):
        other > vec
    with pytest.raises(TypeError):
        other >= vec


def test_oidvector_ordering_by_length_first() -> None:
    # Like in PostgreSQL, unlike tuples: (5,) > (1, 2)
    assert OidVector([5]) < OidVector([1, 2])
    assert OidVector([1, 2]) > OidVector([5])
    assert OidVector([1, 2]) < OidVector([1, 3])
    assert OidVector([1, 2]) <= OidVector([1, 2])
    assert OidVector([1, 2]) >= OidVector([1, 2])
    assert OidVector() < OidVector([0])
    vecs = [OidVector([1, 2]), OidVector([5]), OidVector(), OidVector([1, 1])]
    assert sorted(vecs) == [(), (5,), (1, 1), (1, 2)]


def test_oidvector_ordering_with_tuple() -> None:
    assert OidVector([5]) < (1, 2)
    assert (1, 2) > OidVector([5])
    assert OidVector([5]) <= (5,)
    assert OidVector([5]) >= (5,)


def test_oidvector_ordering_with_other_types() -> None:
    with pytest.raises(TypeError):
        OidVector([5]) < [1, 2]


@pytest.mark.parametrize("cls", [Int2Vector, OidVector])
@pytest.mark.parametrize("proto", range(pickle.HIGHEST_PROTOCOL + 1))
def test_pickle(cls: Any, proto: int) -> None:
    vec = cls([1, 2, 3])
    vec2 = pickle.loads(pickle.dumps(vec, proto))
    assert type(vec2) is cls
    assert vec2 == vec


@pytest.mark.parametrize("cls", [Int2Vector, OidVector])
@pytest.mark.parametrize("func", [copy.copy, copy.deepcopy])
def test_copy(cls: Any, func: Any) -> None:
    vec = cls([1, 2, 3])
    vec2 = func(vec)
    assert type(vec2) is cls
    assert vec2 == vec


@pytest.mark.parametrize("typname", ["int2vector", "oidvector"])
def test_loaders_not_registered_by_default(typname: str) -> None:
    oid = psycopg.adapters.types[typname].oid
    for format in pq.Format:
        assert oid not in psycopg.adapters._loaders[format]


@pytest.mark.parametrize("cls", [Int2Vector, OidVector])
def test_dumpers_not_registered_by_default(cls: type) -> None:
    for format in PyFormat:
        assert cls not in psycopg.adapters._dumpers[format]


@pytest.mark.crdb_skip("catalog types")
def test_load_str_by_default(conn: psycopg.Connection[Any]) -> None:
    cur = conn.execute("select '1 2 3'::int2vector, '4 5 6'::oidvector")
    row = cur.fetchone()
    assert row is not None
    assert type(row[0]) is str
    assert row[0] == "1 2 3"
    assert type(row[1]) is str
    assert row[1] == "4 5 6"


@pytest.mark.crdb_skip("catalog types")
def test_register_on_connection_only(vconn: psycopg.Connection[Any]) -> None:
    oid = psycopg.adapters.types["int2vector"].oid
    assert oid in vconn.adapters._loaders[pq.Format.TEXT]
    assert oid not in psycopg.adapters._loaders[pq.Format.TEXT]


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", INT2_SAMPLES)
@pytest.mark.parametrize("format", pq.Format)
def test_load_int2vector(
    vconn: psycopg.Connection[Any], sample: str, format: pq.Format
) -> None:
    cur = vconn.cursor(binary=bool(format))
    row = cur.execute("select %s::int2vector", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is Int2Vector
    assert row[0] == Int2Vector(ints(sample))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", OID_SAMPLES)
@pytest.mark.parametrize("format", pq.Format)
def test_load_oidvector(
    vconn: psycopg.Connection[Any], sample: str, format: pq.Format
) -> None:
    cur = vconn.cursor(binary=bool(format))
    row = cur.execute("select %s::oidvector", [sample]).fetchone()
    assert row is not None
    assert type(row[0]) is OidVector
    assert row[0] == OidVector(ints(sample))


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "typname, samples",
    [("int2vector", ["x", "1 x", "1,2", "1.0", "32768", "-32769"])]
    + [("oidvector", ["x", "1 x", "1,2", "1.0", "-1", "4294967296"])],
)
def test_load_bad_text(
    vconn: psycopg.Connection[Any], typname: str, samples: list[str]
) -> None:
    # Have the server send arbitrary text to the loader under test.
    loader = vconn.adapters.get_loader(
        vconn.adapters.types[typname].oid, pq.Format.TEXT
    )
    assert loader
    vconn.adapters.register_loader("text", loader)
    for sample in samples:
        cur = vconn.execute("select %s::text", [sample])
        with pytest.raises(psycopg.DataError, match=f"invalid {typname} value"):
            cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("typname", ["int2vector", "oidvector"])
@pytest.mark.parametrize("sample", [b"", b"\x00" * 19])
def test_load_bad_binary(
    vconn: psycopg.Connection[Any], typname: str, sample: bytes
) -> None:
    # Have the server send arbitrary bytes to the loader under test.
    loader = vconn.adapters.get_loader(
        vconn.adapters.types[typname].oid, pq.Format.BINARY
    )
    assert loader
    vconn.adapters.register_loader("bytea", loader)
    cur = vconn.cursor(binary=True)
    cur.execute("select %s::bytea", [sample])
    with pytest.raises(psycopg.DataError, match="invalid vector"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize(
    "typname, elem, other",
    [("int2vector", "int2", "int4"), ("oidvector", "oid", "int2")],
)
@pytest.mark.parametrize(
    "expr",
    [
        "'{1,2}'::%(elem)s[]",  # arrays are 1-based, vectors 0-based
        "'[0:1][0:1]={{1,2},{3,4}}'::%(elem)s[]",
        "'[0:1]={1,NULL}'::%(elem)s[]",
        "'{}'::%(elem)s[]",
        "'[0:1]={1,2}'::%(other)s[]",
    ],
)
def test_load_bad_binary_array(
    vconn: psycopg.Connection[Any], typname: str, elem: str, other: str, expr: str
) -> None:
    # Have the server send arrays which are not valid vectors to the loader.
    types = vconn.adapters.types
    loader = vconn.adapters.get_loader(types[typname].oid, pq.Format.BINARY)
    assert loader
    for name in (elem, other):
        vconn.adapters.register_loader(types[name].array_oid, loader)
    cur = vconn.cursor(binary=True)
    cur.execute("select " + expr % {"elem": elem, "other": other})
    with pytest.raises(psycopg.DataError, match="invalid vector"):
        cur.fetchone()


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", INT2_SAMPLES)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_int2vector(
    vconn: psycopg.Connection[Any], sample: str, fmt_in: PyFormat
) -> None:
    vec = Int2Vector(ints(sample))
    if not vec and fmt_in == PyFormat.BINARY:
        pytest.skip("empty vectors cannot be dumped in binary format")
    ph = f"%{fmt_in.value}"
    cur = vconn.execute(f"select pg_typeof({ph})::text, {ph}, {ph}::text", [vec] * 3)
    assert cur.fetchone() == ("int2vector", vec, sample)


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("sample", OID_SAMPLES)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_oidvector(
    vconn: psycopg.Connection[Any], sample: str, fmt_in: PyFormat
) -> None:
    vec = OidVector(ints(sample))
    if not vec and fmt_in == PyFormat.BINARY:
        pytest.skip("empty vectors cannot be dumped in binary format")
    ph = f"%{fmt_in.value}"
    cur = vconn.execute(f"select pg_typeof({ph})::text, {ph}, {ph}::text", [vec] * 3)
    assert cur.fetchone() == ("oidvector", vec, sample)


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("cls", [Int2Vector, OidVector])
def test_no_binary_dump_empty(vconn: psycopg.Connection[Any], cls: Any) -> None:
    # The server doesn't accept an empty vector in binary format.
    with pytest.raises(psycopg.DataError, match="cannot dump an empty"):
        vconn.execute("select %b", [cls()])


@pytest.mark.parametrize("cls", [Int2Vector, OidVector])
def test_dump_text_by_default(vconn: psycopg.Connection[Any], cls: Any) -> None:
    dumper = vconn.adapters.get_dumper(cls, PyFormat.AUTO)
    assert dumper.format == pq.Format.TEXT


@pytest.mark.crdb_skip("catalog types")
def test_literal(vconn: psycopg.Connection[Any]) -> None:
    query = sql.SQL("select pg_typeof({v})::text, {v}, pg_typeof({w})::text, {w}")
    cur = vconn.execute(query.format(v=Int2Vector([1, -2]), w=OidVector()))
    assert cur.fetchone() == ("int2vector", (1, -2), "oidvector", ())


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_array(vconn: psycopg.Connection[Any], format: pq.Format) -> None:
    cur = vconn.cursor(binary=bool(format))
    cur.execute("""select '{"1 2","","3"}'::int2vector[], '{"4 5"}'::oidvector[]""")
    row = cur.fetchone()
    assert row is not None
    assert row[0] == [(1, 2), (), (3,)]
    assert all(type(item) is Int2Vector for item in row[0])
    assert row[1] == [(4, 5)]
    assert all(type(item) is OidVector for item in row[1])


@pytest.mark.crdb_skip("catalog types")
@pytest.mark.parametrize("format", pq.Format)
def test_from_catalog(vconn: psycopg.Connection[Any], format: pq.Format) -> None:
    cur = vconn.cursor(binary=bool(format))
    cur.execute("""
        select indkey, indclass, indnatts from pg_index
        where indexrelid = 'pg_class_relname_nsp_index'::regclass
        """)
    row = cur.fetchone()
    assert row is not None
    indkey, indclass, indnatts = row
    assert type(indkey) is Int2Vector
    assert type(indclass) is OidVector
    assert len(indkey) == len(indclass) == indnatts == 2
