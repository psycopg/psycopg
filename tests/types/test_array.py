from __future__ import annotations

import gc
import struct
import datetime as dt
from math import prod
from typing import Any
from decimal import Decimal

import pytest

import psycopg
import psycopg.types.numeric
from psycopg import pq, sql
from psycopg.adapt import Dumper, PyFormat, Transformer
from psycopg.types import TypeInfo
from psycopg._cmodule import _psycopg
from psycopg.postgres import types as builtins
from psycopg.types.array import register_array

from ..test_adapt import StrNoneBinaryDumper, StrNoneDumper

tests_str = [
    ([[[[[["a"]]]]]], "{{{{{{a}}}}}}"),
    ([[[[[[None]]]]]], "{{{{{{NULL}}}}}}"),
    ([[[[[["NULL"]]]]]], '{{{{{{"NULL"}}}}}}'),
    (["foo", "bar", "baz"], "{foo,bar,baz}"),
    (["foo", None, "baz"], "{foo,null,baz}"),
    (["foo", "null", "", "baz"], '{foo,"null","",baz}'),
    (
        [["foo", "bar"], ["baz", "qux"], ["quux", "quuux"]],
        "{{foo,bar},{baz,qux},{quux,quuux}}",
    ),
    (
        [[["fo{o", "ba}r"], ['ba"z', "qu'x"], ["qu ux", " "]]],
        r'{{{"fo{o","ba}r"},{"ba\"z",qu\'x},{"qu ux"," "}}}',
    ),
]


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("type", ["text", "int4"])
def test_dump_empty_list(conn, fmt_in, type):
    cur = conn.cursor()
    cur.execute(f"select %{fmt_in.value}::{type}[] = %s::{type}[]", ([], "{}"))
    assert cur.fetchone()[0]


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("type", ["text", "int4"])
def test_copy_empty_nested_list(conn, type):
    cur = conn.cursor()
    cur.execute(f"create table copyarray (id serial primary key, arr {type}[])")
    objs: list[list[Any]] = [[], [[]], [[], []], [[[], []], [[], []]]]
    with cur.copy("copy copyarray (arr) from stdin (format binary)") as copy:
        copy.set_types([f"{type}[]"])
        for obj in objs:
            copy.write_row([obj])

    got = cur.execute("select arr from copyarray order by id").fetchall()
    assert got == [([],)] * len(objs)

    with pytest.raises(psycopg.DataError):
        with cur.copy("copy copyarray (arr) from stdin (format binary)") as copy:
            copy.set_types([f"{type}[]"])
            copy.write_row([[[[], []], [[]]]])


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("obj, want", tests_str)
def test_dump_list_str(conn, obj, want, fmt_in):
    cur = conn.cursor()
    cur.execute(f"select %{fmt_in.value}::text[] = %s::text[]", (obj, want))
    assert cur.fetchone()[0]


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_list_str_none(conn, fmt_in):
    cur = conn.cursor()
    cur.adapters.register_dumper(str, StrNoneDumper)
    cur.adapters.register_dumper(str, StrNoneBinaryDumper)

    cur.execute(f"select %{fmt_in.value}::text[]", (["foo", "", "bar"],))
    assert cur.fetchone()[0] == ["foo", None, "bar"]


tests_quotes = ["", "null", "NULL", "Null", "nulls", "nul", "a b", "a,b", "a\tb"]
tests_quotes += ["{", "}", '"', "\\", '\\"' * 100, 'x"y\\z' * 3, 'final"', '"initial']
tests_quotes += ["\u1680", "a\u2003", "\u2028b", "\u205f", "\u3000"]
tests_quotes += ["\u1681\u200b\u2030\u3001"]  # similar, but don't need quotes


class StrPyDumper(Dumper):
    def dump(self, obj: str) -> bytes:
        return obj.encode()


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("pydumper", [False, True])
def test_dump_list_quotes(conn, fmt_in, pydumper):
    cur = conn.cursor()
    if pydumper:
        cur.adapters.register_dumper(str, StrPyDumper)
    cur.execute(f"select %{fmt_in.value}::text[]", (tests_quotes,))
    assert cur.fetchone()[0] == tests_quotes


@pytest.mark.parametrize("pydumper", [False, True])
def test_dump_list_quotes_format(conn, pydumper):
    if pydumper:
        conn.adapters.register_dumper(str, StrPyDumper)
    tx = Transformer(conn)
    obj = ["a", "", "nUlL", "a b", "x,y", 'a"b', "a\\b", "{}", "nulls", "\u3000"]
    got = tx.get_dumper(obj, PyFormat.TEXT).dump(obj)
    want = '{a,"","nUlL","a b","x,y","a\\"b","a\\\\b","{}",nulls,"\u3000"}'
    assert got == want.encode()


def test_dump_list_no_sub_dumper():
    # Without a context the dumper finds a dumper for each item
    cls = psycopg.adapters.get_dumper_by_oid(builtins["text"].array_oid, pq.Format.TEXT)
    dumper = cls(type(None), None)
    assert dumper.sub_dumper is None  # type: ignore[attr-defined]
    obj = ["a", 1, None, 'x"y', [2.5, ""], []]
    assert dumper.dump(obj) == rb'{a,1,NULL,"x\"y",{2.5,""},{}}'


@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_empty_list_str(conn, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select %s::text[]", ([],))
    assert cur.fetchone()[0] == []


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_out", pq.Format)
@pytest.mark.parametrize("want, obj", tests_str)
def test_load_list_str(conn, obj, want, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select %s::text[]", (obj,))
    assert cur.fetchone()[0] == want


@pytest.mark.parametrize("fmt_out", pq.Format)
@pytest.mark.parametrize(
    "literal, want",
    [
        ("'hello'::text", "hello"),
        ("'hello'::varchar", "hello"),
        ("'hello'::name", "hello"),
        (
            "'2020-01-01 00:00Z'::timestamptz",
            dt.datetime(2020, 1, 1, tzinfo=dt.timezone.utc),
        ),
    ],
)
def test_load_after_close(conn, literal, want, fmt_out):
    # Array element loaders must not need the connection at fetch time (#1428)
    cur = conn.cursor(binary=fmt_out)
    cur.execute(f"select array[{literal}]")
    conn.close()
    assert cur.fetchone()[0] == [want]


@pytest.mark.crdb_skip("encoding")
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_after_close_encoding(conn, fmt_out):
    conn.execute("set client_encoding to latin1")
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select array['\u00e0\u00e8\u00e9'::text]")
    conn.close()
    assert cur.fetchone()[0] == ["\u00e0\u00e8\u00e9"]


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_all_chars(conn, fmt_in, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    for i in range(1, 256):
        c = chr(i)
        cur.execute(f"select %{fmt_in.value}::text[]", ([c],))
        assert cur.fetchone()[0] == [c]

    a = list(map(chr, range(1, 256)))
    a.append("\u20ac")
    cur.execute(f"select %{fmt_in.value}::text[]", (a,))
    assert cur.fetchone()[0] == a

    s = "".join(a)
    cur.execute(f"select %{fmt_in.value}::text[]", ([s],))
    assert cur.fetchone()[0] == [s]


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_whitespaces(conn, fmt_in, fmt_out):
    # CockroachDB strips unquoted leading/trailing Unicode spaces too
    # https://github.com/cockroachdb/cockroach/issues/176211
    cur = conn.cursor(binary=fmt_out)
    spaces = [chr(i) for i in range(1, 0x110000) if chr(i).isspace()]
    spaces.extend(["\u180e", "\u200b", "\ufeff"])
    for c in spaces:
        a = [c, f"{c}a", f"a{c}", f"{c}a{c}"]
        cur.execute(f"select %{fmt_in.value}::text[]", (a,))
        assert cur.fetchone()[0] == a, f"failed with U+{ord(c):04X}"


tests_int = [
    ([10, 20, -30], "{10,20,-30}"),
    ([10, None, 30], "{10,null,30}"),
    ([[10, 20], [30, 40]], "{{10,20},{30,40}}"),
]


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("obj, want", tests_int)
def test_dump_list_int(conn, obj, want):
    cur = conn.cursor()
    cur.execute("select %s::int[] = %s::int[]", (obj, want))
    assert cur.fetchone()[0]


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize(
    "obj, want",
    [
        ([1, 2], "int2"),
        ([None, 1, None], "int2"),
        ([-(2**15), 2**15 - 1], "int2"),
        ([2**15, 1], "int4"),
        ([1, -(2**15) - 1], "int4"),
        ([[1, None], [None, 2**15]], "int4"),
        ([[[1]], [[-(2**31)]]], "int4"),
        ([2**31, None], "int8"),
        ([[1], [-(2**31) - 1]], "int8"),
        ([-(2**63), 2**63 - 1], "int8"),
        ([1, 2**63], "numeric"),
        ([-(2**63) - 1, 1], "numeric"),
        ([[1, 2**100], [None, 3]], "numeric"),
        ([True, False], "bool"),
        ([[None, 1.0], [2.0, None]], "float8"),
        ([[None, b"a"], [b"b", None]], "bytea"),
    ],
)
def test_dump_list_element_type(fmt_in, obj, want):
    dumper = Transformer().get_dumper(obj, fmt_in)
    assert dumper.oid == builtins[want].array_oid


@pytest.mark.parametrize(
    "input",
    [
        [["a"], ["b", "c"]],
        [["a"], []],
        [[], ["a"]],
        [[["a"]], ["b"]],
        # [["a"], [["b"]]],  # not checked: expensive (an isinstance per item)
        # [True, b"a"], # TODO expensive too
    ],
)
def test_bad_binary_array(input):
    tx = Transformer()
    with pytest.raises(psycopg.DataError):
        tx.get_dumper(input, PyFormat.BINARY).dump(input)


@pytest.mark.skipif(_psycopg is None, reason="only checked in C")
@pytest.mark.parametrize(
    "input", [[["a"], [["b"]]], ["a", ["b"]], ["a", []], [None, ["a"]]]
)
def test_bad_binary_array_depth(input):
    # A list deeper than the first item. In Python it fails too, but with
    # whatever error the element dumper raises.
    tx = Transformer()
    tx.set_dumper_types([builtins["text"].array_oid], pq.Format.BINARY)
    with pytest.raises(psycopg.DataError):
        tx.dump_sequence([input], [PyFormat.BINARY])


@pytest.mark.parametrize("input", [[[], [[]]], [[[]], []], [[], None]])
def test_bad_binary_array_empty(input):
    # Use a dumper with a known oid: with no element to look at, the default
    # binary dumper would give up and dump as text.
    tx = Transformer()
    tx.set_dumper_types([builtins["text"].array_oid], pq.Format.BINARY)
    with pytest.raises(psycopg.DataError):
        tx.dump_sequence([input], [PyFormat.BINARY])


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_list_shared(conn, fmt_in):
    x = [1, 2]
    cur = conn.execute(f"select %{fmt_in.value}::int[]", ([x, x],))
    assert cur.fetchone()[0] == [x, x]


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_list_recursive(fmt_in):
    x: list[Any] = [1, 2]
    x.append([x])
    with pytest.raises(psycopg.DataError, match="recursive"):
        Transformer().get_dumper(x, fmt_in)


def nest(obj: Any, levels: int) -> list[Any]:
    for i in range(levels):
        obj = [obj]
    return obj  # type: ignore[no-any-return]


@pytest.mark.parametrize("fmt", pq.Format)
def test_dump_many_dims(fmt):
    # More dimensions than Postgres takes: it's up to the server to refuse.
    obj = nest(1, 20)
    tx = Transformer()
    tx.set_dumper_types([builtins["int4"].array_oid], fmt)
    got = tx.dump_sequence([obj], [PyFormat.from_pq(fmt)])[0]
    assert got is not None
    if fmt == pq.Format.TEXT:
        assert bytes(got) == b"{" * 20 + b"1" + b"}" * 20
    else:
        head = (20, 0, builtins["int4"].oid)
        dims = (1, 1) * 20  # (length, lower bound) per dimension
        item = (4, 1)  # (length, value)
        want = b"".join(i.to_bytes(4, "big") for i in head + dims + item)
        assert bytes(got) == want


@pytest.mark.parametrize("fmt", pq.Format)
def test_dump_recursive_known_oid(fmt):
    # With a known oid the dumper doesn't look into the list before dumping
    obj: list[Any] = []
    obj.append(obj)
    tx = Transformer()
    tx.set_dumper_types([builtins["int4"].array_oid], fmt)
    with pytest.raises(RecursionError):
        tx.dump_sequence([obj], [PyFormat.from_pq(fmt)])


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_list_subclass(fmt_in):
    # See #1398: a list subclass (e.g. traits.api.List's TraitListObject)
    # nested inside another list wasn't flattened when sniffing the element
    # type, so the wrong sub-dumper was picked.
    class MyList(list[Any]):
        pass

    obj = MyList([MyList([1.0, 2.0]), MyList([3.0, 4.0])])
    plain = [[1.0, 2.0], [3.0, 4.0]]

    tx = Transformer()
    want = tx.get_dumper(plain, fmt_in).dump(plain)
    assert tx.get_dumper(obj, fmt_in).dump(obj) == want


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_out", pq.Format)
@pytest.mark.parametrize("want, obj", tests_int)
def test_load_list_int(conn, obj, want, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select %s::int[]", (obj,))
    assert cur.fetchone()[0] == want

    stmt = sql.SQL("copy (select {}::int[]) to stdout (format {})").format(
        obj, sql.SQL(fmt_out.name)
    )
    with cur.copy(stmt) as copy:
        copy.set_types(["int4[]"])
        (got,) = copy.read_row()

    assert got == want


@pytest.mark.crdb_skip("composite")
def test_array_register(conn):
    conn.execute("create table mytype (data text)")
    cur = conn.execute("""select '(foo)'::mytype, '{"(foo)"}'::mytype[]""")
    res = cur.fetchone()
    assert res[0] == "(foo)"
    assert res[1] == "{(foo)}"

    info = TypeInfo.fetch(conn, "mytype")
    info.register(conn)

    cur = conn.execute("""select '(foo)'::mytype, '{"(foo)"}'::mytype[]""")
    res = cur.fetchone()
    assert res[0] == "(foo)"
    assert res[1] == ["(foo)"]


@pytest.mark.crdb("skip", reason="aclitem")
def test_array_of_unknown_builtin(conn):
    user = conn.execute("select user").fetchone()[0]
    # we cannot load this type, but we understand it is an array
    val = f"{user}=arwdDxt/{user}"
    cur = conn.execute(f"select '{val}'::aclitem, array['{val}']::aclitem[]")
    res = cur.fetchone()
    assert cur.description[0].type_code == builtins["aclitem"].oid
    assert res[0] == val
    assert cur.description[1].type_code == builtins["aclitem"].array_oid
    assert res[1] == [val]


@pytest.mark.parametrize(
    "num, type",
    [
        (0, "int2"),
        (2**15 - 1, "int2"),
        (-(2**15), "int2"),
        (2**15, "int4"),
        (2**31 - 1, "int4"),
        (-(2**31), "int4"),
        (2**31, "int8"),
        (2**63 - 1, "int8"),
        (-(2**63), "int8"),
        (2**63, "numeric"),
    ],
)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_numbers_array(num, type, fmt_in):
    for array in ([num], [1, num]):
        tx = Transformer()
        dumper = tx.get_dumper(array, fmt_in)
        dumper.dump(array)
        assert dumper.oid == builtins[type].array_oid


@pytest.mark.parametrize("wrapper", "Int2 Int4 Int8 Float4 Float8 Decimal".split())
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_list_number_wrapper(conn, wrapper, fmt_in, fmt_out):
    want_cls: type
    if (wrapper := getattr(psycopg.types.numeric, wrapper)) is Decimal:
        want_cls = Decimal
    else:
        want_cls = int if issubclass(wrapper, int) else float

    obj = [wrapper(1), wrapper(0), wrapper(-1), None]
    cur = conn.cursor(binary=fmt_out)
    got = cur.execute(f"select %{fmt_in.value}", [obj]).fetchone()[0]
    assert got == obj
    for i in got:
        if i is not None:
            assert type(i) is want_cls


def test_mix_types(conn):
    with pytest.raises(psycopg.DataError):
        conn.execute("select %s", ([1, 0.5],))

    with pytest.raises(psycopg.DataError):
        conn.execute("select %s", ([1, Decimal("0.5")],))


fmts_decimal = [
    (
        pytest.param(f, marks=pytest.mark.crdb_skip("binary decimal"))
        if f == PyFormat.BINARY
        else f
    )
    for f in PyFormat
]


@pytest.mark.parametrize("fmt_in", fmts_decimal)
@pytest.mark.parametrize("big", [10**30, psycopg.types.numeric.IntNumeric(7)])
def test_mix_types_same_oid(conn, fmt_in, big):
    cur = conn.cursor()
    ph = f"%{fmt_in.value}"
    dec = Decimal("1.5")
    for obj in ([dec, big], [big, None, dec]):
        cur.execute(f"select {ph}, pg_typeof({ph})::regtype::text", (obj, obj))
        assert cur.fetchone() == (obj, "numeric[]")


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_in", fmts_decimal)
def test_mix_types_same_oid_nested(conn, fmt_in):
    obj = [[None, Decimal("1.5")], [10**30, None]]
    cur = conn.execute(f"select %{fmt_in.value}", (obj,))
    assert cur.fetchone()[0] == obj


@pytest.mark.parametrize("fmt_in", fmts_decimal)
def test_mix_types_same_oid_reuse(conn, fmt_in):
    # Lists of different types mustn't share the same dumper on the cursor.
    cur = conn.cursor()
    dec = Decimal("1.5")
    big = psycopg.types.numeric.IntNumeric(10**30)
    for obj in ([dec, 10**30], [dec, big], [dec, dec], [big, big], [big, dec]):
        cur.execute(f"select %{fmt_in.value}", (obj,))
        assert cur.fetchone()[0] == obj


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_empty_list_mix(conn, fmt_in):
    objs = list(range(3))
    conn.execute("create table testarrays (col1 bigint[], col2 bigint[])")
    # pro tip: don't get confused with the types
    f1, f2 = conn.execute(
        f"insert into testarrays values (%{fmt_in.value}, %{fmt_in.value}) returning *",
        (objs, []),
    ).fetchone()
    assert f1 == objs
    assert f2 == []


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_empty_list(conn, fmt_in):
    cur = conn.cursor()
    cur.execute("create table test (id serial primary key, data date[])")
    with conn.transaction():
        cur.execute(
            f"insert into test (data) values (%{fmt_in.value}) returning id", ([],)
        )
        id = cur.fetchone()[0]
    cur.execute("select data from test")
    assert cur.fetchone() == ([],)

    # test untyped list in a filter
    cur.execute(f"select data from test where id = any(%{fmt_in.value})", ([id],))
    assert cur.fetchone()
    cur.execute(f"select data from test where id = any(%{fmt_in.value})", ([],))
    assert not cur.fetchone()


@pytest.mark.parametrize("fmt_in", PyFormat)
def test_empty_list_after_choice(conn, fmt_in):
    cur = conn.cursor()
    cur.execute("create table test (id serial primary key, data float[])")
    cur.executemany(
        f"insert into test (data) values (%{fmt_in.value})", [([1.0],), ([],)]
    )
    cur.execute("select data from test order by id")
    assert cur.fetchall() == [([1.0],), ([],)]


@pytest.mark.crdb_skip("geometric types")
def test_dump_list_no_comma_separator(conn):
    class Box:
        def __init__(self, x1, y1, x2, y2):
            self.coords = (x1, y1, x2, y2)

    class BoxDumper(Dumper):
        format = pq.Format.TEXT
        oid = psycopg.postgres.types["box"].oid

        def dump(self, box):
            return ("(%s,%s),(%s,%s)" % box.coords).encode()

    conn.adapters.register_dumper(Box, BoxDumper)

    cur = conn.execute("select (%s::box)::text", (Box(1, 2, 3, 4),))
    got = cur.fetchone()[0]
    assert got == "(3,4),(1,2)"

    cur = conn.execute(
        "select (%s::box[])::text", ([Box(1, 2, 3, 4), Box(5, 4, 3, 2)],)
    )
    got = cur.fetchone()[0]
    assert got == "{(3,4),(1,2);(5,4),(3,2)}"


@pytest.mark.crdb_skip("geometric types")
def test_load_array_no_comma_separator(conn):
    cur = conn.execute("select '{(2,2),(1,1);(5,6),(3,4)}'::box[]")
    # Not parsed at the moment, but split ok on ; separator
    assert cur.fetchone()[0] == ["(2,2),(1,1)", "(5,6),(3,4)"]


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_nested_array(conn, fmt_out):
    dims = [3, 4, 5, 6]
    a: list[Any] = list(range(prod(dims)))
    for dim in dims[-1:0:-1]:
        a = [a[i : i + dim] for i in range(0, len(a), dim)]

    assert a[2][3][4][5] == prod(dims) - 1

    sa = str(a).replace("[", "{").replace("]", "}")
    got = conn.execute("select %s::int[][][][]", [sa], binary=fmt_out).fetchone()[0]
    assert got == a


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_out", pq.Format)
@pytest.mark.parametrize(
    "obj, want",
    [
        ("'[0:1]={a,b}'::text[]", ["a", "b"]),
        ("'[1:1][-2:-1][3:5]={{{1,2,3},{4,5,6}}}'::int[]", [[[1, 2, 3], [4, 5, 6]]]),
    ],
)
def test_array_with_bounds(conn, obj, want, fmt_out):
    got = conn.execute(f"select {obj}", binary=fmt_out).fetchone()[0]
    assert got == want


@pytest.mark.crdb_skip("nested array")
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_all_chars_with_bounds(conn, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    for i in range(1, 256):
        c = chr(i)
        cur.execute("select '[0:1]={a,b}'::text[] || %s::text[]", ([c],))
        assert cur.fetchone()[0] == ["a", "b", c]

    a = list(map(chr, range(1, 256)))
    a.append("\u20ac")
    cur.execute("select '[0:1]={a,b}'::text[] || %s::text[]", (a,))
    assert cur.fetchone()[0] == ["a", "b"] + a

    s = "".join(a)
    cur.execute("select '[0:1]={a,b}'::text[] || %s::text[]", ([s],))
    assert cur.fetchone()[0] == ["a", "b", s]


@pytest.mark.slow
def test_register_array_leak(conn, gc_collect):
    info = TypeInfo.fetch(conn, "date")
    ntypes = []
    for i in range(2):
        cur = conn.cursor()
        register_array(info, cur)
        cur.close()
        del cur
        gc_collect()

        objs = gc.get_objects()
        n = 0
        for obj in objs:
            if isinstance(obj, type):
                n += 1
        ntypes.append(n)

    assert ntypes[0] == ntypes[1]


def _binary_array(dims, body, ndims=None):
    head = struct.pack("!iii", len(dims) if ndims is None else ndims, 0, 17)
    return head + b"".join(struct.pack("!Ii", d, 1) for d in dims) + body


def _binary_item(data, length=None):
    return struct.pack("!i", len(data) if length is None else length) + data


@pytest.mark.parametrize(
    "data",
    [
        b"",
        b"\x00" * 11,
        _binary_array([], b"", ndims=1),
        _binary_array([1], b"", ndims=2),
        _binary_array([1], b""),
        _binary_array([1], b"\x00\x00\x00"),
        _binary_array([1], _binary_item(b"hello", 6)),
        _binary_array([1], _binary_item(b"hello", 65536)),
        _binary_array([1], _binary_item(b"hello", 2**31 - 1)),
        _binary_array([1], _binary_item(b"hello", -2)),
        _binary_array([2], _binary_item(b"hello")),
        _binary_array([2], _binary_item(b"hello") + b"\x00\x00"),
        _binary_array([2, 2], _binary_item(b"a") * 3),
        _binary_array([2**32 - 1], _binary_item(b"hello")),
        _binary_array([2**16, 2**16], _binary_item(b"hello")),
        _binary_array([2**31] * 6, _binary_item(b"hello")),
    ],
)
def test_load_binary_bad_data(data):
    loader = Transformer().get_loader(builtins["bytea"].array_oid, pq.Format.BINARY)
    with pytest.raises(psycopg.DataError, match="malformed array"):
        loader.load(data)


@pytest.mark.parametrize("dims", [[0], [0, 2], [2, 0], [2**32 - 1, 0]])
def test_load_binary_empty_dimension(dims):
    loader = Transformer().get_loader(builtins["bytea"].array_oid, pq.Format.BINARY)
    assert loader.load(_binary_array(dims, b"")) == []


@pytest.mark.skipif(_psycopg is None, reason="only checked in C")
@pytest.mark.parametrize(
    "data",
    [rb"{ab\}", rb"{\}", rb'{"ab"\}', rb'{"ab"\x,c}', rb'{"ab"x,c}', rb'{"ab"\",c}']
    + [rb'{a,"b\\c"\}', rb'{"ab', rb'{"ab\"}', b"{ab\\"],
)
def test_load_text_bad_escape(data):
    # Postgres doesn't emit such data. The Python implementation is lenient,
    # the C one used to write out of bounds.
    loader = Transformer().get_loader(builtins["text"].array_oid, pq.Format.TEXT)
    for i in range(1, 5):
        with pytest.raises(psycopg.DataError, match="malformed array"):
            loader.load(data.replace(b"b", b"b" * i))


@pytest.mark.skipif(_psycopg is None, reason="only checked in C")
@pytest.mark.parametrize(
    "data, want",
    [
        (rb"{a\,b}", ["a,b"]),
        (rb"{a\}b,c}", ["a}b", "c"]),
        (rb"{a\"b}", ['a"b']),
        (rb'{"a\"b","c\\"}', ['a"b', "c\\"]),
        (rb'{a"b}', ['a"b']),
    ],
)
def test_load_text_escape(data, want):
    loader = Transformer().get_loader(builtins["text"].array_oid, pq.Format.TEXT)
    assert loader.load(data) == want
