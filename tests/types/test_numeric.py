from __future__ import annotations

import sys
import enum
import decimal
from math import exp, isinf, isnan
from decimal import Decimal

import pytest

import psycopg
from psycopg import pq, sql
from psycopg.abc import Buffer
from psycopg.adapt import PyFormat, Transformer
from psycopg.types.numeric import DecimalBinaryDumper as PyDecimalBinaryDumper
from psycopg.types.numeric import Float4, FloatLoader, Int2, Int4, Int8
from psycopg.types.numeric import Int8BinaryDumper, Int8Dumper, Oid

from ..fix_crdb import is_crdb, skip_crdb

#
# Tests with int
#


@pytest.mark.parametrize(
    "val, expr",
    [
        (0, "'0'::int"),
        (1, "'1'::int"),
        (-1, "'-1'::int"),
        (42, "'42'::smallint"),
        (-42, "'-42'::smallint"),
        (int(2**63 - 1), "'9223372036854775807'::bigint"),
        (int(-(2**63)), "'-9223372036854775808'::bigint"),
    ],
)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_int(conn, val, expr, fmt_in):
    assert isinstance(val, int)
    cur = conn.cursor()
    cur.execute(f"select {expr} = %{fmt_in.value}", (val,))
    assert cur.fetchone()[0] is True


@pytest.mark.parametrize(
    "val, expr",
    [
        (0, "'0'::smallint"),
        (1, "'1'::smallint"),
        (-1, "'-1'::smallint"),
        (42, "'42'::smallint"),
        (-42, "'-42'::smallint"),
        (int(2**15 - 1), f"'{2 ** 15 - 1}'::smallint"),
        (int(-(2**15)), f"'{-2 ** 15}'::smallint"),
        (int(2**15), f"'{2 ** 15}'::integer"),
        (int(-(2**15) - 1), f"'{-2 ** 15 - 1}'::integer"),
        (int(2**31 - 1), f"'{2 ** 31 - 1}'::integer"),
        (int(-(2**31)), f"'{-2 ** 31}'::integer"),
        (int(2**31), f"'{2 ** 31}'::bigint"),
        (int(-(2**31) - 1), f"'{-2 ** 31 - 1}'::bigint"),
        (int(2**63 - 1), f"'{2 ** 63 - 1}'::bigint"),
        (int(-(2**63)), f"'{-2 ** 63}'::bigint"),
        (int(2**63), f"'{2 ** 63}'::numeric"),
        (int(-(2**63) - 1), f"'{-2 ** 63 - 1}'::numeric"),
    ],
)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_int_subtypes(conn, val, expr, fmt_in):
    cur = conn.cursor()
    cur.execute(f"select pg_typeof({expr}) = pg_typeof(%{fmt_in.value})", (val,))
    assert cur.fetchone()[0] is True
    cur.execute(
        f"select {expr} = %(v){fmt_in.value}, {expr}::text, %(v){fmt_in.value}::text",
        {"v": val},
    )
    ok, want, got = cur.fetchone()
    assert got == want
    assert ok


@pytest.mark.slow
def test_dump_int_numeric_binary_limits():
    limit = 10_000**32_768

    for val, sign in [(limit - 1, 0x0000), (-(limit - 1), 0x4000)]:
        data = Transformer().dump_sequence([val], [PyFormat.AUTO])[0]
        assert data is not None
        assert int.from_bytes(data[:2], "big") == 0x8000  # ndigits
        assert int.from_bytes(data[2:4], "big", signed=True) == 0x7FFF  # weight
        assert int.from_bytes(data[4:6], "big") == sign

    for val in (limit, -limit):
        with pytest.raises(psycopg.DataError, match="maximum 32768 base-10000 digits"):
            Transformer().dump_sequence([val], [PyFormat.AUTO])


@pytest.mark.parametrize(
    "wrapper, val",
    [(Int2, 2**15), (Int2, -(2**15) - 1), (Int2, 2**31), (Int4, 2**31)]
    + [(Int4, -(2**31) - 1), (Int4, 2**32 + 5), (Int8, 2**63), (Int8, -(2**63) - 1)]
    + [(Oid, 2**32), (Oid, -1)],
)
def test_dump_int_binary_out_of_range(wrapper, val):
    name = wrapper.__name__.lower()
    with pytest.raises(psycopg.DataError, match=f"out of range for {name}"):
        Transformer().dump_sequence([wrapper(val)], [PyFormat.BINARY])


@pytest.mark.parametrize(
    "wrapper, val",
    [(Int2, 2**15 - 1), (Int2, -(2**15)), (Int4, 2**31 - 1), (Int4, -(2**31))]
    + [(Int8, 2**63 - 1), (Int8, -(2**63)), (Oid, 0), (Oid, 2**32 - 1)],
)
def test_dump_int_binary_range_limits(wrapper, val):
    data = Transformer().dump_sequence([wrapper(val)], [PyFormat.BINARY])[0]
    assert data is not None
    assert int.from_bytes(data, "big", signed=wrapper is not Oid) == val


@pytest.mark.parametrize("val", [1e300, -1e300, 3.5e38, -3.5e38])
def test_dump_float4_binary_out_of_range(val):
    with pytest.raises(psycopg.DataError, match="out of range for float4"):
        Transformer().dump_sequence([Float4(val)], [PyFormat.BINARY])


@pytest.mark.parametrize(
    "val, want",
    [
        (3.4028234663852886e38, "7f7fffff"),
        (-3.4028234663852886e38, "ff7fffff"),
        (1e-300, "00000000"),
        (float("inf"), "7f800000"),
        (float("-inf"), "ff800000"),
    ],
)
def test_dump_float4_binary_range_limits(val, want):
    data = Transformer().dump_sequence([Float4(val)], [PyFormat.BINARY])[0]
    assert data is not None
    assert bytes(data).hex() == want


def test_dump_decimal_numeric_binary_limits():
    # Largest number of digits before the decimal point (131072 = 32768 * 4)
    for val, sign in [("1E+131071", 0x0000), ("-1E+131071", 0x4000)]:
        data = Transformer().dump_sequence([Decimal(val)], [PyFormat.BINARY])[0]
        assert data is not None
        assert int.from_bytes(data[2:4], "big", signed=True) == 0x7FFF  # weight
        assert int.from_bytes(data[4:6], "big") == sign

    # Largest number of digits after the decimal point
    for val, sign in [("1E-16383", 0x0000), ("-1E-16383", 0x4000)]:
        data = Transformer().dump_sequence([Decimal(val)], [PyFormat.BINARY])[0]
        assert data is not None
        assert int.from_bytes(data[6:8], "big") == 0x3FFF  # dscale
        assert int.from_bytes(data[4:6], "big") == sign


@pytest.mark.parametrize(
    "val, msg",
    [
        ("1E+131072", "maximum 32768 base-10000 digits"),
        ("-1E+131072", "maximum 32768 base-10000 digits"),
        (f"1E+{decimal.MAX_EMAX}", "maximum 32768 base-10000 digits"),
        ("1E-16384", "maximum 16383 digits after the decimal point"),
        ("-1E-16384", "maximum 16383 digits after the decimal point"),
        ("0E-16384", "maximum 16383 digits after the decimal point"),
    ],
)
def test_dump_decimal_numeric_binary_too_big(val, msg):
    with pytest.raises(psycopg.DataError, match=msg):
        Transformer().dump_sequence([Decimal(val)], [PyFormat.BINARY])


@pytest.mark.slow
@pytest.mark.crdb_skip("binary decimal")
def test_roundtrip_numeric_binary_limits(conn):
    cur = conn.cursor()

    # The largest integer fitting in a numeric is a number of 131072 nines.
    # Compare with a string built by the server: converting such an int to
    # string in Python would exceed the limit of sys.set_int_max_str_digits().
    val = 10_000**32_768 - 1
    nines = "repeat('9', 131072)"
    for i, expr in ((val, nines), (-val, f"'-' || {nines}")):
        cur.execute(f"select %b::numeric::text = {expr}", (i,))
        assert cur.fetchone()[0] is True

    # The largest and the smallest exponents allowed by the binary format.
    for expr in ("1E+131071", "-1E+131071", "1E-16383", "-1E-16383"):
        cur.execute(
            "select %b::numeric::text = %s::decimal::text", (Decimal(expr), expr)
        )
        assert cur.fetchone()[0] is True

    # A zero is dumped as 0 whatever the exponent: the server wouldn't even
    # parse a literal with an exponent this large.
    cur.execute("select %b::numeric::text", (Decimal(f"0E+{decimal.MAX_EMAX}"),))
    assert cur.fetchone()[0] == "0"


@pytest.mark.parametrize("fmt_in", [PyFormat.TEXT, PyFormat.BINARY])
def test_int_none(conn, fmt_in):
    Base: type = Int8Dumper if fmt_in == PyFormat.TEXT else Int8BinaryDumper

    class MyDumper(Base):  # type: ignore
        def dump(self, obj: int) -> Buffer | None:
            if not obj:
                return None
            else:
                return super().dump(obj)  # type: ignore

    conn.adapters.register_dumper(Int8, MyDumper)
    cur = conn.execute("select %s, %s", [Int8(0), Int8(1)])
    assert cur.fetchone() == (None, 1)


class MyEnum(enum.IntEnum):
    foo = 42


class MyMixinEnum(int, enum.Enum):
    foo = 42000000


@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("enum", [MyEnum, MyMixinEnum])
def test_dump_enum(conn, fmt_in, enum):
    cur = conn.cursor()
    cur.execute(f"select %{fmt_in.value}", (enum.foo,))
    (res,) = cur.fetchone()
    assert res == enum.foo.value


@pytest.mark.parametrize(
    "val, expr",
    [
        (0, b"0"),
        (1, b"1"),
        (-1, b" -1"),
        (42, b"42"),
        (-42, b" -42"),
        (int(2**63 - 1), b"9223372036854775807"),
        (int(-(2**63)), b" -9223372036854775808"),
        (int(2**63), b"9223372036854775808"),
        (int(-(2**63 + 1)), b" -9223372036854775809"),
        (int(2**100), b"1267650600228229401496703205376"),
        (int(-(2**100)), b" -1267650600228229401496703205376"),
    ],
)
def test_quote_int(conn, val, expr):
    tx = Transformer()
    assert tx.get_dumper(val, PyFormat.TEXT).quote(val) == expr

    cur = conn.cursor()
    cur.execute(sql.SQL("select {v}, -{v}").format(v=sql.Literal(val)))
    assert cur.fetchone() == (val, -val)


@pytest.mark.parametrize(
    "val, pgtype, want",
    [
        ("0", "integer", 0),
        ("1", "integer", 1),
        ("-1", "integer", -1),
        ("0", "int2", 0),
        ("0", "int4", 0),
        ("0", "int8", 0),
        ("0", "integer", 0),
        ("0", "oid", 0),
        # bounds
        ("-32768", "smallint", -32768),
        ("+32767", "smallint", 32767),
        ("-2147483648", "integer", -2147483648),
        ("+2147483647", "integer", 2147483647),
        ("-9223372036854775808", "bigint", -9223372036854775808),
        ("9223372036854775807", "bigint", 9223372036854775807),
        ("4294967295", "oid", 4294967295),
        pytest.param("0", "oid8", 0, marks=pytest.mark.pg(">= 19")),
        pytest.param(
            "18446744073709551615",
            "oid8",
            18446744073709551615,
            marks=pytest.mark.pg(">= 19"),
        ),
    ],
)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_int(conn, val, pgtype, want, fmt_out):
    if pgtype == "integer" and is_crdb(conn):
        pgtype = "int4"  # "integer" is "int8" on crdb
    cur = conn.cursor(binary=fmt_out)
    cur.execute(f"select %s::{pgtype}", (val,))
    assert cur.pgresult.fformat(0) == fmt_out
    assert cur.pgresult.ftype(0) == conn.adapters.types[pgtype].oid
    result = cur.fetchone()[0]
    assert result == want
    assert type(result) is type(want)

    # arrays work too
    cur.execute(f"select array[%s::{pgtype}]", (val,))
    assert cur.pgresult.fformat(0) == fmt_out
    assert cur.pgresult.ftype(0) == conn.adapters.types[pgtype].array_oid
    result = cur.fetchone()[0]
    assert result == [want]
    assert type(result[0]) is type(want)


#
# Tests with float
#


@pytest.mark.parametrize(
    "val, expr",
    [
        (0.0, "'0'"),
        (1.0, "'1'"),
        (-1.0, "'-1'"),
        (float("nan"), "'NaN'"),
        (float("inf"), "'Infinity'"),
        (float("-inf"), "'-Infinity'"),
    ],
)
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_float(conn, val, expr, fmt_in):
    assert isinstance(val, float)
    cur = conn.cursor()
    cur.execute(f"select %{fmt_in.value} = {expr}::float8", (val,))
    assert cur.fetchone()[0] is True


@pytest.mark.parametrize(
    "val, expr",
    [
        (0.0, b"0.0"),
        (-0.0, b" -0.0"),
        (1.0, b"1.0"),
        (10000000000000000.0, b"1e+16"),
        (1000000.1, b"1000000.1"),
        (-100000.000001, b" -100000.000001"),
        (-1.0, b" -1.0"),
        (float("nan"), b"'NaN'::float8"),
        (float("inf"), b"'Infinity'::float8"),
        (float("-inf"), b"'-Infinity'::float8"),
    ],
)
def test_quote_float(conn, val, expr):
    tx = Transformer()
    assert tx.get_dumper(val, PyFormat.TEXT).quote(val) == expr

    cur = conn.cursor()
    cur.execute(sql.SQL("select {v}, -{v}").format(v=sql.Literal(val)))
    r = cur.fetchone()
    if isnan(val):
        assert isnan(r[0]) and isnan(r[1])
    else:
        if isinstance(r[0], Decimal):
            r = tuple(map(float, r))

        assert r == (val, -val)


@pytest.mark.parametrize(
    "val, expr",
    [
        (exp(1), "exp(1.0)"),
        (-exp(1), "-exp(1.0)"),
        (1e30, "'1e30'"),
        (1e-30, "1e-30"),
        (-1e30, "'-1e30'"),
        (-1e-30, "-1e-30"),
    ],
)
def test_dump_float_approx(conn, val, expr):
    assert isinstance(val, float)
    cur = conn.cursor()
    cur.execute(f"select abs(({expr}::float8 - %s) / {expr}::float8) <= 1e-15", (val,))
    assert cur.fetchone()[0] is True

    cur.execute(f"select abs(({expr}::float4 - %s) / {expr}::float4) <= 1e-6", (val,))
    assert cur.fetchone()[0] is True


@pytest.mark.parametrize(
    "val, pgtype, want",
    [
        ("0", "float4", 0.0),
        ("0.0", "float4", 0.0),
        ("42", "float4", 42.0),
        ("-42", "float4", -42.0),
        ("0.0", "float8", 0.0),
        ("0.0", "real", 0.0),
        ("0.0", "double precision", 0.0),
        ("0.0", "float4", 0.0),
        ("nan", "float4", float("nan")),
        ("inf", "float4", float("inf")),
        ("-inf", "float4", -float("inf")),
        ("nan", "float8", float("nan")),
        ("inf", "float8", float("inf")),
        ("-inf", "float8", -float("inf")),
    ],
)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_float(conn, val, pgtype, want, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    cur.execute(f"select %s::{pgtype}", (val,))
    assert cur.pgresult.fformat(0) == fmt_out
    assert cur.pgresult.ftype(0) == conn.adapters.types[pgtype].oid
    result = cur.fetchone()[0]

    def check(result, want):
        assert type(result) is type(want)
        if isnan(want):
            assert isnan(result)
        elif isinf(want):
            assert isinf(result)
            assert (result < 0) is (want < 0)
        else:
            assert result == want

    check(result, want)

    cur.execute(f"select array[%s::{pgtype}]", (val,))
    assert cur.pgresult.fformat(0) == fmt_out
    assert cur.pgresult.ftype(0) == conn.adapters.types[pgtype].array_oid
    result = cur.fetchone()[0]
    assert isinstance(result, list)
    check(result[0], want)


@pytest.mark.parametrize(
    "expr, pgtype, want",
    [
        ("exp(1.0)", "float4", 2.71828),
        ("-exp(1.0)", "float4", -2.71828),
        ("exp(1.0)", "float8", 2.71828182845905),
        ("-exp(1.0)", "float8", -2.71828182845905),
        ("1.42e10", "float4", 1.42e10),
        ("-1.42e10", "float4", -1.42e10),
        ("1.42e40", "float8", 1.42e40),
        ("-1.42e40", "float8", -1.42e40),
    ],
)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_float_approx(conn, expr, pgtype, want, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select %s::%s" % (expr, pgtype))
    assert cur.pgresult.fformat(0) == fmt_out
    result = cur.fetchone()[0]
    assert result == pytest.approx(want)


@pytest.mark.crdb_skip("copy")
def test_load_float_copy(conn):
    cur = conn.cursor(binary=False)
    with cur.copy("copy (select 3.14::float8, 'hi'::text) to stdout;") as copy:
        copy.set_types(["float8", "text"])
        rec = copy.read_row()

    assert rec[0] == pytest.approx(3.14)
    assert rec[1] == "hi"


#
# Tests with decimal
#


@pytest.mark.parametrize(
    "val",
    [
        "0",
        "-0",
        "0.0",
        "0.000000000000000000001",
        "-0.000000000000000000001",
        # A zero has no weight, so exponents out of the range of a nonzero
        # number are not an error.
        skip_crdb("0E+131071", reason="decimal exponent"),
        skip_crdb("0E+131072", reason="decimal exponent"),
        skip_crdb("0E+131073", reason="decimal exponent"),
        skip_crdb("-0E+131073", reason="decimal exponent"),
        skip_crdb("0E-16383", reason="decimal exponent"),
        "nan",
        "snan",
    ],
)
@pytest.mark.parametrize("fmt_in", PyFormat)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_roundtrip_numeric(conn, val, fmt_in, fmt_out):
    cur = conn.cursor(binary=fmt_out)
    val = Decimal(val)
    if fmt_out == pq.Format.TEXT and val.as_tuple().exponent == -16383:
        # The server returns '0.000...' with 16383 zeros. If the decimal
        # module falls back on _pydecimal (e.g. Python 3.15 built without
        # libmpdec), Decimal() parses it using int(), which fails over
        # sys.get_int_max_str_digits() digits.
        try:
            Decimal("0." + "0" * 16383)
        except ValueError:
            pytest.skip("this decimal module can't parse long strings")

    cur.execute(f"select %{fmt_in.value}", (val,))
    result = cur.fetchone()[0]
    assert isinstance(result, Decimal)
    if val.is_nan():
        assert result.is_nan()
    else:
        assert result == val


@pytest.mark.parametrize(
    "val, expr",
    [
        ("0", b"0"),
        ("-0", b" -0"),
        ("0.0", b"0.0"),
        ("-0.000", b" -0.000"),
        ("0.00000000000000001", b"1E-17"),
        ("-0.00000000000000001", b" -1E-17"),
        ("nan", b"'NaN'::numeric"),
        ("snan", b"'NaN'::numeric"),
    ],
)
def test_quote_numeric(conn, val, expr):
    val = Decimal(val)
    tx = Transformer()
    assert tx.get_dumper(val, PyFormat.TEXT).quote(val) == expr

    cur = conn.cursor()
    cur.execute(sql.SQL("select {v}, -{v}").format(v=sql.Literal(val)))
    r = cur.fetchone()

    if val.is_nan():
        assert isnan(r[0]) and isnan(r[1])
    else:
        assert r == (val, -val)


@pytest.mark.crdb_skip("binary decimal")
@pytest.mark.parametrize(
    "expr",
    ["NaN", "1", "1.0", "-1", "0.0", "0.01", "11", "1.1", "1.01", "0", "0.00"]
    + [
        "0.0000000",
        "0.00001",
        "1.00001",
        "-1.00000000000000",
        "-2.00000000000000",
        "1000000000.12345",
        "100.123456790000000000000000",
        "1.0e-1000",
        "1e1000",
        "0.000000000000000000000000001",
        "1.0000000000000000000000001",
        "1000000000000000000000000.001",
        "1000000000000000000000000000.001",
        "9999999999999999999999999999.9",
        "0E+131071",
        "0E+131072",
        "0E+131073",
        "-0E+131073",
        "0E-16383",
    ],
)
def test_dump_numeric_binary(conn, expr):
    cur = conn.cursor()
    val = Decimal(expr)
    cur.execute("select %b::text, %s::decimal::text", [val, expr])
    want, got = cur.fetchone()
    assert got == want


@pytest.mark.slow
@pytest.mark.parametrize(
    "fmt_in",
    [
        (
            f
            if f != PyFormat.BINARY
            else pytest.param(f, marks=pytest.mark.crdb_skip("binary decimal"))
        )
        for f in PyFormat
    ],
)
def test_dump_numeric_exhaustive(conn, fmt_in):
    cur = conn.cursor()

    funcs = [
        (lambda i: "1" + "0" * i),
        (lambda i: "1" + "0" * i + "." + "0" * i),
        (lambda i: "-1" + "0" * i),
        (lambda i: "0." + "0" * i + "1"),
        (lambda i: "-0." + "0" * i + "1"),
        (lambda i: "1." + "0" * i + "1"),
        (lambda i: "1." + "0" * i + "10"),
        (lambda i: "1" + "0" * i + ".001"),
        (lambda i: "9" + "9" * i),
        (lambda i: "9" + "." + "9" * i),
        (lambda i: "9" + "9" * i + ".9"),
        (lambda i: "9" + "9" * i + "." + "9" * i),
        (lambda i: "1.1e%s" % i),
        (lambda i: "1.1e-%s" % i),
    ]

    for i in range(100):
        for f in funcs:
            expr = f(i)
            val = Decimal(expr)
            cur.execute(f"select %{fmt_in.value}::text, %s::decimal::text", [val, expr])
            got, want = cur.fetchone()
            assert got == want


@pytest.mark.pg(">= 14")
@pytest.mark.parametrize("val, expr", [("inf", "Infinity"), ("-inf", "-Infinity")])
def test_dump_numeric_binary_inf(conn, val, expr):
    cur = conn.cursor()
    val = Decimal(val)
    cur.execute("select %b", [val])


@pytest.mark.parametrize(
    "expr",
    ["nan", "0", "1", "-1", "0.0", "0.01"]
    + [
        "0.0000000",
        "-1.00000000000000",
        "-2.00000000000000",
        "1000000000.12345",
        "100.123456790000000000000000",
        "1.0e-1000",
        "1e1000",
        "0.000000000000000000000000001",
        "1.0000000000000000000000001",
        "1000000000000000000000000.001",
        "1000000000000000000000000000.001",
        "9999999999999999999999999999.9",
    ],
)
def test_load_numeric_binary(conn, expr):
    cur = conn.cursor(binary=1)
    res = cur.execute(f"select '{expr}'::numeric").fetchone()[0]

    if (val := Decimal(expr)).is_nan():
        assert res.is_nan()
    else:
        assert res == val
        if "e" not in expr:
            assert str(res) == str(val)


@pytest.mark.slow
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_load_numeric_exhaustive(conn, fmt_out):
    cur = conn.cursor(binary=fmt_out)

    funcs = [
        (lambda i: "1" + "0" * i),
        (lambda i: "1" + "0" * i + "." + "0" * i),
        (lambda i: "-1" + "0" * i),
        (lambda i: "0." + "0" * i + "1"),
        (lambda i: "-0." + "0" * i + "1"),
        (lambda i: "1." + "0" * i + "1"),
        (lambda i: "1." + "0" * i + "10"),
        (lambda i: "1" + "0" * i + ".001"),
        (lambda i: "9" + "9" * i),
        (lambda i: "9" + "." + "9" * i),
        (lambda i: "9" + "9" * i + ".9"),
        (lambda i: "9" + "9" * i + "." + "9" * i),
    ]

    for i in range(100):
        for f in funcs:
            snum = f(i)
            want = Decimal(snum)
            got = cur.execute(f"select '{snum}'::decimal").fetchone()[0]
            assert want == got
            assert str(want) == str(got)


@pytest.mark.pg(">= 14")
@pytest.mark.parametrize("val, expr", [("inf", "Infinity"), ("-inf", "-Infinity")])
def test_load_numeric_binary_inf(conn, val, expr):
    cur = conn.cursor(binary=1)
    res = cur.execute(f"select '{expr}'::numeric").fetchone()[0]
    val = Decimal(val)
    assert res == val


@pytest.mark.parametrize(
    "val", ["0", "0.0", "0.000000000000000000001", "-0.000000000000000000001", "nan"]
)
def test_numeric_as_float(conn, val):
    cur = conn.cursor()
    cur.adapters.register_loader("numeric", FloatLoader)

    val = Decimal(val)
    cur.execute("select %s as val", (val,))
    result = cur.fetchone()[0]
    assert isinstance(result, float)
    if val.is_nan():
        assert isnan(result)
    else:
        assert result == pytest.approx(float(val))

    # the customization works with arrays too
    cur.execute("select %s as arr", ([val],))
    result = cur.fetchone()[0]
    assert isinstance(result, list)
    assert isinstance(result[0], float)
    if val.is_nan():
        assert isnan(result[0])
    else:
        assert result[0] == pytest.approx(float(val))


#
# Mixed tests
#


@pytest.mark.parametrize("pgtype", [None, "float8", "int8", "numeric"])
def test_minus_minus(conn, pgtype):
    cur = conn.cursor()
    cast = f"::{pgtype}" if pgtype is not None else ""
    cur.execute(f"select -%s{cast}", [-1])
    result = cur.fetchone()[0]
    assert result == 1


@pytest.mark.parametrize("pgtype", [None, "float8", "int8", "numeric"])
def test_minus_minus_quote(conn, pgtype):
    cur = conn.cursor()
    cast = f"::{pgtype}" if pgtype is not None else ""
    cur.execute(sql.SQL("select -{}{}").format(sql.Literal(-1), sql.SQL(cast)))
    result = cur.fetchone()[0]
    assert result == 1


@pytest.mark.parametrize("wrapper", "Int2 Int4 Int8 Oid Float4 Float8".split())
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_dump_wrapper(conn, wrapper, fmt_in):
    wrapper = getattr(psycopg.types.numeric, wrapper)
    obj = wrapper(1)
    cur = conn.execute(
        f"select %(obj){fmt_in.value} = 1, %(obj){fmt_in.value}", {"obj": obj}
    )
    rec = cur.fetchone()
    assert rec[0], rec[1]


@pytest.mark.parametrize("wrapper", "Int2 Int4 Int8 Oid Float4 Float8".split())
def test_dump_wrapper_oid(wrapper):
    wrapper = getattr(psycopg.types.numeric, wrapper)
    base = int if issubclass(wrapper, int) else float
    n = base(3.14)
    assert str(wrapper(n)) == str(n)
    assert repr(wrapper(n)) == f"{wrapper.__name__}({n})"


@pytest.mark.crdb("skip", reason="all types returned as bigint? TODOCRDB")
@pytest.mark.parametrize("wrapper", "Int2 Int4 Int8 Oid Float4 Float8".split())
@pytest.mark.parametrize("fmt_in", PyFormat)
def test_repr_wrapper(conn, wrapper, fmt_in):
    wrapper = getattr(psycopg.types.numeric, wrapper)
    cur = conn.execute(f"select pg_typeof(%{fmt_in.value})::oid", [wrapper(0)])
    oid = cur.fetchone()[0]
    assert oid == psycopg.postgres.types[wrapper.__name__.lower()].oid


@pytest.mark.parametrize("fmt_out", pq.Format)
@pytest.mark.parametrize(
    "typename",
    "integer int2 int4 int8 float4 float8 numeric".split() + ["double precision"],
)
def test_oid_lookup(conn, typename, fmt_out):
    dumper = conn.adapters.get_dumper_by_oid(conn.adapters.types[typename].oid, fmt_out)
    assert dumper.oid == conn.adapters.types[typename].oid
    assert dumper.format == fmt_out


@pytest.fixture(scope="module")
def _psycopg_c():
    return pytest.importorskip("psycopg_c._psycopg")


def test_fast_decimal_abi_supported(_psycopg_c):
    # ideally all supported 64 bit platforms with _decimal can use fast path
    # bark in CI if the runtime ABI guard disabled it
    if (
        sys.implementation.name == "cpython" and
        sys.maxsize > 2**32 and
        sys.modules.get("_decimal")
    ):
        assert hasattr(_psycopg_c, 'DecimalBinaryDumperFast') is True


@pytest.fixture(params=["fast", "slow"])
def dumper_cls(_psycopg_c, request):
    if request.param == "slow":
        return _psycopg_c.DecimalBinaryDumperSlow
    if not hasattr(_psycopg_c, 'DecimalBinaryDumperFast'):
        pytest.skip("fast decimal dumper not available")
    return _psycopg_c.DecimalBinaryDumperFast


# fast path should be usable on inherited classes
class Money(Decimal):
    pass


def decimal_from_string(klass, s):
    """
    Helper to work around _pydecimal.Decimal issue
    with huge string arguments within postgres limits.
    """
    # 150000 limit ~ 131,072 before + 16,383 after
    if not (64 <= len(s) <= 150000):
        return klass(s)
    pydec = sys.modules.get("_pydecimal")
    if pydec is None or not issubclass(klass, pydec.Decimal):
        return klass(s)
    s_clean = s.strip().lower()
    sign = 0
    if s_clean.startswith(("+", "-")):
        sign = 1 if s_clean[0] == "-" else 0
        s_clean = s_clean[1:]
    if "e" in s_clean:
        s_clean, exp_str = s_clean.split("e", 1)
        exp = int(exp_str)
    else:
        exp = 0
    intpart, _, fracpart = s_clean.partition(".")
    raw_digits = intpart + fracpart
    if not raw_digits or not raw_digits.isdigit():
        # delegate issues with chars to normal ctor call
        return klass(s)
    digits = tuple(map(int, raw_digits))
    return klass((sign, digits, exp - len(fracpart)))


def test_slow_fast_behavior(_psycopg_c):
    if not hasattr(_psycopg_c, 'DecimalBinaryDumperFast'):
        # default dumpers point to slow
        assert _psycopg_c.DecimalBinaryDumper == _psycopg_c.DecimalBinaryDumperSlow
        assert _psycopg_c.NumericBinaryDumper == _psycopg_c.NumericBinaryDumperSlow
        # fast is not exported
        assert hasattr(_psycopg_c, 'DecimalBinaryDumperFast') is False
        assert hasattr(_psycopg_c, 'NumericBinaryDumperFast') is False
    else:
        # default dumpers point to fast
        assert _psycopg_c.DecimalBinaryDumper == _psycopg_c.DecimalBinaryDumperFast
        assert _psycopg_c.NumericBinaryDumper == _psycopg_c.NumericBinaryDumperFast
        # fast DecimalBinaryDumper should accept Decimal like
        val = _psycopg_c.DecimalBinaryDumperFast(Decimal).dump(Decimal())
        assert val == b"\x00" * 8
        val = _psycopg_c.DecimalBinaryDumperFast(Money).dump(Money())
        assert val == b"\x00" * 8
        # and raise on others
        with pytest.raises(TypeError):
            _psycopg_c.DecimalBinaryDumperFast(Decimal).dump(123)
        # fast NumericBinaryDumper should accept Decimal and int like
        val = _psycopg_c.NumericBinaryDumperFast(Decimal).dump(Decimal())
        assert val == b"\x00" * 8
        val = _psycopg_c.NumericBinaryDumperFast(Money).dump(Money())
        assert val == b"\x00" * 8
        val = _psycopg_c.NumericBinaryDumperFast(int).dump(0)
        assert val == b"\x00\x01" + b"\x00" * 8
        # and raise on others
        with pytest.raises(TypeError):
            _psycopg_c.NumericBinaryDumperFast(Decimal).dump("123")


@pytest.mark.parametrize(
    "digits_len",
    [1, 2, 3, 4, 7, 8, 9, 15, 16, 18, 19, 20, 27, 28, 37, 38, 39, 57, 76, 77],
)
@pytest.mark.parametrize("exp", [-9, -8, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 8, 9])
@pytest.mark.parametrize("sign", ["", "-"])
@pytest.mark.parametrize("klass", [Decimal, Money])
def test_decimal_binary_dumper_exhaustive(dumper_cls, digits_len, exp, sign, klass):
    pattern = "".join(str((i % 9) + 1) for i in range(digits_len))
    val = decimal_from_string(klass, f"{sign}{pattern}e{exp}")
    cval = dumper_cls(klass).dump(val)
    pyval = PyDecimalBinaryDumper(klass).dump(val) or bytes()
    assert bytes(cval) == bytes(pyval)


@pytest.mark.parametrize("zeros_tail", [1, 2, 3, 4, 5, 8, 15, 19, 20, 25])
@pytest.mark.parametrize("exp", [-8, -3, -2, -1, 0, 1, 2, 3, 8])
@pytest.mark.parametrize("klass", [Decimal, Money])
def test_decimal_binary_dumper_trailing_zeros(dumper_cls, zeros_tail, exp, klass):
    val = decimal_from_string(klass, f"12345{'0' * zeros_tail}e{exp}")
    cval = dumper_cls(klass).dump(val)
    pyval = PyDecimalBinaryDumper(klass).dump(val) or bytes()
    assert bytes(cval) == bytes(pyval)


@pytest.mark.parametrize(
    "num",
    [
        # libmpdec
        # zero
        "0",
        "-0",
        "0.00000",
        "-0.00000",
        "0e10",
        "0e-10",
        # leading / trailing zero digits
        "1",
        "-1",
        "10",
        "100",
        "1000",
        "10000",
        "100000",
        "0.1",
        "0.01",
        "0.001",
        "0.0001",
        "0.00001",
        "1e20",
        "1e-20",
        "1e100",
        "1e-100",
        # limb check
        "9" * 19,  # one full limb
        "9" * 38,  # 2 full limbs
        "9" * 39,  # 2 full limbs + 1 digit
        "9" * 77,  # 4 full limbs + 1 digit (heap allocation)
        # special values
        "NaN",
        "-NaN",
        "sNaN",
        "-sNaN",
        "Infinity",
        "-Infinity",
        # correct zero detection
        "0.0" + "0" * 77,
        "-0.0" + "0" * 77,
        # postgres limits
        # max dscale = 16383
        "0." + "0" * 16382 + "1",  # smallest possible positive number in postgres
        "1." + "9" * 16383,  # max dscale with payload
        "0." + "0" * 16383,  # zero with max dscale
        # max weight = 32767, ndigits up to 32768 (before decimal point) + frac digits
        "9" * (32768 * 4),  # 131072 nines -> 32768 blocks, weight = 32767 (max integer)
        "9" * (32767 * 4 + 1),  # 131069 nines -> 32768 blocks, weight = 32767
        "1" + "0" * (32767 * 4),  # 131069 digits, trimmed to 1 block, weight = 32767
        "1" + "0" * (32766 * 4) + ".1",  # 32768 blocks across decimal point
        "9" * (32768 * 4) + "." + "9" * 16383,  # absolute max precision (36864 blocks)
        "1e131071",  # max weight with one block 0001 and tons of zeros
        "9999e131068",  # max weight with one block 9999 and tons of zeros
        # fastpath algo edge cases
        "12345678",  # word_digits <= 8
        "123456789",  # word_digits > 8
        "12345678.9",  # word_digits = 9, pad_right = 3
        "1234567890123456789",  # word_digits = 19, pad_right = 0
        "123456789012345678.9",  # word_digits = 19, pad_right = 3
        # multiple limbs with carry and trailing zeros
        "1" + "0" * 37 + "1",  # 3 limbs with zeros in between
        "1234567890123456789" + "0" * 19,  # 3 limbs, lowest all zero
        "1.2300000000000000000000000000",  # trailing zeros across block borders
    ],
)
@pytest.mark.parametrize("klass", [Decimal, Money])
def test_decimal_binary_dumper_edge_cases(dumper_cls, num, klass):
    val = decimal_from_string(klass, f"{num}")
    cval = dumper_cls(klass).dump(val)
    pyval = PyDecimalBinaryDumper(klass).dump(val) or bytes()
    assert bytes(cval) == bytes(pyval)


@pytest.mark.parametrize(
    "num",
    [
        # dscale > 16383 (MAX_DSCALE)
        "0." + "0" * 16383 + "1",
        "1." + "9" * 16384,
        "0." + "0" * 16384,
        "1e-16384",
        "0e-16384",
        # weight > 32767 (MAX_WEIGHT); >131072 digits before decimal point
        "1e131072",
        "-1e131072",
        "1e200000",
        "9" * (32768 * 4 + 1),  # 131073 nines -> weight = 32768 (overflow)
        "1" + "0" * (32768 * 4),  # 10**131072 -> weight = 32768 (overflow)
    ],
)
@pytest.mark.parametrize("klass", [Decimal, Money])
def test_decimal_binary_dumper_out_of_range(dumper_cls, num, klass):
    val = decimal_from_string(klass, num)
    with pytest.raises(psycopg.DataError):
        dumper_cls(klass).dump(val)
    with pytest.raises(psycopg.DataError):
        PyDecimalBinaryDumper(klass).dump(val)
