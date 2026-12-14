from __future__ import annotations

import sys
from decimal import Decimal

import pytest

import psycopg
import psycopg.types.numeric
from psycopg import pq
from psycopg.adapt import PyFormat

from ..fix_crdb import skip_crdb

# binary dumper test matrix:
# - python          DecimalBinaryDumper
# - c slow build    DecimalBinaryDumperSlow
# - c fast build    DecimalBinaryDumperSlow, DecimalBinaryDumperFast
if pq.__impl__ == "python":
    _DUMPER_PARAMS = [
        pytest.param(psycopg.types.numeric.DecimalBinaryDumper, id="python")
    ]
else:
    cmod = psycopg._cmodule._psycopg
    _DUMPER_PARAMS = [
        pytest.param(cmod.DecimalBinaryDumperSlow, id="cslow"),
    ]
    if hasattr(cmod, "DecimalBinaryDumperFast"):
        _DUMPER_PARAMS.append(pytest.param(cmod.DecimalBinaryDumperFast, id="cfast"))


@pytest.fixture(params=_DUMPER_PARAMS)
def dumper_cls(request, conn):
    # activate the dumper explicitly
    # this is needed to also test slow on fast builds, where
    # _psycopg.DecimalBinaryDumper would always point to fast by default
    conn.adapters.register_dumper(Decimal, request.param)
    return request.param


@pytest.fixture
def skip_huge_pydecimal(request):
    """
    Fixture to circumvent the 4300 digits issue on _pydecimal.Decimal(huge_string).

    The fixture skips the full postgres numeric limits for _pydecimal.
    This is not critical for psycopg as long as the test matrix contains
    _decimal python builds, as those can test the postgres limits successfully.
    """

    def _parse(v):
        mod = sys.modules.get("_decimal")
        if mod and getattr(mod, "Decimal", None) is Decimal:
            return Decimal(v)
        try:
            return Decimal(v)
        except ValueError:
            name = request.node.name[:70]
            pytest.skip(f"{name}...]: this decimal module can't parse long strings")

    return _parse


@pytest.mark.skipif(
    pq.__impl__ == "python", reason="c dumpers not available in python impl"
)
def test_fast_decimal_abi_supported():
    # ideally all supported 64 bit platforms with _decimal can use fast path
    # bark in CI if the runtime ABI guard disabled it
    if (
        sys.implementation.name == "cpython"
        and sys.maxsize > 2**32
        and sys.modules.get("_decimal")
    ):
        assert hasattr(psycopg._cmodule._psycopg, "DecimalBinaryDumperFast") is True


@pytest.mark.skipif(
    pq.__impl__ == "python"
    or hasattr(psycopg._cmodule._psycopg, "DecimalBinaryDumperFast"),
    reason="slow exposure skipped with python impl or cfast",
)
def test_cslow_exposure():
    mod = psycopg._cmodule._psycopg
    assert mod.DecimalBinaryDumper is mod.DecimalBinaryDumperSlow
    assert mod.NumericBinaryDumper is mod.NumericBinaryDumperSlow
    assert not hasattr(mod, "DecimalBinaryDumperFast")
    assert not hasattr(mod, "NumericBinaryDumperFast")


@pytest.mark.skipif(
    pq.__impl__ == "python"
    or not hasattr(psycopg._cmodule._psycopg, "DecimalBinaryDumperFast"),
    reason="fast exposure skipped with python impl or cslow",
)
def test_cfast_exposure():
    mod = psycopg._cmodule._psycopg
    assert mod.DecimalBinaryDumper is mod.DecimalBinaryDumperFast
    assert mod.NumericBinaryDumper is mod.NumericBinaryDumperFast
    # fast DecimalBinaryDumper should accept Decimal like
    mod.DecimalBinaryDumperFast(Decimal).dump(Decimal())
    # and raise on others
    with pytest.raises(TypeError):
        mod.DecimalBinaryDumperFast(Decimal).dump(123)
    # fast NumericBinaryDumper should accept Decimal and int like
    mod.NumericBinaryDumperFast(Decimal).dump(Decimal())
    mod.NumericBinaryDumperFast(int).dump(0)
    # and raise on others
    with pytest.raises(TypeError):
        mod.NumericBinaryDumperFast(Decimal).dump("123")


@pytest.mark.usefixtures("dumper_cls")
@pytest.mark.parametrize(
    "digits_len",
    [1, 2, 3, 4, 7, 8, 9, 15, 16, 18, 19, 20, 27, 28, 37, 38, 39, 57, 76, 77],
)
@pytest.mark.parametrize("exp", [-9, -8, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 8, 9])
@pytest.mark.parametrize("sign", ["", "-"])
def test_binary_dumper_exhaustive(conn, digits_len, exp, sign):
    pattern = "".join(str((i % 9) + 1) for i in range(digits_len))
    val = Decimal(f"{sign}{pattern}e{exp}")
    cur = conn.cursor()
    cur.execute("select %b::text", (val,))
    result = Decimal(cur.fetchone()[0])
    assert result == val
    assert result.compare(val).is_zero()


@pytest.mark.usefixtures("dumper_cls")
@pytest.mark.parametrize("zeros_tail", [1, 2, 3, 4, 5, 8, 15, 19, 20, 25])
@pytest.mark.parametrize("exp", [-8, -3, -2, -1, 0, 1, 2, 3, 8])
def test_binary_dumper_trailing_zeros(conn, zeros_tail, exp):
    val = Decimal(f"12345{'0' * zeros_tail}e{exp}")
    cur = conn.cursor()
    cur.execute("select %b::text", (val,))
    result = Decimal(cur.fetchone()[0])
    assert result == val
    assert result.compare(val).is_zero()


@pytest.mark.usefixtures("dumper_cls")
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
        # 131072 nines -> 32768 blocks, weight = 32767 (max integer)
        skip_crdb("9" * (32768 * 4), reason="CRDB limits mismatch"),
        # 131069 nines -> 32768 blocks, weight = 32767
        skip_crdb("9" * (32767 * 4 + 1), reason="CRDB limits mismatch"),
        # 131069 digits, trimmed to 1 block, weight = 32767
        skip_crdb("1" + "0" * (32767 * 4), reason="CRDB limits mismatch"),
        # 32768 blocks across decimal point
        skip_crdb("1" + "0" * (32766 * 4) + ".1", reason="CRDB limits mismatch"),
        # absolute max precision (36864 blocks)
        skip_crdb("9" * (32768 * 4) + "." + "9" * 16383, reason="CRDB limits mismatch"),
        # max weight with one block 0001 and tons of zeros
        skip_crdb("1e131071", reason="CRDB limits mismatch"),
        # max weight with one block 9999 and tons of zeros
        skip_crdb("9999e131068", reason="CRDB limits mismatch"),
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
def test_binary_dumper_edge_cases(conn, num, skip_huge_pydecimal):
    val = skip_huge_pydecimal(num)
    cur = conn.cursor()
    cur.execute("select %b::text", (val,))
    result = skip_huge_pydecimal(cur.fetchone()[0])
    if val.is_nan():
        # rule: postgres truncates all NaN variants to NaN
        assert result.is_nan()
    elif val.is_zero():
        # rule: postgres truncates different zero reprs to flat zero
        # with zeroed frac digits (frac not used in test column)
        assert result.is_zero()
    else:
        assert result == val
        assert result.compare(val).is_zero()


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
def test_binary_dumper_out_of_range(dumper_cls, num, skip_huge_pydecimal):
    val = skip_huge_pydecimal(num)
    with pytest.raises(psycopg.DataError):
        dumper_cls(Decimal).dump(val)


@pytest.mark.usefixtures("dumper_cls")
@pytest.mark.parametrize("num", ["0.00", "1234567890.12", "1" * 80 + ".99"])
def test_binary_dumper_inherited_decimal(conn, dumper_cls, num):
    class Money(Decimal):
        pass

    conn.adapters.register_dumper(Money, dumper_cls)
    assert conn.adapters.get_dumper(Money, PyFormat.BINARY) == dumper_cls
    val = Money(num)
    cur = conn.cursor()
    cur.execute("select %b::text", (val,))
    result = Money(cur.fetchone()[0])
    assert result == val
    assert result.compare(val).is_zero()
