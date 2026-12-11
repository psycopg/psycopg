from __future__ import annotations

import sys
from decimal import Decimal

import pytest

import psycopg
from psycopg import pq
from psycopg.types.numeric import DecimalBinaryDumper as PyDecimalBinaryDumper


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


@pytest.fixture(params=["cfast", "cslow"])
def dumper_cls(request):
    if pq.__impl__ == "python":
        pytest.skip("c dumpers not available in python impl")
    if request.param == "cslow":
        return psycopg._cmodule._psycopg.DecimalBinaryDumperSlow
    if not hasattr(psycopg._cmodule._psycopg, "DecimalBinaryDumperFast"):
        pytest.skip("fast decimal dumper not available")
    return psycopg._cmodule._psycopg.DecimalBinaryDumperFast


# fast path should be usable on inherited classes
# TODO: a few targeted tests for Money class and fast path
class Money(Decimal):
    pass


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


@pytest.mark.parametrize(
    "digits_len",
    [1, 2, 3, 4, 7, 8, 9, 15, 16, 18, 19, 20, 27, 28, 37, 38, 39, 57, 76, 77],
)
@pytest.mark.parametrize("exp", [-9, -8, -5, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 8, 9])
@pytest.mark.parametrize("sign", ["", "-"])
def test_decimal_binary_dumper_exhaustive(
    dumper_cls, digits_len, exp, sign, skip_huge_pydecimal
):
    pattern = "".join(str((i % 9) + 1) for i in range(digits_len))
    val = skip_huge_pydecimal(f"{sign}{pattern}e{exp}")
    cval = dumper_cls(Decimal).dump(val)
    pyval = PyDecimalBinaryDumper(Decimal).dump(val) or bytes()
    assert bytes(cval) == bytes(pyval)


@pytest.mark.parametrize("zeros_tail", [1, 2, 3, 4, 5, 8, 15, 19, 20, 25])
@pytest.mark.parametrize("exp", [-8, -3, -2, -1, 0, 1, 2, 3, 8])
def test_decimal_binary_dumper_trailing_zeros(
    dumper_cls, zeros_tail, exp, skip_huge_pydecimal
):
    val = skip_huge_pydecimal(f"12345{'0' * zeros_tail}e{exp}")
    cval = dumper_cls(Decimal).dump(val)
    pyval = PyDecimalBinaryDumper(Decimal).dump(val) or bytes()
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
def test_decimal_binary_dumper_edge_cases(dumper_cls, num, skip_huge_pydecimal):
    val = skip_huge_pydecimal(num)
    cval = dumper_cls(Decimal).dump(val)
    pyval = PyDecimalBinaryDumper(Decimal).dump(val) or bytes()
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
def test_decimal_binary_dumper_out_of_range(dumper_cls, num, skip_huge_pydecimal):
    val = skip_huge_pydecimal(num)
    with pytest.raises(psycopg.DataError):
        dumper_cls(Decimal).dump(val)
    with pytest.raises(psycopg.DataError):
        PyDecimalBinaryDumper(Decimal).dump(val)
