"""
Fast adapters for libmpdec based _decimal.Decimal.
"""

# Copyright (C) 2026 The Psycopg Team

cimport cython
from libc.stdint cimport int64_t, uint8_t, uint16_t, uint32_t, uint64_t
from libc.string cimport memcpy
from cpython.object cimport PyObject_TypeCheck, PyTypeObject
from cpython.bytearray cimport PyByteArray_AS_STRING, PyByteArray_GET_SIZE
from cpython.bytearray cimport PyByteArray_Resize

import sys
from decimal import Decimal

from psycopg import errors as e

from psycopg_c._psycopg cimport endian


# FIXME: Would this be better in a global pxd file containing postgres constants?
cdef extern from *:
    """
#define NUMERIC_POS 0x0000
#define NUMERIC_NEG 0x4000
#define NUMERIC_NAN 0xC000
#define NUMERIC_PINF 0xD000
#define NUMERIC_NINF 0xF000

/* Limits of the numeric binary format: the weight is an int16 and the dscale
 * is stored in the lower 14 bits of the sign/dscale word.
 */
#define MAX_WEIGHT 0x7FFF
#define MAX_DSCALE 0x3FFF

/* Max number of pg digits in the integral part of a numeric: the weight of an
 * integer is ndigits - 1, so this is the largest valid ndigits for an integer.
 */
#define MAX_PGDIGITS (MAX_WEIGHT + 1)
    """
    const int NUMERIC_POS
    const int NUMERIC_NEG
    const int NUMERIC_NAN
    const int NUMERIC_PINF
    const int NUMERIC_NINF
    const int MAX_WEIGHT
    const int MAX_DSCALE
    const int MAX_PGDIGITS


cdef extern from *:
    """
#include <Python.h>
#include <stdint.h>

/* Definition shims for decimal fast path:
 * The following definitions are taken from libmpdec and
 * CPython's _decimal.c to achieve ABI compatibility.
 *
 * WARNING: Whenever one of the used definitions change upstream
 * the ABI assumptions are likely to break and need to be adjusted.
 */

/* definitions taken from libmpdec (mpdecimal.h, version 4.0.1)
 * BSD-2-Clause-License
 * Copyright (c) 2008-2025 Stefan Krah. All rights reserved.
 */
#define MPD_UINT8_C(x) ((uint8_t)x)
#define MPD_POS                 MPD_UINT8_C(0)
#define MPD_NEG                 MPD_UINT8_C(1)
#define MPD_INF                 MPD_UINT8_C(2)
#define MPD_NAN                 MPD_UINT8_C(4)
#define MPD_SNAN                MPD_UINT8_C(8)
#define MPD_SPECIAL (MPD_INF|MPD_NAN|MPD_SNAN)

#define MPD_RDIGITS 19
typedef uint64_t mpd_uint_t;
typedef int64_t mpd_ssize_t;

typedef struct mpd_t {
    uint8_t flags;
    mpd_ssize_t exp;
    mpd_ssize_t digits;
    mpd_ssize_t len;
    mpd_ssize_t alloc;
    mpd_uint_t *data;
} mpd_t;

/* definitions taken from _decimal.c (CPython 3.15)
 * BSD-2-Clause-License
 * Copyright (c) 2008-2012 Stefan Krah. All rights reserved.
 */
#define _Py_DEC_MINALLOC 4

typedef struct {
    PyObject_HEAD
    Py_hash_t hash;
    mpd_t dec;
    mpd_uint_t data[_Py_DEC_MINALLOC];
} PyDecObject;

static const uint64_t POW10_U64[20] = {
    1ULL,
    10ULL,
    100ULL,
    1000ULL,
    10000ULL,
    100000ULL,
    1000000ULL,
    10000000ULL,
    100000000ULL,
    1000000000ULL,
    10000000000ULL,
    100000000000ULL,
    1000000000000ULL,
    10000000000000ULL,
    100000000000000ULL,
    1000000000000000ULL,
    10000000000000000ULL,
    100000000000000000ULL,
    1000000000000000000ULL,
    10000000000000000000ULL
};
    """
    enum:
        _Py_DEC_MINALLOC
    ctypedef uint64_t mpd_uint_t
    ctypedef int64_t mpd_ssize_t
    cdef struct mpd_t:
        uint8_t flags
        mpd_ssize_t exp
        mpd_ssize_t digits
        mpd_ssize_t len
        mpd_ssize_t alloc
        mpd_uint_t *data
    ctypedef struct PyDecObject:
        mpd_t dec
        mpd_uint_t data[_Py_DEC_MINALLOC]
    enum:
        MPD_NEG
        MPD_INF
        MPD_NAN
        MPD_SNAN
        MPD_SPECIAL
        MPD_RDIGITS
    const uint64_t POW10_U64[20]


cdef inline tuple check_decimal_abi():
    """
    _decimal.Decimal ABI guard.

    The guard is first funneling/narrowing to avoid segfaults
    by memory access in the canary tests:
    - must be 64bit platform
    - _decimal must be loaded
    - Decimal must point to _decimal.Decimal
    - _decimal must have __libmpdec_version__ attribute
    - Decimal size must match PyDecObject size

    Now we most likely have a libmpdec-based Decimal and can verify
    real memory layout safely in the final canary tests. Upon future changes
    in the shimmed cython and libmpdec structs these may fail again.
    """
    # only 64 bit is modelled in fast path
    if sizeof(void *) != 8:
        return (False, None)

    # check whether _decimal is loaded and not something else
    from decimal import Context, Decimal
    cdef object mod = sys.modules.get("_decimal")
    if mod is None:
        return (False, None)
    if getattr(mod, "Decimal", None) is not Decimal:
        return (False, None)

    if not hasattr(mod, "__libmpdec_version__"):
        return (False, "_decimal module lacks __libmpdec_version__")

    # spot size changes in Decimal object
    if Decimal.__basicsize__ != sizeof(PyDecObject):
        return (
            False,
            f"PyDecObject size mismatch: expected {sizeof(PyDecObject)}, "
            f"got {Decimal.__basicsize__}",
        )

    # canary 1: NaN, sNaN, -Infinity to check correct bit positions
    # fingerprinting first mpd_t byte, low segfault risk
    cdef object probe = Decimal("NaN")
    cdef mpd_t *dec = &(<PyDecObject *>probe).dec
    if (dec.flags & MPD_SPECIAL) != MPD_NAN:
        return (False, "mpd_t NaN flag mismatch")
    probe = Decimal("sNaN")
    dec = &(<PyDecObject *>probe).dec
    if (dec.flags & MPD_SPECIAL) != MPD_SNAN:
        return (False, "mpd_t sNaN flag mismatch")
    probe = Decimal("-Infinity")
    dec = &(<PyDecObject *>probe).dec
    if (dec.flags & (MPD_SPECIAL | MPD_NEG)) != (MPD_INF | MPD_NEG):
        return (False, "mpd_t Infinity flag mismatch")

    # canary 2: proper zero normalisation (string & tuple), inlined limbs
    probe = Decimal("-0000.000")
    dec = &(<PyDecObject *>probe).dec
    if (
        (dec.flags & (MPD_NEG | MPD_SPECIAL)) != MPD_NEG or
        dec.exp != -3 or
        dec.digits != 1 or
        dec.len != 1 or
        dec.alloc != _Py_DEC_MINALLOC or
        dec.data == NULL or
        dec.data != (<PyDecObject *>probe).data or
        dec.data[0] != 0
    ):
        return (False, "zero normalisation mismatch on string probe")

    probe = Decimal((1, (0, 0, 0, 0, 0), -3))
    dec = &(<PyDecObject *>probe).dec
    if (
        (dec.flags & (MPD_NEG | MPD_SPECIAL)) != MPD_NEG or
        dec.exp != -3 or
        dec.digits != 1 or
        dec.len != 1 or
        dec.alloc != _Py_DEC_MINALLOC or
        dec.data == NULL or
        dec.data != (<PyDecObject *>probe).data or
        dec.data[0] != 0
    ):
        return (False, "zero normalisation mismatch on tuple probe")

    # canary 3: multi limb number with sign and exp
    # fingerprinting mpd_t members in order, low segfault risk
    # limb count is <= _Py_DEC_MINALLOC, limbs get inlined:
    #       probe.dec.alloc == _Py_DEC_MINALLOC
    #       probe.dec.data == probe.data
    probe = Decimal("-12345678901234567890.12")
    dec = &(<PyDecObject *>probe).dec
    if (
        (dec.flags & (MPD_NEG | MPD_SPECIAL)) != MPD_NEG or
        dec.exp != -2 or
        dec.digits != 22 or
        dec.len != 2 or
        dec.alloc != _Py_DEC_MINALLOC or
        dec.data == NULL or
        dec.data != (<PyDecObject *>probe).data or
        dec.data[0] != 4567890123456789012ULL or
        dec.data[1] != 123ULL
    ):
        return (False, "mpd_t memory layout mismatch on standard decimal probe")

    # canary 4: 6 full 19-digit limbs (114 digits, heap allocated)
    # tests limb size, limb padding and limb order
    # fingerprinting important mpd_t members, low segfault risk
    # fingerprinting heap data portions, high isolated segfault risk,
    #   but we end up here with a high confidence from all previous checks
    # limb count is > _Py_DEC_MINALLOC, thus heap allocated:
    #       probe.dec.alloc == exact limb count (libmpdec does no over allocation)
    #       probe.dec.data != probe.data
    probe = Decimal("6" * 19 + "5" * 19 + "4" * 19 + "3" * 19 + "2" * 19 + "1" * 19)
    dec = &(<PyDecObject *>probe).dec
    if (
        dec.digits != 114 or
        dec.len != 6 or
        dec.alloc != 6 or
        dec.data == NULL or
        dec.data == (<PyDecObject *>probe).data or
        dec.data[0] != 1111111111111111111ULL or
        dec.data[1] != 2222222222222222222ULL or
        dec.data[2] != 3333333333333333333ULL or
        dec.data[3] != 4444444444444444444ULL or
        dec.data[4] != 5555555555555555555ULL or
        dec.data[5] != 6666666666666666666ULL
    ):
        return (False, "mpd_t limb layout mismatch on 114-digit probe")

    # canary 5: zero normalisation after heap-sized arithmetic
    ctx = Context(prec=100)
    probe = ctx.subtract(Decimal("1" * 80), Decimal("1" * 80))
    dec = &(<PyDecObject *>probe).dec
    if (
        dec.digits != 1 or
        dec.len != 1 or
        dec.data == NULL or
        dec.data[0] != 0
    ):
        return (False, "zero normalisation mismatch on arithmetic probe")

    return (True, None)


cdef inline void write_be16(uint8_t *buf, uint16_t val) noexcept nogil:
    cdef uint16_t be_val = endian.htobe16(val)
    memcpy(buf, &be_val, 2)


cdef inline void write_be64(uint8_t *buf, uint64_t val) noexcept nogil:
    cdef uint64_t be_val = endian.htobe64(val)
    memcpy(buf, &be_val, 8)


cdef inline void write_8digits_be(uint8_t* dst, uint32_t val32) noexcept nogil:
    cdef uint32_t be_val = endian.htobe32(
        ((val32 // 10000U) << 16) | (val32 % 10000U)
    )
    memcpy(dst, &be_val, 4)


cdef inline bint is_zero_block16(const uint8_t *p) noexcept nogil:
    cdef uint16_t v
    memcpy(&v, p, 2)
    return v == 0


@cython.cdivision(True)
cdef inline Py_ssize_t dump_decimal_to_numeric_binary_fast(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef mpd_t *dec = &(<PyDecObject *>obj).dec
    cdef uint8_t *out
    cdef uint8_t *digits_out
    cdef Py_ssize_t total_len
    cdef uint16_t dscale, sign
    cdef int pad_right
    cdef mpd_ssize_t max_blocks, weight
    cdef mpd_ssize_t i, last_idx, block_idx, end
    cdef int acc_digits, word_digits
    cdef mpd_uint_t word
    cdef uint64_t acc, lo8, hi11, header
    cdef uint32_t val32

    # 16bit header fields:
    # 1. ndigits
    # 2. weight
    # 3. sign/flags
    # 4. dscale

    # special cases: NaN and infinity
    if dec.flags & MPD_SPECIAL:
        total_len = offset + 8
        if PyByteArray_GET_SIZE(rv) < total_len:
            PyByteArray_Resize(rv, total_len)
        out = <uint8_t *>PyByteArray_AS_STRING(rv) + offset
        if dec.flags & (MPD_NAN | MPD_SNAN):
            sign = NUMERIC_NAN
        elif dec.flags & MPD_NEG:
            sign = NUMERIC_NINF
        else:
            sign = NUMERIC_PINF
        # ndigits:    0 << 48
        # weight:     0 << 32
        # sign/flags: sign << 16
        # dscale:     0
        write_be64(out, <uint64_t>sign << 16)
        return sizeof(uint64_t)

    if dec.exp < -MAX_DSCALE:
        raise e.DataError(
            "decimal too precise for PostgreSQL numeric binary format"
            f" (maximum {MAX_DSCALE} digits after the decimal point)"
        )
    dscale = <uint16_t>(-dec.exp) if dec.exp < 0 else 0

    # special case: zero
    # NOTE: assumes proper zero normalisation to one limb in libmpdec
    if dec.len == 0 or (dec.len == 1 and dec.data[0] == 0):
        total_len = offset + 8
        if PyByteArray_GET_SIZE(rv) < total_len:
            PyByteArray_Resize(rv, total_len)
        out = <uint8_t *>PyByteArray_AS_STRING(rv) + offset
        # NOTE: zero is always positive:
        # ndigits:      0 << 48
        # weight:       0 << 32
        # sign/flags: NUMERIC_POS << 16
        # dscale:       dscale
        header = <uint64_t>NUMERIC_POS << 16 | <uint64_t>dscale
        write_be64(out, header)
        return sizeof(uint64_t)

    # normal case: calculate padding, block count and weight
    pad_right = <int>(dec.exp & 3)
    max_blocks = (dec.digits + pad_right + 3) >> 2
    weight = ((dec.exp - pad_right) >> 2) + (max_blocks - 1)
    if not (-32768 <= weight <= MAX_WEIGHT):
        raise e.DataError(
            "decimal too large for PostgreSQL numeric binary format"
            f" (maximum {MAX_PGDIGITS} base-10000 digits)"
        )

    # adjust buffer size
    total_len = offset + 8 + max_blocks * 2
    if PyByteArray_GET_SIZE(rv) < total_len:
        PyByteArray_Resize(rv, total_len)
    out = <uint8_t *>PyByteArray_AS_STRING(rv) + offset

    # main loop
    block_idx = max_blocks
    digits_out = out + 8
    acc_digits = <int>pad_right
    acc = 0
    last_idx = dec.len - 1

    for i in range(last_idx):
        # algo - for every 19-digits block except the last one:
        # - split off 8 digits 2 times to fit in 32bit (for fast 32-bit div/mod)
        # - handle remaining digits in tail plus carry over for <4 digits
        word = dec.data[i]
        lo8 = word % 100000000ULL
        hi11 = word // 100000000ULL

        acc += lo8 * POW10_U64[acc_digits]
        val32 = <uint32_t>(acc % 100000000ULL)
        acc //= 100000000ULL
        block_idx -= 2
        write_8digits_be(digits_out + block_idx * 2, val32)

        acc += hi11 * POW10_U64[acc_digits]
        val32 = <uint32_t>(acc % 100000000ULL)
        acc //= 100000000ULL
        block_idx -= 2
        write_8digits_be(digits_out + block_idx * 2, val32)

        acc_digits += 3  # +11 digits (hi11) - 8 written digits
        if acc_digits >= 4:
            block_idx -= 1
            write_be16(digits_out + block_idx * 2, <uint16_t>(acc % 10000ULL))
            acc //= 10000ULL
            acc_digits -= 4

    # last block
    word = dec.data[last_idx]
    word_digits = <int>(dec.digits - last_idx * MPD_RDIGITS)

    if word_digits > 8:
        lo8 = word % 100000000ULL
        word //= 100000000ULL
        word_digits -= 8

        acc += lo8 * POW10_U64[acc_digits]
        val32 = <uint32_t>(acc % 100000000ULL)
        acc //= 100000000ULL
        block_idx -= 2
        write_8digits_be(digits_out + block_idx * 2, val32)

    # remaining 1..11 digits
    acc += word * POW10_U64[acc_digits]
    acc_digits += word_digits

    while acc_digits >= 4:
        block_idx -= 1
        write_be16(digits_out + block_idx * 2, <uint16_t>(acc % 10000ULL))
        acc //= 10000ULL
        acc_digits -= 4
    if acc_digits > 0:
        block_idx -= 1
        write_be16(digits_out + block_idx * 2, <uint16_t>acc)

    sign = NUMERIC_NEG if (dec.flags & MPD_NEG) else NUMERIC_POS

    # trim right zeros
    end = max_blocks
    while end > 0 and is_zero_block16(digits_out + (end - 1) * 2):
        end -= 1
    if end == 0:
        # defensive measure: found unnormalized zero, thus write zero
        weight = 0
        sign = NUMERIC_POS

    # write header
    header = (
        <uint64_t><uint16_t>end << 48 |
        <uint64_t><uint16_t>weight << 32 |
        <uint64_t>sign << 16 |
        <uint64_t>dscale
    )
    write_be64(out, header)

    # NOTE: end is the number of numeric digits (16bit blocks) after trimming
    return sizeof(uint64_t) + end * 2
