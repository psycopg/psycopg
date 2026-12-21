"""
Cython adapters for numeric types.
"""

# Copyright (C) 2020 The Psycopg Team

cimport cython
from libc.math cimport isinf
from cpython.exc cimport PyErr_Occurred
from cpython.mem cimport PyMem_Free
from libc.stdint cimport *
from libc.string cimport memcpy, memset, strlen
from cpython.dict cimport PyDict_GetItem, PyDict_SetItem
from cpython.long cimport PyLong_AsLongLong, PyLong_Check, PyLong_CheckExact
from cpython.long cimport PyLong_FromLong, PyLong_FromLongLong, PyLong_FromString
from cpython.long cimport PyLong_FromUnsignedLong, PyLong_FromUnsignedLongLong
from cpython.bytes cimport PyBytes_AS_STRING, PyBytes_AsStringAndSize
from cpython.float cimport PyFloat_AsDouble, PyFloat_FromDouble
from cpython.tuple cimport PyTuple_Check, PyTuple_GET_ITEM, PyTuple_GET_SIZE
from cpython.object cimport PyObject_TypeCheck, PyTypeObject
from cpython.unicode cimport PyUnicode_Check, PyUnicode_DecodeUTF8
from cpython.sequence cimport PySequence_Fast_GET_SIZE, PySequence_Fast_ITEMS
from cpython.sequence cimport PySequence_Tuple

import sys
from decimal import Context, Decimal, DefaultContext

from psycopg_c._psycopg cimport endian

import warnings

from psycopg import errors as e
from psycopg._wrappers import Int2, Int4, Int8, IntNumeric

from psycopg_c.types.mpdec cimport (
    MAX_DSCALE,
    MAX_PGDIGITS,
    MAX_WEIGHT,
    NUMERIC_NAN,
    NUMERIC_NEG,
    NUMERIC_NINF,
    NUMERIC_PINF,
    NUMERIC_POS,
    check_decimal_abi,
    dump_decimal_to_numeric_binary_fast,
)


cdef PyTypeObject *PyDec_Type = <PyTypeObject *>Decimal
cdef bint _use_fast_decimal
cdef str _decimal_abi_warning
_use_fast_decimal, _decimal_abi_warning = check_decimal_abi()
if _decimal_abi_warning is not None:
    warnings.warn(
        f"_decimal fastpath disabled ({_decimal_abi_warning}), "
        "falling back to slower Decimal conversion",
        RuntimeWarning,
        stacklevel=2,
    )


cdef extern from "Python.h":
    # work around https://github.com/cython/cython/issues/3909
    double PyOS_string_to_double(
        const char *s, char **endptr, PyObject *overflow_exception) except? -1.0
    char *PyOS_double_to_string(
        double val, char format_code, int precision, int flags, int *ptype
    ) except NULL
    int Py_DTSF_ADD_DOT_0
    long long PyLong_AsLongLongAndOverflow(object pylong, int *overflow) except? -1

    # Missing in cpython/unicode.pxd
    const char *PyUnicode_AsUTF8(object unicode) except NULL


# defined in numutils.c
cdef extern from *:
    """
int pg_lltoa(int64_t value, char *a);
#define MAXINT8LEN 20
    """
    int pg_lltoa(int64_t value, char *a)
    const int MAXINT8LEN


# global to hold types considered as integer python types
# _IntOrSubclassDumper and _MixedNumericDumper ctors
# change it to int or (int, numpy.integer) once
cdef object _int_classes = None


cdef int _int_classes_init() except -1:
    global _int_classes

    cdef bint done
    with _init_lock:
        done = _int_classes is not None
    if done:
        return 0

    if "numpy" in sys.modules:
        import numpy
        classes = (int, numpy.integer)
    else:
        classes = int

    # Don't write the global again if another thread got here first: the
    # threads which have seen it set read it without the lock, and replacing
    # the tuple would free the one they are using.
    with _init_lock:
        if _int_classes is None:
            _int_classes = classes
    return 0


cdef class _IntDumper(CDumper):

    format = PQ_TEXT

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_to_text(obj, rv, offset)

    def quote(self, obj) -> abc.Buffer | None:
        cdef Py_ssize_t length

        rv = PyByteArray_FromStringAndSize("", 0)
        if obj >= 0:
            length = self.cdump(obj, rv, 0)
        else:
            PyByteArray_Resize(rv, 23)
            rv[0] = b' '
            length = 1 + self.cdump(obj, rv, 1)

        PyByteArray_Resize(rv, length)
        return rv


cdef class _IntOrSubclassDumper(_IntDumper):

    format = PQ_TEXT

    def __cinit__(self, cls, context: AdaptContext | None = None):
        _int_classes_init()

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_or_sub_to_text(obj, rv, offset)


@cython.final
cdef class Int2Dumper(_IntOrSubclassDumper):

    oid = oids.INT2_OID


@cython.final
cdef class Int4Dumper(_IntOrSubclassDumper):

    oid = oids.INT4_OID


@cython.final
cdef class Int8Dumper(_IntOrSubclassDumper):

    oid = oids.INT8_OID


@cython.final
cdef class IntNumericDumper(_IntOrSubclassDumper):

    oid = oids.NUMERIC_OID


@cython.final
cdef class Int2BinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.INT2_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_to_int2_binary(obj, rv, offset)


@cython.final
cdef class Int4BinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.INT4_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_to_int4_binary(obj, rv, offset)


@cython.final
cdef class Int8BinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.INT8_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_to_int8_binary(obj, rv, offset)


cdef extern from *:
    """
/* Ratio between number of bits required to store a number and number of pg
 * decimal digits required (log(2) / log(10_000)).
 */
#define BIT_PER_PGDIGIT 0.07525749891599529

/* decimal digits per Postgres "digit" */
#define DEC_DIGITS 4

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
    const double BIT_PER_PGDIGIT
    const int DEC_DIGITS
    # commented out as imported above from mpdec.pxd
    # const int NUMERIC_POS
    # const int NUMERIC_NEG
    # const int NUMERIC_NAN
    # const int NUMERIC_PINF
    # const int NUMERIC_NINF
    # const int MAX_WEIGHT
    # const int MAX_DSCALE
    # const int MAX_PGDIGITS


# The smallest integer that doesn't fit in a numeric (10_000 ** MAX_PGDIGITS).
# It is a 131073 digits number, taking about 57KB, and it is only needed to
# check values of that size: calculate it on first use and cache it.
cdef object MAX_NUMERIC_INT = None


cdef object _get_max_numeric_int():
    global MAX_NUMERIC_INT

    with _init_lock:
        rv = MAX_NUMERIC_INT
    if rv is None:
        # Note: use pow(), not '**', which Cython would compile into a
        # C double pow(), returning inf instead of an exact integer.
        rv = pow(10_000, MAX_PGDIGITS)
        with _init_lock:
            MAX_NUMERIC_INT = rv
    return rv


@cython.final
cdef class IntNumericBinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.NUMERIC_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_int_to_numeric_binary(obj, rv, offset)


cdef class IntDumper(CDumper):

    format = PQ_TEXT

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        raise TypeError(
            f"{type(self).__name__} is a dispatcher to other dumpers:"
            " dump() is not supposed to be called"
        )

    cpdef get_key(self, obj, format):
        cdef long long val
        cdef int overflow

        val = PyLong_AsLongLongAndOverflow(obj, &overflow)
        if overflow:
            return IntNumeric

        if INT32_MIN <= val <= INT32_MAX:
            if INT16_MIN <= val <= INT16_MAX:
                return Int2
            else:
                return Int4
        else:
            if INT64_MIN <= val <= INT64_MAX:
                return Int8
            else:
                return IntNumeric

    _int2_dumper = Int2Dumper
    _int4_dumper = Int4Dumper
    _int8_dumper = Int8Dumper
    _int_numeric_dumper = IntNumericDumper

    cpdef upgrade(self, obj, format):
        cdef long long val
        cdef int overflow

        val = PyLong_AsLongLongAndOverflow(obj, &overflow)
        if overflow:
            return self._int_numeric_dumper(IntNumeric)

        if INT32_MIN <= val <= INT32_MAX:
            if INT16_MIN <= val <= INT16_MAX:
                return self._int2_dumper(Int2)
            else:
                return self._int4_dumper(Int4)
        else:
            if INT64_MIN <= val <= INT64_MAX:
                return self._int8_dumper(Int8)
            else:
                return self._int_numeric_dumper(IntNumeric)


@cython.final
cdef class IntBinaryDumper(IntDumper):

    format = PQ_BINARY

    _int2_dumper = Int2BinaryDumper
    _int4_dumper = Int4BinaryDumper
    _int8_dumper = Int8BinaryDumper
    _int_numeric_dumper = IntNumericBinaryDumper


@cython.final
cdef class IntLoader(CLoader):

    format = PQ_TEXT

    cdef object cload(self, const char *data, size_t length):
        # if the number ends with a 0 we don't need a copy
        if data[length] == b'\0':
            return PyLong_FromString(data, NULL, 10)

        # Otherwise we have to copy it aside
        if length > MAXINT8LEN:
            raise ValueError("string too big for an int")

        cdef char[MAXINT8LEN + 1] buf
        memcpy(buf, data, length)
        buf[length] = 0
        return PyLong_FromString(buf, NULL, 10)


@cython.final
cdef class Int2BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef int16_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        return PyLong_FromLong(<int16_t>endian.be16toh(bedata))


@cython.final
cdef class Int4BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef int32_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        return PyLong_FromLong(<int32_t>endian.be32toh(bedata))


@cython.final
cdef class Int8BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef int64_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        return PyLong_FromLongLong(<int64_t>endian.be64toh(bedata))


@cython.final
cdef class OidBinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef uint32_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        return PyLong_FromUnsignedLong(endian.be32toh(bedata))


@cython.final
cdef class Oid8BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef uint64_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        return PyLong_FromUnsignedLongLong(endian.be64toh(bedata))


cdef class _FloatDumper(CDumper):

    format = PQ_TEXT

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        cdef double d = PyFloat_AsDouble(obj)
        cdef char *out = PyOS_double_to_string(
            d, b'r', 0, Py_DTSF_ADD_DOT_0, NULL)
        cdef Py_ssize_t length = strlen(out)
        cdef char *tgt = CDumper.ensure_size(rv, offset, length)
        memcpy(tgt, out, length)
        PyMem_Free(out)
        return length

    def quote(self, obj) -> abc.Buffer | None:
        value = bytes(self.dump(obj))
        cdef PyObject *ptr = PyDict_GetItem(_special_float, value)
        if ptr != NULL:
            return <object>ptr

        # Prepend a space to negative numbers to avoid a possible `--` in the output.
        # Check the output instead of the sign to account for the negative 0.
        return b" " + value if PyBytes_AS_STRING(value)[0] == b'-' else value

cdef dict _special_float = {
    b"inf": b"'Infinity'::float8",
    b"-inf": b"'-Infinity'::float8",
    b"nan": b"'NaN'::float8",
}


@cython.final
cdef class FloatDumper(_FloatDumper):

    oid = oids.FLOAT8_OID


@cython.final
cdef class Float4Dumper(_FloatDumper):

    oid = oids.FLOAT4_OID


@cython.final
cdef class FloatBinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.FLOAT8_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        cdef double d = PyFloat_AsDouble(obj)
        cdef uint64_t ival
        memcpy(&ival, &d, sizeof(ival))
        cdef uint64_t beval = endian.htobe64(ival)
        cdef uint64_t *buf = <uint64_t *>CDumper.ensure_size(
            rv, offset, sizeof(beval))
        memcpy(buf, &beval, sizeof(beval))
        return sizeof(beval)


@cython.final
cdef class Float4BinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.FLOAT4_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        cdef double d = PyFloat_AsDouble(obj)
        cdef float f = <float>d
        if isinf(f) and not isinf(d):
            raise e.DataError(f"float out of range for float4: {obj}")
        cdef uint32_t ival
        memcpy(&ival, &f, sizeof(ival))
        cdef uint32_t beval = endian.htobe32(ival)
        cdef uint32_t *buf = <uint32_t *>CDumper.ensure_size(
            rv, offset, sizeof(beval))
        memcpy(buf, &beval, sizeof(beval))
        return sizeof(beval)


@cython.final
cdef class FloatLoader(CLoader):

    format = PQ_TEXT

    cdef object cload(self, const char *data, size_t length):
        cdef char *endptr
        cdef double d = PyOS_string_to_double(
            data, &endptr, <PyObject *>OverflowError)
        return PyFloat_FromDouble(d)


@cython.final
cdef class Float4BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef uint32_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        cdef uint32_t asint = endian.be32toh(bedata)
        cdef float f
        memcpy(&f, &asint, sizeof(asint))
        return PyFloat_FromDouble(f)


@cython.final
cdef class Float8BinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef uint64_t bedata
        _check_length(length, sizeof(bedata))
        memcpy(&bedata, data, sizeof(bedata))
        cdef uint64_t asint = endian.be64toh(bedata)
        cdef double d
        memcpy(&d, &asint, sizeof(asint))
        return PyFloat_FromDouble(d)


@cython.final
cdef class DecimalDumper(CDumper):

    format = PQ_TEXT
    oid = oids.NUMERIC_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_decimal_to_text(obj, rv, offset)

    def quote(self, obj) -> abc.Buffer | None:
        value = bytes(self.dump(obj))
        cdef PyObject *ptr = PyDict_GetItem(_special_decimal, value)
        if ptr != NULL:
            return <object>ptr

        # Prepend a space to negative numbers to avoid a possible `--` in the output.
        # Check the output instead of the sign to account for the negative 0.
        return b" " + value if PyBytes_AS_STRING(value)[0] == b'-' else value

cdef dict _special_decimal = {
    b"Infinity": b"'Infinity'::numeric",
    b"-Infinity": b"'-Infinity'::numeric",
    b"NaN": b"'NaN'::numeric",
}


@cython.final
cdef class NumericLoader(CLoader):

    format = PQ_TEXT

    cdef object cload(self, const char *data, size_t length):
        s = PyUnicode_DecodeUTF8(<char *>data, length, NULL)
        return Decimal(s)


cdef dict _decimal_special = {
    NUMERIC_NAN: Decimal("NaN"),
    NUMERIC_PINF: Decimal("Infinity"),
    NUMERIC_NINF: Decimal("-Infinity"),
}

cdef dict _contexts = {}
for _i in range(DefaultContext.prec):
    _contexts[_i] = DefaultContext


@cython.final
cdef class NumericBinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):

        cdef uint16_t behead[4]
        if length < sizeof(behead):
            raise e.DataError(f"bad numeric binary data: {length} bytes")
        memcpy(&behead, data, sizeof(behead))
        cdef uint16_t ndigits = endian.be16toh(behead[0])
        cdef int16_t weight = <int16_t>endian.be16toh(behead[1])
        cdef uint16_t sign = endian.be16toh(behead[2])
        cdef uint16_t dscale = endian.be16toh(behead[3])

        cdef int shift
        cdef int _i
        cdef PyObject *pctx
        cdef object key
        cdef const char *digitptr
        cdef uint16_t bedigit

        if sign == NUMERIC_POS or sign == NUMERIC_NEG:
            if length != (4 + ndigits) * sizeof(uint16_t):
                raise e.DataError("bad ndigits in numeric binary representation")

            val = 0
            digitptr = data + sizeof(behead)
            for _i in range(ndigits):
                memcpy(&bedigit, digitptr, sizeof(bedigit))
                digitptr += sizeof(bedigit)
                val *= 10_000
                val += endian.be16toh(bedigit)

            shift = dscale - (ndigits - weight - 1) * DEC_DIGITS

            key = (weight + 2) * DEC_DIGITS + dscale
            pctx = PyDict_GetItem(_contexts, key)
            if pctx == NULL:
                ctx = Context(prec=key)
                PyDict_SetItem(_contexts, key, ctx)
                pctx = <PyObject *>ctx

            return (
                Decimal(val if sign == NUMERIC_POS else -val)
                .scaleb(-dscale, <object>pctx)
                .shift(shift, <object>pctx)
            )
        else:
            try:
                return _decimal_special[sign]
            except KeyError:
                raise e.DataError(f"bad value for numeric sign: 0x{sign:X}")


@cython.final
cdef class DecimalBinaryDumperFast(CDumper):
    format = PQ_BINARY
    oid = oids.NUMERIC_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        if not PyObject_TypeCheck(obj, PyDec_Type):
            raise TypeError(
                f"class {type(self).__name__} cannot dump {type(obj).__name__}"
            )
        return dump_decimal_to_numeric_binary_fast(obj, rv, offset)


@cython.final
cdef class DecimalBinaryDumperSlow(CDumper):
    format = PQ_BINARY
    oid = oids.NUMERIC_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        return dump_decimal_to_numeric_binary(obj, rv, offset)


cdef class _MixedNumericDumper(CDumper):

    oid = oids.NUMERIC_OID

    def __cinit__(self, cls, context: AdaptContext | None = None):
        _int_classes_init()


@cython.final
cdef class NumericDumper(_MixedNumericDumper):

    format = PQ_TEXT

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        if type(obj) is int:  # fast path
            return dump_int_to_text(obj, rv, offset)
        elif isinstance(obj, Decimal):
            return dump_decimal_to_text(obj, rv, offset)
        elif isinstance(obj, _int_classes):
            return dump_int_to_text(obj, rv, offset)
        else:
            raise TypeError(
                f"class {type(self).__name__} cannot dump {type(obj).__name__}"
            )


@cython.final
cdef class NumericBinaryDumperFast(_MixedNumericDumper):
    format = PQ_BINARY

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        if PyObject_TypeCheck(obj, PyDec_Type):
            return dump_decimal_to_numeric_binary_fast(obj, rv, offset)
        if not PyLong_CheckExact(obj):
            if isinstance(obj, _int_classes):
                obj = int(obj)
            else:
                raise TypeError(
                    f"class {type(self).__name__} cannot dump {type(obj).__name__}"
                )
        return dump_int_to_numeric_binary(obj, rv, offset)


@cython.final
cdef class NumericBinaryDumperSlow(_MixedNumericDumper):
    format = PQ_BINARY

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        if isinstance(obj, Decimal):
            return dump_decimal_to_numeric_binary(obj, rv, offset)
        if not PyLong_CheckExact(obj):
            if isinstance(obj, _int_classes):
                obj = int(obj)
            else:
                raise TypeError(
                    f"class {type(self).__name__} cannot dump {type(obj).__name__}"
                )
        return dump_int_to_numeric_binary(obj, rv, offset)


if _use_fast_decimal:
    DecimalBinaryDumper = DecimalBinaryDumperFast
    NumericBinaryDumper = NumericBinaryDumperFast
else:
    DecimalBinaryDumper = DecimalBinaryDumperSlow
    NumericBinaryDumper = NumericBinaryDumperSlow
    del globals()["DecimalBinaryDumperFast"]
    del globals()["NumericBinaryDumperFast"]


cdef Py_ssize_t dump_decimal_to_text(obj, bytearray rv, Py_ssize_t offset) except -1:
    cdef char *src
    cdef Py_ssize_t length
    cdef char *buf

    b = bytes(str(obj), "utf-8")
    PyBytes_AsStringAndSize(b, &src, &length)

    if src[0] != b's':
        buf = CDumper.ensure_size(rv, offset, length)
        memcpy(buf, src, length)

    else:  # convert sNaN to NaN
        length = 3  # NaN
        buf = CDumper.ensure_size(rv, offset, length)
        memcpy(buf, b"NaN", length)

    return length


cdef extern from *:
    """
/* Weights of py digits into a pg digit according to their positions. */
static const int pydigit_weights[] = {1000, 100, 10, 1};
"""
    const int[4] pydigit_weights


cdef extern from "Python.h":
    # without except: handled explicitly with PyErr_Occurred
    long PyLong_AsLong_ptr "PyLong_AsLong"(PyObject *obj)
    # without except: handled by prior PyLong_Check
    long PyLong_AsLongAndOverflow(object obj, int *overflow)


cdef inline int get_digit(PyObject **items, Py_ssize_t idx) except -1:
    cdef unsigned long digit = <unsigned long>PyLong_AsLong_ptr(items[idx])
    if cython.unlikely(digit > 9):
        # handle something not int-like
        if PyErr_Occurred():
            return -1
        # digit was not in range 0..9
        raise e.DataError(f"invalid decimal digit: {<long>digit}")
    return <int>digit


@cython.cdivision(True)
cdef Py_ssize_t dump_decimal_to_numeric_binary(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef uint8_t *out
    cdef uint16_t *buf
    cdef uint64_t header
    cdef Py_ssize_t length, i
    cdef const char *bexp
    cdef object t = obj.as_tuple()

    if not PyTuple_Check(t) or PyTuple_GET_SIZE(t) != 3:
        raise e.DataError(f"unexpected result from as_tuple(): {t!r}")
    cdef long raw_sign = PyLong_AsLong_ptr(PyTuple_GET_ITEM(t, 0))
    if (<unsigned long>raw_sign) >= 2:
        if PyErr_Occurred():
            return -1
        raise e.DataError(f"invalid decimal sign: {raw_sign}")
    cdef uint16_t sign = NUMERIC_NEG if raw_sign else NUMERIC_POS
    cdef object digits_obj = <object>PyTuple_GET_ITEM(t, 1)
    cdef object pyexp = <object>PyTuple_GET_ITEM(t, 2)

    if cython.unlikely(not PyLong_Check(pyexp)):
        if not PyUnicode_Check(pyexp):
            raise e.DataError(f"invalid decimal exp: {pyexp!r}")
        # Handle inf, nan
        out = <uint8_t *>CDumper.ensure_size(rv, offset, sizeof(header))
        bexp = PyUnicode_AsUTF8(pyexp)
        if bexp[0] == b'n' or bexp[0] == b'N':
            sign = NUMERIC_NAN
        elif bexp[0] == b'F':
            sign = NUMERIC_NINF if sign else NUMERIC_PINF
        else:
            raise e.DataError(f"unexpected decimal exponent: {pyexp}")
        header = endian.htobe64(<uint64_t>sign << 16)
        memcpy(out, &header, sizeof(header))
        return sizeof(header)

    if cython.unlikely(not PyTuple_Check(digits_obj)):
        # defensive: in case a custom Decimal uses
        # list or iterator for digits tuple
        digits_obj = PySequence_Tuple(digits_obj)
    cdef PyObject **digits = PySequence_Fast_ITEMS(digits_obj)
    cdef Py_ssize_t ndigits = PySequence_Fast_GET_SIZE(digits_obj)

    # Find the last nonzero digit
    cdef Py_ssize_t nzdigits = ndigits
    while nzdigits > 0 and get_digit(digits, nzdigits - 1) == 0:
        nzdigits -= 1

    cdef int overflow = 0
    cdef Py_ssize_t exp = <Py_ssize_t>PyLong_AsLongAndOverflow(pyexp, &overflow)
    if cython.unlikely(overflow != 0):
        # got an absurd exp, we simply set exp out of bounds,
        # so the range checks below raise the appropriate DataError
        exp = -MAX_DSCALE - 1 if overflow < 0 else MAX_PGDIGITS * DEC_DIGITS + 1

    cdef Py_ssize_t dscale
    if exp <= 0:
        if exp < -MAX_DSCALE:
            raise e.DataError(
                "decimal too precise for PostgreSQL numeric binary format"
                f" (maximum {MAX_DSCALE} digits after the decimal point)"
            )
        dscale = -exp
    else:
        dscale = 0
        # A zero has no weight, so any exponent is acceptable for it.
        if nzdigits and exp > MAX_PGDIGITS * DEC_DIGITS:
            raise e.DataError(
                "decimal too large for PostgreSQL numeric binary format"
                f" (maximum {MAX_PGDIGITS} base-10000 digits)"
            )

    if nzdigits == 0:
        out = <uint8_t *>CDumper.ensure_size(rv, offset, sizeof(header))
        header = endian.htobe64(
            <uint64_t>NUMERIC_POS << 16 | <uint64_t><uint16_t>dscale
        )
        memcpy(out, &header, sizeof(header))
        return sizeof(header)

    if exp > 0:
        # align the py digits to the pg digits if there's some py exponent
        ndigits += exp % DEC_DIGITS

    # Equivalent of 0-padding left to align the py digits to the pg digits
    # but without changing the digits tuple.
    cdef Py_ssize_t wi = 0
    cdef Py_ssize_t mod = (ndigits - dscale) % DEC_DIGITS
    if mod < 0:
        # the difference between C and Py % operator
        mod += DEC_DIGITS
    if mod:
        wi = DEC_DIGITS - mod
        ndigits += wi

    # The weight is an int16: the digits before the decimal point are limited
    # even if the number of pg digits would fit in its uint16 field.
    # Note: ndigits + exp is a multiple of DEC_DIGITS, so C and Py division
    # agree on the result even if the value is negative.
    cdef Py_ssize_t weight = (ndigits + exp) // DEC_DIGITS - 1
    if weight > MAX_WEIGHT:
        raise e.DataError(
            "decimal too large for PostgreSQL numeric binary format"
            f" (maximum {MAX_PGDIGITS} base-10000 digits)"
        )

    cdef Py_ssize_t tmp = nzdigits + wi
    cdef Py_ssize_t pgdigits = tmp // DEC_DIGITS + (tmp % DEC_DIGITS and 1)
    length = sizeof(header) + pgdigits * sizeof(uint16_t)
    out = <uint8_t *>CDumper.ensure_size(rv, offset, length)

    header = endian.htobe64(
        <uint64_t><uint16_t>pgdigits << 48 |
        <uint64_t><uint16_t><int16_t>weight << 32 |
        <uint64_t>sign << 16 |
        <uint64_t><uint16_t>dscale
    )
    memcpy(out, &header, sizeof(header))
    buf = <uint16_t *>(out + sizeof(header))

    cdef uint16_t pgdigit = 0, bedigit
    for i in range(nzdigits):
        pgdigit += pydigit_weights[wi] * get_digit(digits, i)
        wi += 1
        if wi >= DEC_DIGITS:
            bedigit = endian.htobe16(pgdigit)
            memcpy(buf, &bedigit, sizeof(bedigit))
            buf += 1
            pgdigit = wi = 0

    if pgdigit:
        bedigit = endian.htobe16(pgdigit)
        memcpy(buf, &bedigit, sizeof(bedigit))

    return length


cdef Py_ssize_t dump_int_to_text(obj, bytearray rv, Py_ssize_t offset) except -1:
    cdef long long val
    cdef int overflow
    cdef char *buf
    cdef char *src
    cdef Py_ssize_t length

    val = PyLong_AsLongLongAndOverflow(obj, &overflow)
    if not overflow:
        buf = CDumper.ensure_size(rv, offset, MAXINT8LEN + 1)
        length = pg_lltoa(val, buf)
    else:
        b = bytes(str(obj), "utf-8")
        PyBytes_AsStringAndSize(b, &src, &length)
        buf = CDumper.ensure_size(rv, offset, length)
        memcpy(buf, src, length)

    return length


cdef Py_ssize_t dump_int_or_sub_to_text(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef long long val
    cdef int overflow
    cdef char *buf
    cdef char *src
    cdef Py_ssize_t length

    # Ensure an int or a subclass. The 'is' type check is fast.
    # Passing a float must give an error, but passing an Enum should work.
    if type(obj) is not int and not isinstance(obj, _int_classes):
        raise e.DataError(f"integer expected, got {type(obj).__name__!r}")

    val = PyLong_AsLongLongAndOverflow(obj, &overflow)
    if not overflow:
        buf = CDumper.ensure_size(rv, offset, MAXINT8LEN + 1)
        length = pg_lltoa(val, buf)
    else:
        b = bytes(str(obj), "utf-8")
        PyBytes_AsStringAndSize(b, &src, &length)
        buf = CDumper.ensure_size(rv, offset, length)
        memcpy(buf, src, length)

    return length


cdef Py_ssize_t dump_int_to_int2_binary(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef long long lval = PyLong_AsLongLong(obj)
    if not INT16_MIN <= lval <= INT16_MAX:
        raise e.DataError(f"int out of range for int2: {obj}")
    cdef int16_t val = <int16_t>lval
    cdef int16_t *buf = <int16_t *>CDumper.ensure_size(rv, offset, sizeof(val))
    cdef uint16_t beval = endian.htobe16(val)  # swap bytes if needed
    memcpy(buf, &beval, sizeof(beval))
    return sizeof(val)


cdef Py_ssize_t dump_int_to_int4_binary(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef long long lval = PyLong_AsLongLong(obj)
    if not INT32_MIN <= lval <= INT32_MAX:
        raise e.DataError(f"int out of range for int4: {obj}")
    cdef int32_t val = <int32_t>lval
    cdef int32_t *buf = <int32_t *>CDumper.ensure_size(rv, offset, sizeof(val))
    cdef uint32_t beval = endian.htobe32(val)  # swap bytes if needed
    memcpy(buf, &beval, sizeof(beval))
    return sizeof(val)


cdef Py_ssize_t dump_int_to_int8_binary(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    cdef int overflow
    cdef int64_t val = PyLong_AsLongLongAndOverflow(obj, &overflow)
    if overflow:
        raise e.DataError(f"int out of range for int8: {obj}")
    cdef int64_t *buf = <int64_t *>CDumper.ensure_size(rv, offset, sizeof(val))
    cdef uint64_t beval = endian.htobe64(val)  # swap bytes if needed
    memcpy(buf, &beval, sizeof(beval))
    return sizeof(val)


cdef Py_ssize_t dump_int_to_numeric_binary(
    obj, bytearray rv, Py_ssize_t offset
) except -1:
    # Calculate the number of PG digits required to store the number
    cdef Py_ssize_t nbits = obj.bit_length()
    cdef Py_ssize_t ndigits = <Py_ssize_t>(nbits * BIT_PER_PGDIGIT) + 1
    # ndigits is uint16 in the wire format, but the weight below is int16.
    # Since an integer's weight is ndigits - 1, MAX_PGDIGITS is the last
    # valid count.
    if ndigits > MAX_PGDIGITS:
        # The bit-length estimate may include one leading zero PG digit.
        # Resolve the boundary exactly before rejecting the value.
        if abs(obj) >= _get_max_numeric_int():
            raise e.DataError(
                "integer too large for PostgreSQL numeric binary format"
                f" (maximum {MAX_PGDIGITS} base-10000 digits)"
            )
        ndigits = MAX_PGDIGITS

    cdef uint16_t sign = NUMERIC_POS
    if obj < 0:
        sign = NUMERIC_NEG
        obj = -obj

    cdef Py_ssize_t length = sizeof(uint16_t) * (ndigits + 4)
    cdef uint16_t *buf
    buf = <uint16_t *><void *>CDumper.ensure_size(rv, offset, length)

    cdef uint16_t behead[4]
    behead[0] = endian.htobe16(<uint16_t>ndigits)
    behead[1] = endian.htobe16(<uint16_t>(ndigits - 1))  # weight
    behead[2] = endian.htobe16(sign)
    behead[3] = 0  # dscale
    memcpy(buf, behead, sizeof(behead))

    cdef int i = 4 + ndigits - 1
    cdef uint16_t rem, berem
    while obj:
        rem = obj % 10000
        obj //= 10000
        berem = endian.htobe16(rem)
        memcpy(buf + i, &berem, sizeof(berem))
        i -= 1
    while i > 3:
        memset(buf + i, 0, sizeof(buf[0]))
        i -= 1

    return length
