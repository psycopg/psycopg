"""
Cython adapters for catalog types.
"""

# Copyright (C) 2026 The Psycopg Team

cimport cython
from libc.stdio cimport snprintf
from libc.stdint cimport uint64_t
from libc.string cimport memcpy
from cpython.long cimport PyLong_AsUnsignedLongLong, PyLong_FromUnsignedLongLong
from cpython.object cimport PyObject
from cpython.unicode cimport PyUnicode_AsUTF8AndSize, PyUnicode_DecodeUTF8
from cpython.unicode cimport PyUnicode_FromStringAndSize


cdef extern from "Python.h":
    # Typed access to the type slots needed to create and hash a str subclass.
    ctypedef struct _lsn_typeobject "PyTypeObject":
        object (*tp_new)(_lsn_typeobject *, object, PyObject *)
        Py_hash_t (*tp_hash)(object) except -1


cdef int _lsn_parse(const char *data, Py_ssize_t length, uint64_t *out) noexcept:
    """Parse the text representation of a LSN.

    Same rules of the PostgreSQL pg_lsn input function: 1 to 8 hex digits on
    each side of the slash.

    Return 0 on success, -1 on error, without setting an exception.
    """
    cdef uint64_t parts[2]
    cdef int part = 0
    cdef int ndigits = 0
    cdef Py_ssize_t i
    cdef int8_t v

    parts[0] = parts[1] = 0

    for i in range(length):
        if data[i] == b"/":
            if part != 0 or ndigits == 0:
                return -1
            part = 1
            ndigits = 0
            continue

        # Index as unsigned: bytes >= 0x80 would read before the map.
        if (v := hex_to_int_map[<uint8_t>data[i]]) == -1 or ndigits >= 8:
            return -1
        parts[part] = (parts[part] << 4) | v
        ndigits += 1

    if part != 1 or ndigits == 0:
        return -1

    out[0] = (parts[0] << 32) | parts[1]
    return 0


cdef int _lsn_parse_str(object s, uint64_t *out) except -2:
    """Parse a LSN from a Python string.

    Return 0 on success, -1 on error, without setting an exception.
    """
    cdef Py_ssize_t length
    cdef const char *data
    try:
        data = PyUnicode_AsUTF8AndSize(s, &length)
    except UnicodeError:
        # e.g. lone surrogates
        return -1
    return _lsn_parse(data, length, out)


cdef int _lsn_from_str(object s, uint64_t *out) except -1:
    """Return the numeric value of a string (or Lsn), raise if not valid."""
    if isinstance(s, _Lsn):
        out[0] = (<_Lsn>s)._value
    elif _lsn_parse_str(s, out) < 0:
        raise ValueError(f"invalid Lsn value: {s!r}")
    return 0


cdef int _lsn_from_int(object value, uint64_t *out) except -1:
    """Return the numeric value of a Python int, raise if out of range."""
    try:
        out[0] = PyLong_AsUnsignedLongLong(value)
    except OverflowError:
        raise OverflowError(
            "Lsn value must be in the unsigned 64 bits range"
        ) from None
    return 0


cdef object _lsn_from_uint64(object cls, uint64_t value):
    """Return a new instance of `cls`, a `_Lsn` subclass, from its value."""
    cdef char buf[24]
    cdef int length = snprintf(
        buf, sizeof(buf), "%X/%X",
        <unsigned int>(value >> 32), <unsigned int>(value & 0xFFFFFFFF))
    cdef object s = PyUnicode_FromStringAndSize(buf, length)
    cdef _Lsn rv = <_Lsn>(<_lsn_typeobject *>_Lsn).tp_new(
        <_lsn_typeobject *>cls, (s,), NULL)
    rv._value = value
    return rv


cdef object _lsn_new(object cls, object value):
    """Implementation of `Lsn.__new__()`."""
    cdef uint64_t v
    if isinstance(value, str):
        _lsn_from_str(value, &v)
    elif isinstance(value, int):
        _lsn_from_int(value, &v)
    else:
        raise TypeError(
            f"Lsn() argument must be int or str, not {type(value).__name__}"
        )
    return _lsn_from_uint64(cls, v)


cdef class _Lsn(str):
    """C implementation of the `Lsn` object.

    The object exposed to Python is the `Lsn` subclass: an extension type
    cannot choose the string to pass to `str.__new__()`, so it cannot
    normalise its own value.
    """

    cdef uint64_t _value
    cdef object __weakref__

    def __repr__(self) -> str:
        return f"{type(self).__name__}({str.__repr__(self)})"

    def __reduce__(self):
        return (type(self), (PyLong_FromUnsignedLongLong(self._value),))

    def __int__(self) -> int:
        return PyLong_FromUnsignedLongLong(self._value)

    def __bool__(self) -> bool:
        return self._value != 0

    def __add__(self, other):
        if isinstance(other, int):
            return _lsn_new(Lsn, PyLong_FromUnsignedLongLong(self._value) + other)
        return NotImplemented

    def __radd__(self, other):
        if isinstance(other, int):
            return _lsn_new(Lsn, other + PyLong_FromUnsignedLongLong(self._value))
        return NotImplemented

    def __sub__(self, other):
        cdef uint64_t v
        if isinstance(other, _Lsn):
            # The difference doesn't fit in any C integer type.
            if self._value >= (v := (<_Lsn>other)._value):
                return PyLong_FromUnsignedLongLong(self._value - v)
            else:
                return -PyLong_FromUnsignedLongLong(v - self._value)
        if isinstance(other, int):
            return _lsn_new(Lsn, PyLong_FromUnsignedLongLong(self._value) - other)
        return NotImplemented

    # Equality with a str compares the value, so it is case insensitive and
    # ignores leading zeros. The hash is the one of the canonical string, so
    # only canonical strings can be used to look up Lsn keys in a dict.
    def __eq__(self, other):
        cdef uint64_t v
        if isinstance(other, _Lsn):
            return self._value == (<_Lsn>other)._value
        if isinstance(other, str):
            if _lsn_parse_str(other, &v) < 0:
                return False
            return self._value == v
        return NotImplemented

    def __ne__(self, other):
        cdef uint64_t v
        if isinstance(other, _Lsn):
            return self._value != (<_Lsn>other)._value
        if isinstance(other, str):
            if _lsn_parse_str(other, &v) < 0:
                return True
            return self._value != v
        return NotImplemented

    def __hash__(self):
        return (<_lsn_typeobject *>str).tp_hash(self)

    def __lt__(self, other):
        cdef uint64_t v
        if isinstance(other, str):
            _lsn_from_str(other, &v)
            return self._value < v
        return NotImplemented

    def __le__(self, other):
        cdef uint64_t v
        if isinstance(other, str):
            _lsn_from_str(other, &v)
            return self._value <= v
        return NotImplemented

    def __gt__(self, other):
        cdef uint64_t v
        if isinstance(other, str):
            _lsn_from_str(other, &v)
            return self._value > v
        return NotImplemented

    def __ge__(self, other):
        cdef uint64_t v
        if isinstance(other, str):
            _lsn_from_str(other, &v)
            return self._value >= v
        return NotImplemented


class Lsn(_Lsn):
    """PostgreSQL LSN (Log Sequence Number).

    Subclass of ``str`` so existing code that receives ``pg_lsn`` as a plain
    string continues to work. Ordering operators use integer comparison, which
    is correct for LSNs (string ordering is wrong when the hex segments differ
    in digit count, e.g. ``"F/0"`` vs ``"10/0"``).
    """

    __module__ = "psycopg.types.catalog"
    __slots__ = ()

    def __new__(cls, value):
        return _lsn_new(cls, value)


@cython.final
cdef class LsnLoader(CLoader):

    format = PQ_TEXT

    cdef object cload(self, const char *data, size_t length):
        cdef uint64_t value
        if _lsn_parse(data, length, &value) < 0:
            s = PyUnicode_DecodeUTF8(data, length, "replace")
            raise e.DataError(f"invalid Lsn value: {s!r}")
        return _lsn_from_uint64(Lsn, value)


@cython.final
cdef class LsnBinaryLoader(CLoader):

    format = PQ_BINARY

    cdef object cload(self, const char *data, size_t length):
        cdef uint64_t bedata
        if length != sizeof(bedata):
            raise e.DataError("invalid Lsn data")
        memcpy(&bedata, data, sizeof(bedata))
        return _lsn_from_uint64(Lsn, endian.be64toh(bedata))


@cython.final
cdef class LsnDumper(CDumper):

    format = PQ_TEXT
    oid = oids.PG_LSN_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        cdef Py_ssize_t length
        cdef const char *src = PyUnicode_AsUTF8AndSize(obj, &length)
        cdef char *buf = CDumper.ensure_size(rv, offset, length)
        memcpy(buf, src, length)
        return length


@cython.final
cdef class LsnBinaryDumper(CDumper):

    format = PQ_BINARY
    oid = oids.PG_LSN_OID

    cdef Py_ssize_t cdump(self, obj, bytearray rv, Py_ssize_t offset) except -1:
        cdef uint64_t value
        if isinstance(obj, _Lsn):
            value = (<_Lsn>obj)._value
        else:
            _lsn_from_int(int(obj), &value)

        cdef uint64_t beval = endian.htobe64(value)
        cdef char *buf = CDumper.ensure_size(rv, offset, sizeof(beval))
        memcpy(buf, &beval, sizeof(beval))
        return sizeof(beval)
