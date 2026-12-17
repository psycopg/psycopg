"""
C optimized functions to manipulate arrays
"""

# Copyright (C) 2022 The Psycopg Team

import cython

from cpython.mem cimport PyMem_Free, PyMem_Realloc
from cpython.ref cimport Py_INCREF
from libc.stdint cimport int32_t, uint32_t
from libc.string cimport strchr
from cpython.list cimport PyList_Append, PyList_GET_ITEM, PyList_GET_SIZE, PyList_New
from cpython.list cimport PyList_SET_ITEM
from cpython.object cimport PyObject

from psycopg_c._psycopg cimport endian
from psycopg_c.pq.libpq cimport Oid

from psycopg import errors as e


cdef extern from *:
    """
/* Defined in PostgreSQL in src/include/utils/array.h */
#define MAXDIM 6
    """
    const int MAXDIM


cdef class ArrayLoader(_CRecursiveLoader):

    format = PQ_TEXT
    base_oid = 0
    delimiter = b","

    cdef PyObject *row_loader
    cdef char cdelim

    # A memory area which used to unescape elements.
    # Keep it here to avoid a malloc per element and to set up exceptions
    # to make sure to free it on error.
    cdef char *scratch
    cdef size_t sclen

    def __cinit__(self, oid: int, context: AdaptContext | None = None):
        # Create the element loader now: the connection might be closed
        # by the time data is loaded (#1428).
        self.row_loader = self._tx._c_get_loader(
            <PyObject *>self.base_oid, <PyObject *>PQ_TEXT)
        self.cdelim = self.delimiter[0]

    cdef object cload(self, const char *data, size_t length):
        return _array_load_text(
            data, length, self.row_loader, self.cdelim,
            &(self.scratch), &(self.sclen))

    def __dealloc__(self):
        PyMem_Free(self.scratch)


@cython.final
cdef class ArrayBinaryLoader(_CRecursiveLoader):

    format = PQ_BINARY

    cdef PyObject *row_loader

    def __cinit__(self, oid: int, context: AdaptContext | None = None):
        # The element oid is in the data, but if the array type is known,
        # create the element loader now, while the connection is still open.
        info = self._tx.adapters.types.get(oid)
        if info is not None and info.array_oid == oid:
            self._tx._c_get_loader(<PyObject *>info.oid, <PyObject *>PQ_BINARY)

    cdef object cload(self, const char *data, size_t length):
        rv = _array_load_binary(data, length, self._tx, &(self.row_loader))
        return rv


cdef object _array_load_text(
    const char *buf, size_t length, PyObject *row_loader, char cdelim,
    char **scratch, size_t *sclen
):
    if length == 0:
        raise e.DataError("malformed array: empty data")

    cdef const char *end = buf + length

    # Remove the dimensions information prefix (``[...]=``)
    if buf[0] == b"[":
        buf = strchr(buf + 1, b'=')
        if buf == NULL:
            raise e.DataError("malformed array: no '=' after dimension information")
        buf += 1

    # TODO: further optimization: pre-scan the array to find the array
    # dimensions, so that we can preallocate the list sized instead of calling
    # append, which is the dominating operation

    cdef list stack = []
    cdef list a = []
    rv = a
    cdef PyObject *tmp

    cdef CLoader cloader = None
    cdef object pyload = None
    if (<RowLoader>row_loader).cloader is not None:
        cloader = (<RowLoader>row_loader).cloader
    else:
        pyload = (<RowLoader>row_loader).loadfunc

    while buf < end:
        if buf[0] == b'{':
            if stack:
                tmp = PyList_GET_ITEM(stack, PyList_GET_SIZE(stack) - 1)
                PyList_Append(<object>tmp, a)
            PyList_Append(stack, a)
            a = []
            buf += 1

        elif buf[0] == b'}':
            if not stack:
                raise e.DataError("malformed array: unexpected '}'")
            rv = stack.pop()
            buf += 1

        elif buf[0] == cdelim:
            buf += 1

        else:
            v = _parse_token(
                &buf, end, cdelim, scratch, sclen, cloader, pyload)
            if not stack:
                raise e.DataError("malformed array: missing initial '{'")
            tmp = PyList_GET_ITEM(stack, PyList_GET_SIZE(stack) - 1)
            PyList_Append(<object>tmp, v)

    return rv


cdef object _parse_token(
    const char **bufptr, const char *bufend, char cdelim,
    char **scratch, size_t *sclen, CLoader cloader, object load
):
    cdef const char *start = bufptr[0]
    cdef int has_quotes = start[0] == b'"'
    cdef int quoted = has_quotes
    cdef int num_escapes = 0
    cdef int escaped = 0

    if has_quotes:
        start += 1
    cdef const char *end = start
    cdef const char *closing = NULL

    while end < bufend:
        if escaped:
            escaped = 0
        elif (end[0] == cdelim or end[0] == b'}') and not quoted:
            break
        elif end[0] == b'\\':
            num_escapes += 1
            escaped = 1
        elif end[0] == b'"' and quoted:
            quoted = 0
            closing = end
        end += 1
    else:
        raise e.DataError("malformed array: hit the end of the buffer")

    # Return the new position for the buffer
    bufptr[0] = end
    if has_quotes:
        end -= 1
        if end != closing:
            raise e.DataError("malformed array: unexpected data after quotes")

    cdef Py_ssize_t length = (end - start)
    if length == 4 and not has_quotes \
            and start[0] == b'N' and start[1] == b'U' \
            and start[2] == b'L' and start[3] == b'L':
        return None

    cdef const char *src
    cdef char *tgt
    cdef char *tmp
    cdef size_t unesclen

    if not num_escapes:
        if cloader is not None:
            return cloader.cload(start, length)
        else:
            b = start[:length]
            return load(b)

    else:
        # The unescaped token is shorter than the escaped one, but be
        # defensive: don't rely on num_escapes to size the buffer.
        unesclen = length + 1
        if unesclen > sclen[0]:
            tmp = <char *>PyMem_Realloc(scratch[0], unesclen)
            if tmp is NULL:
                raise MemoryError
            scratch[0] = tmp
            sclen[0] = unesclen

        src = start
        tgt = scratch[0]
        while src < end:
            if src[0] == b'\\':
                src += 1
                if src >= end:
                    break
            tgt[0] = src[0]
            src += 1
            tgt += 1

        tgt[0] = b'\x00'
        length = tgt - scratch[0]

        if cloader is not None:
            return cloader.cload(scratch[0], length)
        else:
            b = scratch[0][:length]
            return load(b)


@cython.cdivision(True)
cdef object _array_load_binary(
    const char *buf, size_t length, Transformer tx, PyObject **row_loader_ptr
):
    # head is ndims, hasnull, elem oid
    cdef uint32_t[3] behead
    if length < sizeof(behead):
        raise e.DataError("malformed array: truncated header")
    memcpy(behead, buf, sizeof(behead))
    cdef int ndims = endian.be32toh(behead[0])

    if ndims <= 0:
        return []
    elif ndims > MAXDIM:
        raise e.DataError(
            r"unexpected number of dimensions %s exceeding the maximum allowed %s"
            % (ndims, MAXDIM)
        )

    cdef size_t headlen = sizeof(behead) + 2 * ndims * sizeof(uint32_t)
    if length < headlen:
        raise e.DataError("malformed array: truncated dimensions")

    cdef object oid
    if row_loader_ptr[0] == NULL:
        oid = <Oid>endian.be32toh(behead[2])
        row_loader_ptr[0] = tx._c_get_loader(<PyObject *>oid, <PyObject *>PQ_BINARY)

    cdef Py_ssize_t[MAXDIM] dims
    cdef int i
    cdef uint32_t bedata
    cdef const char *dimptr = buf + sizeof(behead)
    for i in range(ndims):
        # Every dimension is dim, lower bound
        memcpy(&bedata, dimptr, sizeof(bedata))
        dimptr += 2 * sizeof(uint32_t)
        dims[i] = endian.be32toh(bedata)
        if dims[i] == 0:
            return []

    # Every item takes at least the 4 bytes of its length: don't allocate
    # the lists for more items than the data can contain.
    cdef size_t maxitems = (length - headlen) // sizeof(uint32_t)
    cdef size_t nitems = 1
    for i in range(ndims):
        if <size_t>dims[i] > maxitems // nitems:
            raise e.DataError("malformed array: more items than data")
        nitems *= <size_t>dims[i]

    cdef const char *end = buf + length
    buf += headlen
    out = _array_load_binary_rec(ndims, dims, &buf, end, row_loader_ptr[0])
    return out


cdef object _array_load_binary_rec(
    Py_ssize_t ndims, Py_ssize_t *dims, const char **bufptr, const char *end,
    PyObject *row_loader
):
    cdef const char *buf
    cdef Py_ssize_t i
    cdef uint32_t besize
    cdef int32_t size
    cdef object val

    cdef Py_ssize_t nelems = dims[0]
    cdef list out = PyList_New(nelems)

    if ndims == 1:
        buf = bufptr[0]
        for i in range(nelems):
            if end - buf < <Py_ssize_t>sizeof(besize):
                raise e.DataError("malformed array: truncated item length")
            memcpy(&besize, buf, sizeof(besize))
            size = <int32_t>endian.be32toh(besize)
            buf += sizeof(besize)
            if size == -1:
                val = None
            elif size < 0 or size > end - buf:
                raise e.DataError("malformed array: item length exceeding data")
            else:
                if (<RowLoader>row_loader).cloader is not None:
                    val = (<RowLoader>row_loader).cloader.cload(buf, size)
                else:
                    val = (<RowLoader>row_loader).loadfunc(buf[:size])
                buf += size

            Py_INCREF(val)
            PyList_SET_ITEM(out, i, val)

        bufptr[0] = buf

    else:
        for i in range(nelems):
            val = _array_load_binary_rec(
                ndims - 1, dims + 1, bufptr, end, row_loader)
            Py_INCREF(val)
            PyList_SET_ITEM(out, i, val)

    return out
