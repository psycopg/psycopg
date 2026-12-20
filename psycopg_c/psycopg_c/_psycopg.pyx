"""
psycopg_c._psycopg optimization module.

The module contains optimized C code used in preference to Python code
if a compiler is available.
"""

# Copyright (C) 2020 The Psycopg Team

cimport cython

from psycopg_c cimport pq
from psycopg_c.pq cimport libpq
from psycopg_c._psycopg cimport oids

import logging

from psycopg.pq import Format as _pq_Format
from psycopg.pq import abc
from psycopg._enums import PyFormat as _py_Format

logger = logging.getLogger("psycopg")

PQ_TEXT = _pq_Format.TEXT
PQ_BINARY = _pq_Format.BINARY

PG_AUTO = _py_Format.AUTO
PG_TEXT = _py_Format.TEXT
PG_BINARY = _py_Format.BINARY


cdef extern from *:
    """
/* Include this early to avoid a warning about redefined ARRAYSIZE in winnt.h */
#ifdef MS_WINDOWS
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#endif

#ifndef ARRAYSIZE
#define ARRAYSIZE(a) ((sizeof(a) / sizeof(*(a))))
#endif
    """
    int ARRAYSIZE(void *array)


# Protect the module globals initialised on first use.
#
# Take it before reading the global to decide if to initialise it, and to
# write it. Don't hold it while calling into Python (importing etc.). Code
# using the global after such check doesn't need the lock.
cdef cython.pymutex _init_lock

include "_psycopg/adapt.pyx"
include "_psycopg/copy.pyx"
include "_psycopg/generators.pyx"
include "_psycopg/transform.pyx"
include "_psycopg/waiting.pyx"

include "types/array.pyx"
include "types/datetime.pyx"
include "types/numeric.pyx"
include "types/bool.pyx"
include "types/numpy.pyx"
include "types/string.pyx"
include "types/uuid.pyx"
include "types/catalog.pyx"
