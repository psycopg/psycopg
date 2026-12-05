"""
libpq Python wrapper using cython bindings.
"""

# Copyright (C) 2020 The Psycopg Team

from psycopg_c.pq cimport libpq

import logging

from psycopg import errors as e

logger = logging.getLogger("psycopg")

__impl__ = 'c'
__build_version__ = libpq.PG_VERSION_NUM


def version():
    return libpq.PQlibVersion()


include "pq/pgconn.pyx"
include "pq/pgresult.pyx"
include "pq/pgcancel.pyx"
include "pq/conninfo.pyx"
include "pq/escaping.pyx"
include "pq/pqbuffer.pyx"
include "pq/authdata.pyx"


# importing the ssl module sets up Python's libcrypto callbacks
import ssl  # no-cython-lint

# disable libcrypto setup in libpq, so it won't stomp on the callbacks
# that have already been set up
libpq.PQinitOpenSSL(1, 0)
