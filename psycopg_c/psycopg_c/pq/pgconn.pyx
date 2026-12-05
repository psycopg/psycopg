"""
psycopg_c.pq.PGconn object implementation.
"""

# Copyright (C) 2020 The Psycopg Team

cdef extern from * nogil:
    """
#if defined(_WIN32) || defined(WIN32) || defined(MS_WINDOWS)
    /* We don't need a real definition for this because Windows is not affected
     * by the issue caused by closing the fds after fork.
     */
    #define getpid() (0)
#else
    #include <unistd.h>
#endif
    """
    pid_t getpid()

cimport cython
from libc.stdio cimport fdopen
from cpython.mem cimport PyMem_Free, PyMem_Malloc
from cpython.bytes cimport PyBytes_AsString
from cpython.object cimport PyObject
from cpython.sequence cimport PySequence_Fast, PySequence_Fast_GET_ITEM
from cpython.sequence cimport PySequence_Fast_GET_SIZE
from cpython.memoryview cimport PyMemoryView_FromObject

import sys

from psycopg.pq import ContextVisibility, ErrorVerbosity
from psycopg.pq import Format as PqFormat
from psycopg.pq import Trace, version_pretty
from psycopg.pq.misc import PGnotify, _clean_error_message, connection_summary
from psycopg.pq._enums import ExecStatus
from psycopg._encodings import pg2pyenc

from psycopg_c.pq cimport PQBuffer


cdef object _check_supported(fname, int pgversion):
    if libpq.PG_VERSION_NUM < pgversion:
        raise e.NotSupportedError(
            f"{fname} requires libpq from PostgreSQL {version_pretty(pgversion)}"
            f" on the client; version {version_pretty(libpq.PG_VERSION_NUM)}"
            " available instead"
        )

cdef class PGconn:
    @staticmethod
    cdef PGconn _from_ptr(libpq.PGconn *ptr):
        cdef PGconn rv = PGconn.__new__(PGconn)
        rv._pgconn_ptr = ptr

        libpq.PQsetNoticeReceiver(
            ptr, <libpq.PQnoticeReceiver>notice_receiver, <void *>rv)
        _register_pgconn(rv)
        return rv

    def __cinit__(self):
        self._pgconn_ptr = NULL
        self._procpid = getpid()

    def __del__(self):
        # Close the connection only if it was created in this process,
        # not if this object is being GC'd after fork.
        if self._procpid == getpid():
            self.finish()

    def __dealloc__(self):
        # Normally already closed by __del__. Here the object can't be
        # referenced anymore: don't let the callbacks see it.
        if self._pgconn_ptr is not NULL and self._procpid == getpid():
            _finish_pgconn(self, self._pgconn_ptr, True)
            self._pgconn_ptr = NULL

    def __repr__(self) -> str:
        cls = f"{self.__class__.__module__}.{self.__class__.__qualname__}"
        info = connection_summary(self)
        return f"<{cls} {info} at 0x{id(self):x}>"

    @classmethod
    def connect(cls, const char *conninfo) -> PGconn:
        cdef libpq.PGconn* pgconn
        cdef PGconn rv

        prev_pending = getattr(_blocking, "pending", None)
        _blocking.pending = pending = [None]
        try:
            with nogil:
                pgconn = libpq.PQconnectdb(conninfo)
        finally:
            _blocking.pending = prev_pending

        if not pgconn:
            raise MemoryError("couldn't allocate PGconn")
        if pending[0] is not None:
            rv = pending[0]
            if rv._pgconn_ptr == pgconn:
                return rv
        return PGconn._from_ptr(pgconn)

    @classmethod
    def connect_start(cls, const char *conninfo) -> PGconn:
        cdef libpq.PGconn* pgconn = libpq.PQconnectStart(conninfo)
        if not pgconn:
            raise MemoryError("couldn't allocate PGconn")

        return PGconn._from_ptr(pgconn)

    def connect_poll(self) -> int:
        return _call_libpq_int(self, <conn_int_f>libpq.PQconnectPoll)

    def finish(self) -> None:
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            pgconn_ptr = self._pgconn_ptr
            self._pgconn_ptr = NULL
        # The pointer is cleared before PQfinish(), which can call back into
        # Python (e.g. the cleanup of an OAuth request): the object must
        # already look closed then.
        if pgconn_ptr is not NULL:
            _finish_pgconn(self, pgconn_ptr, False)

    @property
    def pgconn_ptr(self) -> int | None:
        cdef long long ptr = -1
        with cython.critical_section(self):
            if self._pgconn_ptr:
                ptr = <long long><void *>self._pgconn_ptr
        return ptr if ptr != -1 else None

    @property
    def info(self) -> list[ConninfoOption]:
        cdef libpq.PQconninfoOption *opts
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                opts = libpq.PQconninfo(pgconn_ptr)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if opts is NULL:
            raise MemoryError("couldn't allocate connection info")
        rv = _options_from_array(opts)
        libpq.PQconninfoFree(opts)
        return rv

    def reset(self) -> None:
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                with nogil:
                    libpq.PQreset(pgconn_ptr)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")

    def reset_start(self) -> None:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQresetStart(self._pgconn_ptr)
        if not rv:
            raise e.OperationalError("couldn't reset connection")

    def reset_poll(self) -> int:
        return _call_libpq_int(self, <conn_int_f>libpq.PQresetPoll)

    @classmethod
    def ping(self, const char *conninfo) -> int:
        return libpq.PQping(conninfo)

    @property
    def db(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQdb)

    @property
    def user(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQuser)

    @property
    def password(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQpass)

    @property
    def host(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQhost)

    @property
    def hostaddr(self) -> bytes:
        _check_supported("PQhostaddr", 120000)
        cdef char *rv = NULL
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQhostaddr(pgconn_ptr)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        assert rv is not NULL
        return rv

    @property
    def port(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQport)

    @property
    def tty(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQtty)

    @property
    def options(self) -> bytes:
        return _call_libpq_bytes(self, libpq.PQoptions)

    @property
    def status(self) -> int:
        cdef libpq.ConnStatusType rv
        with cython.critical_section(self):
            rv = libpq.PQstatus(self._pgconn_ptr)
        return rv

    @property
    def transaction_status(self) -> int:
        cdef libpq.PGTransactionStatusType rv
        with cython.critical_section(self):
            rv = libpq.PQtransactionStatus(self._pgconn_ptr)
        return rv

    def parameter_status(self, const char *name) -> bytes | None:
        cdef const char *rv = <const char *>_call_libpq_with_param(
            self, <conn_f_with_param>libpq.PQparameterStatus, name)
        if rv is not NULL:
            return rv
        else:
            return None

    @property
    def error_message(self) -> bytes:
        cdef char *rv
        with cython.critical_section(self):
            rv = libpq.PQerrorMessage(self._pgconn_ptr)
        return rv

    def get_error_message(self, encoding: str = "") -> str:
        return _clean_error_message(self.error_message, encoding or self._encoding)

    @property
    def _encoding(self) -> str:
        cdef const char *pgenc
        cdef int status
        with cython.critical_section(self):
            status = libpq.PQstatus(self._pgconn_ptr)
            if status == libpq.CONNECTION_OK:
                pgenc = libpq.PQparameterStatus(self._pgconn_ptr, b"client_encoding")
                if pgenc is NULL:
                    pgenc = b"UTF8"
        if status == libpq.CONNECTION_OK:
            return pg2pyenc(pgenc)
        else:
            return "utf-8"

    @property
    def protocol_version(self) -> int:
        return _call_libpq_int(self, <conn_int_f>libpq.PQprotocolVersion)

    @property
    def full_protocol_version(self) -> int:
        _check_supported("PQfullProtocolVersion", 180000)
        cdef int rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQfullProtocolVersion(pgconn_ptr)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        return rv

    @property
    def server_version(self) -> int:
        return _call_libpq_int(self, <conn_int_f>libpq.PQserverVersion)

    @property
    def socket(self) -> int:
        cdef int rv = _call_libpq_int(self, <conn_int_f>libpq.PQsocket)
        if rv == -1:
            raise e.OperationalError("the connection is lost")
        return rv

    @property
    def backend_pid(self) -> int:
        return _call_libpq_int(self, <conn_int_f>libpq.PQbackendPID)

    @property
    def needs_password(self) -> bool:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQconnectionNeedsPassword(self._pgconn_ptr)
        return bool(rv)

    @property
    def used_password(self) -> bool:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQconnectionUsedPassword(self._pgconn_ptr)
        return bool(rv)

    @property
    def used_gssapi(self) -> bool:
        _check_supported("PQconnectionUsedGSSAPI", 160000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQconnectionUsedGSSAPI(self._pgconn_ptr)
        return bool(rv)

    @property
    def ssl_in_use(self) -> bool:
        return bool(_call_libpq_int(self, <conn_int_f>libpq.PQsslInUse))

    def ssl_attribute(self, const char *name) -> bytes | None:
        cdef const char *rv = <const char *>_call_libpq_with_param(
            self, <conn_f_with_param>libpq.PQsslAttribute, name)
        if rv is not NULL:
            return rv
        else:
            return None

    @property
    def ssl_attribute_names(self) -> list[bytes]:
        cdef const char *const *names = NULL
        cdef libpq.PGconn *pgconn_ptr = NULL
        cdef list rv = []
        cdef int i = 0
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                names = libpq.PQsslAttributeNames(pgconn_ptr)
                if names is not NULL:
                    while names[i] is not NULL:
                        rv.append(names[i])
                        i += 1
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        return rv

    def exec_(self, const char *command) -> PGresult:
        cdef libpq.PGresult *pgresult
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                pgresult = libpq.PQexec(pgconn_ptr, command)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if pgresult is NULL:
            raise e.OperationalError(
                f"executing query failed: {self.get_error_message()}")
        return PGresult._from_ptr(pgresult, self)

    def send_query(self, const char *command) -> None:
        cdef int rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendQuery(pgconn_ptr, command)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending query failed: {self.get_error_message()}")

    def exec_params(
        self,
        const char *command,
        param_values: Sequence[bytes | None] | None,
        param_types: Sequence[int] | None = None,
        param_formats: Sequence[int] | None = None,
        int result_format = PqFormat.TEXT,
    ) -> PGresult:
        cdef Py_ssize_t cnparams
        cdef libpq.Oid *ctypes
        cdef char *const *cvalues
        cdef int *clengths
        cdef int *cformats
        cnparams, ctypes, cvalues, clengths, cformats = _query_params_args(
            param_values, param_types, param_formats)

        cdef libpq.PGconn *pgconn_ptr
        cdef libpq.PGresult *pgresult
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                pgresult = libpq.PQexecParams(
                    pgconn_ptr, command, <int>cnparams, ctypes,
                    <const char *const *>cvalues, clengths, cformats, result_format)
        _clear_query_params(ctypes, cvalues, clengths, cformats)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if pgresult is NULL:
            raise e.OperationalError(
                f"executing query failed: {self.get_error_message()}")
        return PGresult._from_ptr(pgresult, self)

    def send_query_params(
        self,
        const char *command,
        param_values: Sequence[bytes | None] | None,
        param_types: Sequence[int] | None = None,
        param_formats: Sequence[int] | None = None,
        int result_format = PqFormat.TEXT,
    ) -> None:
        cdef Py_ssize_t cnparams
        cdef libpq.Oid *ctypes
        cdef char *const *cvalues
        cdef int *clengths
        cdef int *cformats
        cnparams, ctypes, cvalues, clengths, cformats = _query_params_args(
            param_values, param_types, param_formats)

        cdef libpq.PGconn *pgconn_ptr
        cdef int rv
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendQueryParams(
                    pgconn_ptr, command, <int>cnparams, ctypes,
                    <const char *const *>cvalues, clengths, cformats, result_format)
        _clear_query_params(ctypes, cvalues, clengths, cformats)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending query and params failed: {self.get_error_message()}"
            )

    def send_prepare(
        self,
        const char *name,
        const char *command,
        param_types: Sequence[int] | None = None,
    ) -> None:
        cdef int i
        cdef types_fast
        cdef Py_ssize_t nparams = 0
        if param_types is not None:
            types_fast = PySequence_Fast(param_types, "'param_types' is not a sequence")
            nparams = PySequence_Fast_GET_SIZE(types_fast)

        cdef libpq.Oid *atypes = NULL
        if nparams:
            atypes = <libpq.Oid *>PyMem_Malloc(nparams * sizeof(libpq.Oid))
            for i in range(nparams):
                atypes[i] = <object>PySequence_Fast_GET_ITEM(types_fast, i)

        cdef libpq.PGconn *pgconn_ptr
        cdef int rv
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendPrepare(
                    pgconn_ptr, name, command, <int>nparams, atypes
                )
        PyMem_Free(atypes)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending query and params failed: {self.get_error_message()}"
            )

    def send_query_prepared(
        self,
        const char *name,
        param_values: Sequence[bytes | None] | None,
        param_formats: Sequence[int] | None = None,
        int result_format = PqFormat.TEXT,
    ) -> None:
        cdef Py_ssize_t cnparams
        cdef libpq.Oid *ctypes
        cdef char *const *cvalues
        cdef int *clengths
        cdef int *cformats
        cnparams, ctypes, cvalues, clengths, cformats = _query_params_args(
            param_values, None, param_formats)

        cdef libpq.PGconn *pgconn_ptr
        cdef int rv
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendQueryPrepared(
                    pgconn_ptr, name, <int>cnparams, <const char *const *>cvalues,
                    clengths, cformats, result_format)
        _clear_query_params(ctypes, cvalues, clengths, cformats)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending prepared query failed: {self.get_error_message()}"
            )

    def prepare(
        self,
        const char *name,
        const char *command,
        param_types: Sequence[int] | None = None,
    ) -> PGresult:
        cdef int i
        cdef types_fast
        cdef Py_ssize_t nparams = 0
        if param_types is not None:
            types_fast = PySequence_Fast(param_types, "'param_types' is not a sequence")
            nparams = PySequence_Fast_GET_SIZE(types_fast)

        cdef libpq.Oid *atypes = NULL
        if nparams:
            atypes = <libpq.Oid *>PyMem_Malloc(nparams * sizeof(libpq.Oid))
            for i in range(nparams):
                atypes[i] = <object>PySequence_Fast_GET_ITEM(types_fast, i)

        cdef libpq.PGconn *pgconn_ptr
        cdef libpq.PGresult *rv
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQprepare(
                    pgconn_ptr, name, command, <int>nparams, atypes)
        PyMem_Free(atypes)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if rv is NULL:
            raise e.OperationalError(
                f"preparing query failed: {self.get_error_message()}")
        return PGresult._from_ptr(rv, self)

    def exec_prepared(
        self,
        const char *name,
        param_values: Sequence[bytes] | None,
        param_formats: Sequence[int] | None = None,
        int result_format = PqFormat.TEXT,
    ) -> PGresult:
        cdef Py_ssize_t cnparams
        cdef libpq.Oid *ctypes
        cdef char *const *cvalues
        cdef int *clengths
        cdef int *cformats
        cnparams, ctypes, cvalues, clengths, cformats = _query_params_args(
            param_values, None, param_formats)

        cdef libpq.PGconn *pgconn_ptr
        cdef libpq.PGresult *rv
        with cython.critical_section(self), nogil:
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQexecPrepared(
                    pgconn_ptr, name, <int>cnparams,
                    <const char *const *>cvalues,
                    clengths, cformats, result_format)
        _clear_query_params(ctypes, cvalues, clengths, cformats)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if rv is NULL:
            raise e.OperationalError(
                f"executing prepared query failed: {self.get_error_message()}"
            )
        return PGresult._from_ptr(rv, self)

    def describe_prepared(self, const char *name) -> PGresult:
        cdef libpq.PGresult *rv = <libpq.PGresult *>_call_libpq_with_param(
            self, <conn_f_with_param>libpq.PQdescribePrepared, name)
        if rv is NULL:
            raise e.OperationalError(
                f"describe prepared failed: {self.get_error_message()}"
            )
        return PGresult._from_ptr(rv, self)

    def send_describe_prepared(self, const char *name) -> None:
        cdef int rv = _call_libpq_int_with_param(
            self, <conn_int_f_with_param>libpq.PQsendDescribePrepared, name)
        if not rv:
            raise e.OperationalError(
                f"sending describe prepared failed: {self.get_error_message()}"
            )

    def describe_portal(self, const char *name) -> PGresult:
        cdef libpq.PGresult *rv = <libpq.PGresult *>_call_libpq_with_param(
            self, <conn_f_with_param>libpq.PQdescribePortal, name)
        if rv is NULL:
            raise e.OperationalError(
                f"describe prepared failed: {self.get_error_message()}"
            )
        return PGresult._from_ptr(rv, self)

    def send_describe_portal(self, const char *name) -> None:
        cdef int rv = _call_libpq_int_with_param(
            self, <conn_int_f_with_param>libpq.PQsendDescribePortal, name)
        if not rv:
            raise e.OperationalError(
                f"sending describe prepared failed: {self.get_error_message()}"
            )

    def close_prepared(self, const char *name) -> PGresult:
        _check_supported("PQclosePrepared", 170000)
        cdef libpq.PGresult *rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQclosePrepared(pgconn_ptr, name)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if rv is NULL:
            raise e.OperationalError(
                f"close prepared failed: {self.get_error_message()}"
            )
        return PGresult._from_ptr(rv, self)

    def send_close_prepared(self, const char *name) -> None:
        _check_supported("PQsendClosePrepared", 170000)
        cdef int rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendClosePrepared(pgconn_ptr, name)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending close prepared failed: {self.get_error_message()}"
            )

    def close_portal(self, const char *name) -> PGresult:
        _check_supported("PQclosePortal", 170000)
        cdef libpq.PGresult *rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQclosePortal(pgconn_ptr, name)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if rv is NULL:
            raise e.OperationalError(
                f"close prepared failed: {self.get_error_message()}"
            )
        return PGresult._from_ptr(rv, self)

    def send_close_portal(self, const char *name) -> None:
        _check_supported("PQsendClosePortal", 170000)
        cdef int rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsendClosePortal(pgconn_ptr, name)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        if not rv:
            raise e.OperationalError(
                f"sending close prepared failed: {self.get_error_message()}"
            )

    def get_result(self) -> "PGresult" | None:
        cdef libpq.PGresult *pgresult
        with cython.critical_section(self):
            pgresult = libpq.PQgetResult(self._pgconn_ptr)
        if pgresult is NULL:
            return None
        return PGresult._from_ptr(pgresult, self)

    def consume_input(self) -> None:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQconsumeInput(self._pgconn_ptr)
        if 1 != rv:
            raise e.OperationalError(
                f"consuming input failed: {self.get_error_message()}")

    def is_busy(self) -> int:
        cdef int rv
        with cython.critical_section(self), nogil:
            rv = libpq.PQisBusy(self._pgconn_ptr)
        return rv

    @property
    def nonblocking(self) -> int:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQisnonblocking(self._pgconn_ptr)
        return rv

    @nonblocking.setter
    def nonblocking(self, int arg) -> None:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQsetnonblocking(self._pgconn_ptr, arg)
        if 0 > rv:
            raise e.OperationalError(
                f"setting nonblocking failed: {self.get_error_message()}")

    cpdef int flush(self) except -1:
        cdef int rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQflush(self._pgconn_ptr)
        if pgconn_ptr is NULL:
            raise e.OperationalError("flushing failed: the connection is closed")
        if rv < 0:
            raise e.OperationalError(f"flushing failed: {self.get_error_message()}")
        return rv

    def set_single_row_mode(self) -> None:
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQsetSingleRowMode(self._pgconn_ptr)
        if not rv:
            raise e.OperationalError("setting single row mode failed")

    def set_chunked_rows_mode(self, size: int) -> None:
        cdef int rv
        cdef int s = size
        with cython.critical_section(self):
            rv = libpq.PQsetChunkedRowsMode(self._pgconn_ptr, s)
        if not rv:
            raise e.OperationalError("setting chunked rows mode failed")

    def cancel_conn(self) -> PGcancelConn:
        _check_supported("PQcancelCreate", 170000)
        cdef libpq.PGcancelConn *ptr
        with cython.critical_section(self):
            ptr = libpq.PQcancelCreate(self._pgconn_ptr)
        if not ptr:
            raise e.OperationalError("couldn't create cancelConn object")
        return PGcancelConn._from_ptr(ptr)

    def get_cancel(self) -> PGcancel:
        cdef libpq.PGcancel *ptr
        with cython.critical_section(self):
            ptr = libpq.PQgetCancel(self._pgconn_ptr)
        if not ptr:
            raise e.OperationalError("couldn't create cancel object")
        return PGcancel._from_ptr(ptr)

    cpdef object notifies(self):
        cdef libpq.PGnotify *ptr
        with cython.critical_section(self), nogil:
            ptr = libpq.PQnotifies(self._pgconn_ptr)
        if ptr:
            ret = PGnotify(ptr.relname, ptr.be_pid, ptr.extra)
            libpq.PQfreemem(ptr)
            return ret
        else:
            return None

    def put_copy_data(self, buffer) -> int:
        cdef int rv
        cdef char *cbuffer
        cdef Py_ssize_t length

        _buffer_as_string_and_size(buffer, &cbuffer, &length)
        with cython.critical_section(self):
            rv = libpq.PQputCopyData(self._pgconn_ptr, cbuffer, <int>length)
        if rv < 0:
            raise e.OperationalError(
                f"sending copy data failed: {self.get_error_message()}")
        return rv

    def put_copy_end(self, error: bytes | None = None) -> int:
        cdef int rv
        cdef const char *cerr = NULL
        if error is not None:
            cerr = PyBytes_AsString(error)

        with cython.critical_section(self):
            rv = libpq.PQputCopyEnd(self._pgconn_ptr, cerr)
        if rv < 0:
            raise e.OperationalError(
                f"sending copy end failed: {self.get_error_message()}")
        return rv

    def get_copy_data(self, int async_) -> tuple[int, memoryview]:
        cdef char *buffer_ptr = NULL
        cdef int nbytes

        with cython.critical_section(self):
            nbytes = libpq.PQgetCopyData(self._pgconn_ptr, &buffer_ptr, async_)
        if nbytes == -2:
            raise e.OperationalError(
                f"receiving copy data failed: {self.get_error_message()}")
        if buffer_ptr is not NULL:
            data = PyMemoryView_FromObject(
                PQBuffer._from_buffer(<unsigned char *>buffer_ptr, nbytes))
            return nbytes, data
        else:
            return nbytes, b""  # won't parse it, doesn't really be memoryview

    def set_error_verbosity(self, verbosity: ErrorVerbosity) -> ErrorVerbosity:
        cdef libpq.PGVerbosity v = verbosity
        cdef libpq.PGVerbosity rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsetErrorVerbosity(pgconn_ptr, v)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        return ErrorVerbosity(rv)

    def set_error_context_visibility(
        self, visibility: ContextVisibility
    ) -> ContextVisibility:
        cdef libpq.PGContextVisibility v = visibility
        cdef libpq.PGContextVisibility rv
        cdef libpq.PGconn *pgconn_ptr
        with cython.critical_section(self):
            if (pgconn_ptr := self._pgconn_ptr) is not NULL:
                rv = libpq.PQsetErrorContextVisibility(pgconn_ptr, v)
        if pgconn_ptr is NULL:
            raise e.OperationalError("the connection is closed")
        return ContextVisibility(rv)

    def trace(self, fileno: int) -> None:
        if sys.platform != "linux":
            raise e.NotSupportedError("currently only supported on Linux")
        stream = fdopen(fileno, b"w")
        with cython.critical_section(self):
            libpq.PQtrace(self._pgconn_ptr, stream)

    def set_trace_flags(self, flags: Trace) -> None:
        _check_supported("PQsetTraceFlags", 140000)
        cdef int f = flags
        with cython.critical_section(self):
            libpq.PQsetTraceFlags(self._pgconn_ptr, f)

    def untrace(self) -> None:
        with cython.critical_section(self):
            libpq.PQuntrace(self._pgconn_ptr)

    def encrypt_password(
        self, const char *passwd, const char *user, algorithm = None
    ) -> bytes:
        _check_supported("PQencryptPasswordConn", 100000)

        cdef char *out
        cdef const char *calgo = NULL
        if algorithm:
            calgo = algorithm
        with cython.critical_section(self):
            out = libpq.PQencryptPasswordConn(self._pgconn_ptr, passwd, user, calgo)
        if not out:
            raise e.OperationalError(
                f"password encryption failed: {self.get_error_message()}"
            )

        rv = bytes(out)
        libpq.PQfreemem(out)
        return rv

    def change_password(
        self, const char *user, const char *passwd
    ) -> None:
        _check_supported("PQchangePassword", 170000)

        cdef libpq.PGresult *res
        with cython.critical_section(self):
            res = libpq.PQchangePassword(self._pgconn_ptr, user, passwd)
        if libpq.PQresultStatus(res) != ExecStatus.COMMAND_OK:
            raise e.OperationalError(
                f"failed to change password: {self.get_error_message()}"
            )

    def make_empty_result(self, int exec_status) -> PGresult:
        cdef libpq.PGresult *rv
        with cython.critical_section(self):
            rv = libpq.PQmakeEmptyPGresult(
                self._pgconn_ptr, <libpq.ExecStatusType>exec_status)
        if not rv:
            raise MemoryError("couldn't allocate empty PGresult")
        return PGresult._from_ptr(rv, self)

    @property
    def pipeline_status(self) -> int:
        """The current pipeline mode status.

        For libpq < 14.0, always returns 0 (PQ_PIPELINE_OFF).
        """
        if libpq.PG_VERSION_NUM < 140000:
            return libpq.PQ_PIPELINE_OFF
        cdef libpq.PGpipelineStatus rv
        with cython.critical_section(self):
            rv = libpq.PQpipelineStatus(self._pgconn_ptr)
        return rv

    def enter_pipeline_mode(self) -> None:
        """Enter pipeline mode.

        :raises ~psycopg.OperationalError: if entering pipeline mode failed.
        """
        _check_supported("PQenterPipelineMode", 140000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQenterPipelineMode(self._pgconn_ptr)
        if rv != 1:
            raise e.OperationalError("failed to enter pipeline mode")

    def exit_pipeline_mode(self) -> None:
        """Exit pipeline mode.

        :raises ~psycopg.OperationalError: if exiting pipeline mode failed.
        """
        _check_supported("PQexitPipelineMode", 140000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQexitPipelineMode(self._pgconn_ptr)
        if rv != 1:
            raise e.OperationalError(self.get_error_message())

    def pipeline_sync(self) -> None:
        """Mark a synchronization point in a pipeline.

        :raises ~psycopg.OperationalError: if the connection is not in pipeline mode
            or if sync failed.
        """
        _check_supported("PQpipelineSync", 140000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQpipelineSync(self._pgconn_ptr)
        if rv == 0:
            raise e.OperationalError("connection not in pipeline mode")
        if rv != 1:
            raise e.OperationalError("failed to sync pipeline")

    def send_pipeline_sync(self) -> None:
        """Mark a synchronization point in a pipeline without flushing.

        Unlike `pipeline_sync()`, the Sync message is not flushed to the
        server: the caller must call `flush()` to send it.

        :raises ~psycopg.OperationalError: if the connection is not in pipeline mode
            or if sending the sync failed.
        :raises ~psycopg.NotSupportedError: if the libpq version is older
            than 17.
        """
        _check_supported("PQsendPipelineSync", 170000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQsendPipelineSync(self._pgconn_ptr)
        if rv != 1:
            raise e.OperationalError(
                f"sending pipeline sync failed: {self.get_error_message()}")

    def send_flush_request(self) -> None:
        """Send a request for the server to flush its output buffer.

        :raises ~psycopg.OperationalError: if the flush request failed.
        """
        _check_supported("PQsendFlushRequest ", 140000)
        cdef int rv
        with cython.critical_section(self):
            rv = libpq.PQsendFlushRequest(self._pgconn_ptr)
        if rv == 0:
            raise e.OperationalError(
                f"flush request failed: {self.get_error_message()}")


cdef void *_call_libpq_with_param(
    PGconn self,
    conn_f_with_param func,
    const char *param
):
    cdef void *rv = NULL
    cdef libpq.PGconn *pgconn_ptr
    with cython.critical_section(self):
        if (pgconn_ptr := self._pgconn_ptr) is not NULL:
            rv = func(pgconn_ptr, param)
    if pgconn_ptr is NULL:
        raise e.OperationalError("the connection is closed")
    return rv


cdef int _call_libpq_int(PGconn self, conn_int_f func):
    cdef int rv
    cdef libpq.PGconn *pgconn_ptr
    with cython.critical_section(self):
        if (pgconn_ptr := self._pgconn_ptr) is not NULL:
            rv = func(pgconn_ptr)
    if pgconn_ptr is NULL:
        raise e.OperationalError("the connection is closed")
    return rv


cdef int _call_libpq_int_with_param(
    PGconn self,
    conn_int_f_with_param func,
    const char *param
):
    cdef int rv
    cdef libpq.PGconn *pgconn_ptr
    with cython.critical_section(self):
        if (pgconn_ptr := self._pgconn_ptr) is not NULL:
            rv = func(pgconn_ptr, param)
    if pgconn_ptr is NULL:
        raise e.OperationalError("the connection is closed")
    return rv


cdef bytes _call_libpq_bytes(PGconn self, conn_bytes_f func):
    cdef char *rv
    cdef libpq.PGconn *pgconn_ptr
    with cython.critical_section(self):
        if (pgconn_ptr := self._pgconn_ptr) is not NULL:
            rv = func(pgconn_ptr)
    if pgconn_ptr is NULL:
        raise e.OperationalError("the connection is closed")
    if rv is not NULL:
        return rv
    return b""


cdef void notice_receiver(void *arg, const libpq.PGresult *res_ptr) noexcept with gil:
    cdef PGconn pgconn = <object>arg
    if pgconn.notice_handler is None:
        return

    cdef PGresult res = PGresult._from_ptr(<libpq.PGresult *>res_ptr, pgconn)
    try:
        pgconn.notice_handler(res)
    except Exception as e:
        logger.exception("error in notice receiver: %s", e)
    finally:
        res._pgresult_ptr = NULL  # avoid destroying the pgresult_ptr


cdef (Py_ssize_t, libpq.Oid *, char * const*, int *, int *) _query_params_args(
    param_values: Sequence[bytes | None] | None,
    param_types: Sequence[int] | None,
    param_formats: Sequence[int] | None,
) except *:
    cdef int i

    cdef values_fast
    cdef types_fast
    cdef formats_fast

    cdef Py_ssize_t nparams = 0
    if param_values is not None:
        values_fast = PySequence_Fast(param_values, "'param_values' is not a sequence")
        nparams = PySequence_Fast_GET_SIZE(values_fast)

    if param_types is not None:
        types_fast = PySequence_Fast(param_types, "'param_types' is not a sequence")
        if PySequence_Fast_GET_SIZE(types_fast) != nparams:
            raise ValueError(
                f"got {nparams} param_values but {len(param_types)} param_types"
            )

    if param_formats is not None:
        formats_fast = PySequence_Fast(
            param_formats, "'param_formats' is not a sequence")
        if PySequence_Fast_GET_SIZE(formats_fast) != nparams:
            raise ValueError(
                f"got {nparams} param_values but {len(param_formats)} param_formats"
            )

    cdef char **aparams = NULL
    cdef int *alenghts = NULL
    cdef char *ptr
    cdef Py_ssize_t length

    if nparams:
        aparams = <char **>PyMem_Malloc(nparams * sizeof(char *))
        alenghts = <int *>PyMem_Malloc(nparams * sizeof(int))
        for i in range(nparams):
            obj = PySequence_Fast_GET_ITEM(values_fast, i)
            if obj != <PyObject *>None:
                # TODO: it is a leak if this fails (but it should only fail
                # on internal error, e.g. if obj is not a buffer)
                _buffer_as_string_and_size(<object>obj, &ptr, &length)
                aparams[i] = ptr
                alenghts[i] = <int>length
            else:
                aparams[i] = NULL
                alenghts[i] = 0

    cdef libpq.Oid *atypes = NULL
    if param_types is not None:
        atypes = <libpq.Oid *>PyMem_Malloc(nparams * sizeof(libpq.Oid))
        for i in range(nparams):
            atypes[i] = <object>PySequence_Fast_GET_ITEM(types_fast, i)

    cdef int *aformats = NULL
    if param_formats is not None:
        aformats = <int *>PyMem_Malloc(nparams * sizeof(int *))
        for i in range(nparams):
            aformats[i] = <object>PySequence_Fast_GET_ITEM(formats_fast, i)

    return (nparams, atypes, aparams, alenghts, aformats)


cdef void _clear_query_params(
    libpq.Oid *ctypes, char *const *cvalues, int *clenghst, int *cformats
):
    PyMem_Free(ctypes)
    PyMem_Free(<char **>cvalues)
    PyMem_Free(clenghst)
    PyMem_Free(cformats)
