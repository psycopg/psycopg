from __future__ import annotations

import pytest

import psycopg
from psycopg.conninfo import make_conninfo


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "pgbouncer_skip(reason): skip the test if connecting through PgBouncer,"
        " for known reasons",
    )


@pytest.fixture(scope="session")
def session_pgbouncer(session_dsn):
    """Return the `PgBouncer` the tests connect through, `None` if none."""
    with psycopg.connect(session_dsn) as conn:
        return PgBouncer.from_connection(conn, session_dsn)


@pytest.fixture(autouse=True)
def check_pgbouncer_skip(request):
    """Skip the tests with the `pgbouncer_skip` marker, if needed."""
    for mark in request.node.iter_markers(name="pgbouncer_skip"):
        pgbouncer = request.getfixturevalue("session_pgbouncer")
        if msg := check_pgbouncer(pgbouncer, mark):
            pytest.skip(msg)


@pytest.fixture
def pgbouncer(session_pgbouncer):
    """
    Return the `PgBouncer` the tests connect through, skip the test if none.

    The settings changed by the test are restored at the end.
    """
    if not session_pgbouncer:
        pytest.skip("not connected through PgBouncer")

    try:
        yield session_pgbouncer
    finally:
        session_pgbouncer.restore_settings()


class PgBouncer:
    """
    The PgBouncer the tests connect through.

    `get_dsn()` and `change_setting()` need the configuration in
    tools/ci/pgbouncer/.
    """

    def __init__(self, dsn: str, can_prepare: bool, reports_settings: bool):
        self.dsn = dsn
        self.can_prepare = can_prepare
        self.reports_settings = reports_settings
        self._changed: dict[str, str] = {}

    @classmethod
    def from_connection(cls, conn, dsn):
        """
        Return a `PgBouncer` instance, None if `conn` doesn't go through it.

        PgBouncer reports its version only from 1.26. But all the versions give
        the client a pid which is not the one of the server process.
        """
        if conn.info.vendor != "PostgreSQL":
            return None
        cur = conn.execute("select pg_backend_pid()")
        if cur.fetchone()[0] == conn.pgconn.backend_pid:
            return None

        # The default is None if PgBouncer reports not to support them.
        return cls(
            dsn,
            can_prepare=conn.prepare_threshold is not None,
            reports_settings=bool(conn.info.parameter_status("pgbouncer.version")),
        )

    def get_dsn(self, pool_mode: str) -> str:
        """Return the dsn of a database in the pool mode requested."""
        return make_conninfo(self.dsn, dbname=f"{pool_mode}_mode")

    def change_setting(self, name: str, value: object) -> None:
        """Change a setting for the clients connecting from now on."""
        with self._connect_console() as console:
            config = {row[0]: row[1] for row in console.execute("show config")}
            self._changed.setdefault(name, config[name])
            console.execute(f"set {name} = '{value}'")

    def restore_settings(self) -> None:
        """Restore the settings changed by `change_setting()`."""
        while self._changed:
            name, value = self._changed.popitem()
            with self._connect_console() as console:
                console.execute(f"set {name} = '{value}'")

    def _connect_console(self) -> psycopg.Connection:
        # The admin console only supports the simple query protocol.
        return psycopg.connect(
            make_conninfo(self.dsn, dbname="pgbouncer"),
            autocommit=True,
            cursor_factory=psycopg.ClientCursor,
        )


def check_pgbouncer(got, mark):
    assert len(mark.args) == 1
    assert not mark.kwargs
    reason = mark.args[0]
    assert reason in _pgbouncer_reasons, reason
    if not got or (reason == "prepare" and got.can_prepare):
        return None
    return f"skip on PgBouncer: {_pgbouncer_reasons[reason]}"


# In transaction mode every transaction can use a different server process.
_pgbouncer_reasons = {
    "backend pid": "the server process is not the one of the client",
    "notify": "LISTEN is not supported in transaction mode",
    "password": "PgBouncer doesn't know the new role or password",
    "prepare": "max_prepared_statements is 0",
    "prepared statements": "the statements on the server are not the client's ones",
    "session settings": "the settings are left to the next client of the server",
    "startup options": "the 'options' connection parameter is not supported",
    "parameter status": "PgBouncer reports the value as set by the client",
    "temp tables": "the temporary tables are shared between clients",
}
