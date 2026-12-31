import os
import sys
import time
import signal
import socket
import logging
import subprocess as sp
from pathlib import Path
from contextlib import contextmanager

import pytest

import psycopg
from psycopg import conninfo


def pytest_collection_modifyitems(items):
    for item in items:
        # TODO: there is a race condition on macOS and Windows in the CI:
        # listen returns before really listening and tests based on 'deaf_listen'
        # fail 50% of the times. Just add the 'proxy' mark on these tests
        # because they are already skipped in the CI.
        if "proxy" in item.fixturenames:
            item.add_marker(pytest.mark.proxy)


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "proxy: the test uses pproxy (the marker is set automatically"
        " on tests using the fixture)",
    )


@pytest.fixture
def proxy(dsn):
    """Return a proxy to the --test-dsn database"""
    p = Proxy(dsn)
    try:
        yield p
    finally:
        p.stop()


class Proxy:
    """
    Proxy a Postgres service for testing purpose.

    Allow to lose connectivity and restart it using stop/start, or to make the
    server unresponsive using frozen.
    """

    def __init__(self, server_dsn):
        cdict = conninfo.conninfo_to_dict(server_dsn)

        # Get server params
        host = cdict.get("host") or os.environ.get("PGHOST", "")
        assert isinstance(host, str)
        self.server_host = host if host and not host.startswith("/") else "127.0.0.1"
        self.server_port = cdict.get("port") or os.environ.get("PGPORT", "5432")

        # Get client params
        self.client_host = "127.0.0.1"
        self.client_port = self._get_random_port()

        # Make a connection string to the proxy
        cdict["host"] = self.client_host
        cdict["port"] = self.client_port
        if cdict.get("sslmode") == "verify-full":
            # The certificate of the server has another host name
            cdict["sslmode"] = "verify-ca"
        self.client_dsn = conninfo.make_conninfo("", **cdict)

        # The running proxy process
        self.proc = None

    def start(self):
        if self.proc:
            logging.info("proxy already started")
            return

        logging.info("starting proxy")
        pproxy_fix = str(Path(__file__).parent.parent / "tools/pproxy_fix.py")
        cmdline = [sys.executable, pproxy_fix, "--reuse"]
        cmdline += ["-l", f"tunnel://:{self.client_port}"]
        cmdline += ["-r", f"tunnel://{self.server_host}:{self.server_port}"]

        self.proc = sp.Popen(cmdline, stdout=sp.DEVNULL)
        logging.info("proxy started")
        self._wait_listen()

        # verify that the proxy works
        try:
            with psycopg.connect(self.client_dsn):
                pass
        except Exception as e:
            pytest.fail(f"failed to create a working proxy: {e}")

    def stop(self):
        if not self.proc:
            return

        logging.info("stopping proxy")
        self.proc.terminate()
        if sys.platform != "win32":
            # Make sure a frozen process can receive the termination signal
            self.proc.send_signal(signal.SIGCONT)
        self.proc.wait()
        logging.info("proxy stopped")
        self.proc = None

    @contextmanager
    def frozen(self):
        """Freeze the proxy process, without closing its connections.

        The connections through the proxy stay established, but the server
        doesn't respond anymore, as it happens on a half-open connection.
        New connection attempts, such as cancel requests, will also hang.
        """
        if sys.platform == "win32":
            pytest.skip("can't freeze the proxy on Windows")
        if not self.proc:
            raise Exception("the proxy is not running")

        logging.info("freezing proxy")
        self.proc.send_signal(signal.SIGSTOP)
        try:
            yield
        finally:
            if self.proc:
                self.proc.send_signal(signal.SIGCONT)
                logging.info("proxy resumed")

    @contextmanager
    def deaf_listen(self):
        """Open the proxy port to listen, but without accepting a connection.

        A connection attempt on the proxy `client_host` and `client_port` will
        block. Useful to test connection timeouts.
        """
        if self.proc:
            raise Exception("the proxy is already listening")

        with socket.socket(socket.AF_INET) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            s.bind((self.client_host, self.client_port))
            s.listen(0)
            yield s

    @classmethod
    def _get_random_port(cls):
        with socket.socket() as s:
            s.bind(("", 0))
            return s.getsockname()[1]

    def _wait_listen(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            for i in range(20):
                if 0 == sock.connect_ex((self.client_host, self.client_port)):
                    break
                time.sleep(0.1)
            else:
                # final shot at connecting, which will raise an exception
                try:
                    sock.connect((self.client_host, self.client_port))
                except Exception as ex:
                    pytest.fail(f"the proxy didn't start listening in time: {ex}")

        logging.info("proxy listening")
