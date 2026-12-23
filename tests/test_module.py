from typing import Any

import pytest

from psycopg._cmodule import _psycopg
from psycopg.conninfo import conninfo_to_dict


@pytest.mark.parametrize(
    "args, kwargs, want",
    [
        ((), {}, ""),
        (("dbname=foo",), {"user": "bar"}, "dbname=foo user=bar"),
        ((), {"port": 15432}, "port=15432"),
        ((), {"user": "foo", "dbname": None}, "user=foo"),
    ],
)
def test_connect(monkeypatch, dsn_env, args, kwargs, want, setpgenv):
    # Check the main args passing from psycopg.connect to the conn generator
    # Details of the params manipulation are in test_conninfo.
    import psycopg.connection

    orig_connect = psycopg.generators.connect_start

    got_conninfo: str

    def mock_connect(conninfo):
        nonlocal got_conninfo
        got_conninfo = conninfo
        return orig_connect(dsn_env)

    setpgenv({})
    monkeypatch.setattr(psycopg.generators, "connect_start", mock_connect)

    conn = psycopg.connect(*args, **kwargs)
    assert conninfo_to_dict(got_conninfo) == conninfo_to_dict(want)
    conn.close()


def test_version():
    from psycopg import __version__

    assert __version__.startswith("3.")


@pytest.mark.skipif(_psycopg is None, reason="C module test")
def test_version_c():
    # can be psycopg_c, psycopg_binary
    packagename = _psycopg.__name__.split(".")[0]
    cpackage = __import__(packagename)
    assert cpackage.__version__.startswith("3.")


def test_version_static(mypy):
    cp = mypy.run_on_source("""\
from psycopg import __version__
assert __version__
""")
    assert not cp.stdout


@pytest.mark.skipif(_psycopg is None, reason="C module test")
def test_version_c_static(mypy):
    # can be psycopg_c, psycopg_binary
    cpackage = _psycopg.__name__.split(".")[0]

    cp = mypy.run_on_source(f"""\
from {cpackage} import __version__
assert __version__
""")
    assert not cp.stdout


def test_interrupt_exceptions():
    import asyncio

    import psycopg

    orig = psycopg.get_interrupt_exceptions()
    assert set(orig) == {KeyboardInterrupt, SystemExit, asyncio.CancelledError}

    class MyTimeout(Exception):
        pass

    try:
        psycopg.set_interrupt_exceptions([*orig, MyTimeout])
        assert psycopg.get_interrupt_exceptions() == (*orig, MyTimeout)

        bads: list[Any] = [["KeyboardInterrupt"], [int], [MyTimeout()]]
        for bad in bads:
            with pytest.raises(TypeError):
                psycopg.set_interrupt_exceptions(bad)
            assert psycopg.get_interrupt_exceptions() == (*orig, MyTimeout)
    finally:
        psycopg.set_interrupt_exceptions(orig)
