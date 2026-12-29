import codecs

import pytest

import psycopg
from psycopg import _encodings as encodings
from psycopg import pq


def test_names_normalised():
    for _, name in encodings._py_codecs:
        assert codecs.lookup(name).name == name


@pytest.mark.parametrize(
    "pyenc, pgenc",
    [
        ("ascii", "SQL_ASCII"),
        ("utf8", "UTF8"),
        ("utf-8", "UTF8"),
        ("uTf-8", "UTF8"),
        ("latin9", "LATIN9"),
        ("iso8859-15", "LATIN9"),
    ],
)
def test_py2pg(pyenc, pgenc):
    assert encodings.py2pgenc(pyenc) == pgenc.encode()


@pytest.mark.parametrize(
    "pyenc, pgenc",
    [
        ("ascii", "SQL_ASCII"),
        ("utf-8", "UTF8"),
        ("iso8859-15", "LATIN9"),
    ],
)
def test_pg2py(pyenc, pgenc):
    assert encodings.pg2pyenc(pgenc.encode()) == pyenc


@pytest.mark.parametrize("pgenc", ["MULE_INTERNAL", "EUC_TW"])
def test_pg2py_missing(pgenc):
    with pytest.raises(psycopg.NotSupportedError):
        encodings.pg2pyenc(pgenc.encode())


@pytest.mark.parametrize(
    "conninfo, pyenc",
    [
        ("", "utf-8"),
        ("user=foo dbname=bar", "utf-8"),
        ("user=foo dbname=bar client_encoding=Unicode", "utf-8"),
        ("user=foo dbname=bar client_encoding=UNICODE", "utf-8"),
        ("user=foo dbname=bar client_encoding=MSKANJI", "cp932"),
        ("user=foo dbname=bar client_encoding=mskanji", "cp932"),
        ("user=foo dbname=bar client_encoding=EUC_JP", "euc_jp"),
        ("user=foo dbname=bar client_encoding=euc-jp", "euc_jp"),
        ("user=foo dbname=bar client_encoding=WAT", "utf-8"),
    ],
)
def test_conninfo_encoding(conninfo, pyenc):
    assert encodings.conninfo_encoding(conninfo) == pyenc


# Characters that PostgreSQL SJIS (which is the Windows code page 932) can
# represent: a NEC special character, an IBM extension kanji, and the
# fullwidth tilde, which the JIS X 0208 mapping reads as a wave dash.
sjis_chars = ["\u2460", "\u9ad9", "\uff5e"]


@pytest.mark.crdb_skip("encoding")
@pytest.mark.parametrize("char", sjis_chars)
@pytest.mark.parametrize("fmt_out", pq.Format)
def test_sjis_load(conn, char, fmt_out):
    conn.execute("set client_encoding to sjis")
    cur = conn.cursor(binary=fmt_out)
    cur.execute("select chr(%s)", [ord(char)])
    assert cur.fetchone()[0] == char


@pytest.mark.crdb_skip("encoding")
@pytest.mark.parametrize("char", sjis_chars)
def test_sjis_dump(conn, char):
    conn.execute("set client_encoding to sjis")
    cur = conn.execute("select ascii(%s)", [char])
    assert cur.fetchone()[0] == ord(char)
