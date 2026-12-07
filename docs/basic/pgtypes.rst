.. currentmodule:: psycopg

.. index::
    single: Adaptation
    pair: Objects; Adaptation
    single: Data types; Adaptation

.. _extra-adaptation:

Adapting other PostgreSQL types
===============================

PostgreSQL offers other data types which don't map to native Python types.
Psycopg offers wrappers and conversion functions to allow their use.


.. index::
    pair: Composite types; Data types
    pair: tuple; Adaptation
    pair: namedtuple; Adaptation

.. _adapt-composite:

Composite types adaptation
--------------------------

Psycopg can adapt PostgreSQL composite types (either created with the |CREATE
TYPE|_ command or implicitly defined as a table row type) to and from
Python tuples, `~collections.namedtuple`, or any suitably configured object.

.. |CREATE TYPE| replace:: :sql:`CREATE TYPE`
.. _CREATE TYPE: https://www.postgresql.org/docs/current/static/sql-createtype.html

Before using a composite type it is necessary to get information about it
using the `~psycopg.types.composite.CompositeInfo` class and to register it
using `~psycopg.types.composite.register_composite()`.

.. _composite-sequence:

Example: Python sequence
^^^^^^^^^^^^^^^^^^^^^^^^

Registering a composite without `!factory` information will create a
type on the fly, stored in `!CompositeInfo.python_type`. ::

    >>> from psycopg.types.composite import CompositeInfo, register_composite

    >>> conn.execute("CREATE TYPE card AS (value int, suit text)")

    >>> info = CompositeInfo.fetch(conn, "card")
    >>> register_composite(info, conn)

    >>> my_card = info.python_type(8, "hearts")
    >>> my_card
    card(value=8, suit='hearts')

    >>> conn.execute(
    ...     "SELECT pg_typeof(%(card)s), (%(card)s).suit", {"card": my_card}
    ...     ).fetchone()
    ('card', 'hearts')

    >>> conn.execute("SELECT (%s, %s)::card", [1, "spades"]).fetchone()[0]
    card(value=1, suit='spades')


Nested composite types are handled as expected, provided that the types of the
composite components are registered as well::

    >>> conn.execute("CREATE TYPE card_back AS (face card, back text)")

    >>> info2 = CompositeInfo.fetch(conn, "card_back")
    >>> register_composite(info2, conn)

    >>> conn.execute("SELECT ((8, 'hearts'), 'blue')::card_back").fetchone()[0]
    card_back(face=card(value=8, suit='hearts'), back='blue')


.. _composite-non-sequence:

Example: non-sequence Python object
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

.. versionadded:: 3.3

If your Python type takes keyword arguments, or if the sequence of values
coming from the PostgreSQL type is not suitable for it, it is possible to
specify a :samp:`make_object({values}, {info})` function to adapt the values
from the composite to the Python object to create, possibly making use of
the information in the type `~types.composite.CompositeInfo`, for example::

    >>> from dataclasses import dataclass
    >>> from typing import Any, Sequence

    >>> @dataclass
    ... class Card:
    ...     suit: str
    ...     value: int

    >>> def card_from_db(values: Sequence[Any], info: CompositeInfo) -> Card:
    ...     return Card(**dict(zip(info.field_names, values)))

    >>> register_composite(info, conn, make_object=card_from_db)
    >>> conn.execute("select '(1,spades)'::card").fetchone()[0]
    Card(suit='spades', value=1)

The previous example only configures loaders to convert data from PostgreSQL
to Python. If we are also interested in dumping Python `!Card` objects we need
to specify `!Card` as the factory (to declare which object we want to dump)
and, because `!Card` is not a sequence, we need to specify a
:samp:`make_sequence({object}, {info})` function to convert object attributes
into a sequence matching the composite fields::

    >>> def card_to_db(card: Card, info: CompositeInfo) -> Sequence[Any]:
    ...     return [getattr(card, name) for name in info.field_names]

    >>> register_composite(
    ...     info, conn, factory=Card,
    ...     make_object=card_from_db, make_sequence=card_to_db)

    >>> conn.execute(
    ...     "select %(card)s.value + 1, %(card)s.suit",
    ...     {"card": Card(suit="hearts", value=8)},
    ...     ).fetchone()
    (9, 'hearts')


.. index::
    pair: range; Data types

.. _adapt-range:

Range adaptation
----------------

PostgreSQL `range types`__ are a family of data types representing a range of
values between two elements. The type of the element is called the range
*subtype*. PostgreSQL offers a few built-in range types and allows the
definition of custom ones.

.. __: https://www.postgresql.org/docs/current/rangetypes.html

All the PostgreSQL range types are loaded as the `~psycopg.types.range.Range`
Python type, which is a `~typing.Generic` type and can hold bounds of
different types.

The built-in range objects are adapted automatically: if a `!Range` object
contains `~datetime.date` bounds, it is dumped using the :sql:`daterange` OID,
and of course :sql:`daterange` values are loaded back as `!Range[date]`.

If you create your own range type you can use `~psycopg.types.range.RangeInfo`
and `~psycopg.types.range.register_range()` to associate the range type with
its subtype and make it work like the builtin ones.

Example::

    >>> from psycopg.types.range import Range, RangeInfo, register_range

    >>> conn.execute("CREATE TYPE strrange AS RANGE (SUBTYPE = text)")
    >>> info = RangeInfo.fetch(conn, "strrange")
    >>> register_range(info, conn)

    >>> conn.execute("SELECT pg_typeof(%s)", [Range("a", "z")]).fetchone()[0]
    'strrange'

    >>> conn.execute("SELECT '[a,z]'::strrange").fetchone()[0]
    Range('a', 'z', '[]')


.. index::
    pair: range; Data types

.. _adapt-multirange:

Multirange adaptation
---------------------

Since PostgreSQL 14, every range type is associated with a multirange__, a
type representing a disjoint set of ranges. A multirange is
automatically available for every range, built-in and user-defined.

.. __: https://www.postgresql.org/docs/current/rangetypes.html

All the PostgreSQL multirange types are loaded as the
`~psycopg.types.multirange.Multirange` Python type, which is a mutable
sequence of `~psycopg.types.range.Range` elements.

As with `~psycopg.types.range.Range`, built-in multirange objects are adapted
automatically: if a `!Multirange` object contains `!Range` objects with
`~datetime.date` bounds, it is dumped using the :sql:`datemultirange` OID, and
:sql:`datemultirange` values are loaded back as `!Multirange[date]`.

If you have created your own range type you can use
`~psycopg.types.multirange.MultirangeInfo` and
`~psycopg.types.multirange.register_multirange()` to associate the resulting
multirange type with its subtype and make it work like the builtin ones.

Example::

    >>> from psycopg.types.multirange import \
    ...     Multirange, MultirangeInfo, register_multirange
    >>> from psycopg.types.range import Range

    >>> conn.execute("CREATE TYPE strrange AS RANGE (SUBTYPE = text)")
    >>> info = MultirangeInfo.fetch(conn, "strmultirange")
    >>> register_multirange(info, conn)

    >>> rec = conn.execute(
    ...     "SELECT pg_typeof(%(mr)s), %(mr)s",
    ...     {"mr": Multirange([Range("a", "q"), Range("l", "z")])}).fetchone()

    >>> rec[0]
    'strmultirange'
    >>> rec[1]
    Multirange([Range('a', 'z', '[)')])


.. index::
    pair: Catalog types; Data types

.. _adapt-catalog:

Catalog types adaptation
------------------------

.. versionadded:: 3.4

PostgreSQL uses some data types mostly in its system catalogs and in its
administration functions. Psycopg provides the wrappers in the
`psycopg.types.catalog` module to work with them. See :ref:`catalog-api` for
the details of the objects.

.. note::

    Values of type :sql:`oid` and :sql:`oid8` are not handled by this module:
    they are loaded as Python `!int`. If you need to pass an `!int` to
    PostgreSQL as an :sql:`oid` or :sql:`oid8` you can use the
    `~psycopg.types.numeric.Oid` and `~psycopg.types.numeric.Oid8` wrappers
    (see :ref:`numeric-wrappers`).


.. index::
    pair: pg_lsn; Data types

.. _adapt-lsn:

LSN
^^^

PostgreSQL `pg_lsn`__ values, representing a position in the write-ahead log,
are converted to `~psycopg.types.catalog.Lsn` objects and back.

.. __: https://www.postgresql.org/docs/current/datatype-pg-lsn.html

.. code:: python

    >>> conn.execute("select pg_current_wal_lsn()").fetchone()[0]
    Lsn('A/F6A948F0')

    >>> from psycopg.types.catalog import Lsn
    >>> conn.execute("select pg_typeof(%s)", [Lsn("16/B374D848")]).fetchone()[0]
    'pg_lsn'

`!Lsn` is a `str` subclass, so the code that used to receive :sql:`pg_lsn`
values as strings will keep working. However, unlike strings, `!Lsn` objects
compare by position in the log, and support the same arithmetic available
in PostgreSQL: the difference between two `!Lsn` is a number of bytes, and
adding or subtracting a number of bytes results in a new `!Lsn`.

.. code:: python

    >>> lsn = Lsn("16/B374D848")
    >>> lsn > "F/0"     # as a string, it would be lesser
    True
    >>> lsn - Lsn("F/0")
    33075550280
    >>> lsn + 16
    Lsn('16/B374D858')


.. index::
    pair: xid; Data types
    pair: xid8; Data types
    pair: cid; Data types

.. _adapt-xid:

Transaction and command identifiers
^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^

PostgreSQL `transaction and command identifiers`__ (the types :sql:`xid`,
:sql:`xid8`, :sql:`cid`), which you can find for instance in the `system
columns`__ of the tables, are converted to `~psycopg.types.catalog.Xid`,
`~psycopg.types.catalog.Xid8`, `~psycopg.types.catalog.Cid` objects and back.

.. __: https://www.postgresql.org/docs/current/datatype-oid.html
.. __: https://www.postgresql.org/docs/current/ddl-system-columns.html

.. code:: python

    >>> conn.execute("select xmin, cmin from mytable").fetchone()
    (Xid('13885464'), Cid('1'))

    >>> conn.execute("select pg_current_xact_id()").fetchone()[0]
    Xid8('4308852760')

These objects are `str` subclasses, so the code that used to receive these
values as strings will keep working. `!int(obj)` returns their numeric value.

They only support the same operations available in PostgreSQL: they can all
be compared for equality, but only `!Xid8` can be ordered, and it is ordered
numerically. Trying to order `!Xid` or `!Cid` raises `!TypeError`: the 32 bits
transaction counter wraps around, so a larger :sql:`xid` is not necessarily a
more recent one.

.. code:: python

    >>> from psycopg.types.catalog import Xid, Xid8
    >>> xid8 = Xid8(4308852760)
    >>> xid8.epoch, xid8.xid
    (1, Xid('13885464'))
    >>> xid8 > "999"    # as a string, it would be lesser
    True
    >>> Xid(10) < Xid(20)
    Traceback (most recent call last):
    ...
    TypeError: Xid objects cannot be ordered

.. note::

    `psycopg.types.catalog.Xid` is not related to `psycopg.Xid`, which
    identifies a transaction in the :ref:`two-phase commit protocol
    <two-phase-commit>`.


.. index::
    pair: tid; Data types

.. _adapt-tid:

Tuple identifiers
^^^^^^^^^^^^^^^^^

PostgreSQL `tuple identifiers`__ (the type :sql:`tid`), such as the `ctid`__
system column, are converted to `~psycopg.types.catalog.Tid` objects and back.

.. __: https://www.postgresql.org/docs/current/datatype-oid.html
.. __: https://www.postgresql.org/docs/current/ddl-system-columns.html#DDL-SYSTEM-COLUMNS-CTID

.. code:: python

    >>> tid = conn.execute("select ctid from mytable").fetchone()[0]
    >>> tid
    Tid('(0,1)')
    >>> tid.block, tid.offset
    (0, 1)

    >>> from psycopg.types.catalog import Tid
    >>> conn.execute("select * from mytable where ctid = %s", [Tid(0, 1)])

`!Tid` is a `str` subclass too. Unlike strings, `!Tid` objects are ordered by
their position in the table.

.. code:: python

    >>> Tid(10, 1) > Tid(9, 1)      # as strings, it would be lesser
    True


.. index::
    pair: int2vector; Data types
    pair: oidvector; Data types

.. _adapt-catalog-vectors:

Catalog vectors
^^^^^^^^^^^^^^^

PostgreSQL :sql:`int2vector` and :sql:`oidvector` values, which are only
used in the system catalogs (for instance in `pg_index`__), are returned as
strings by default. This is not very practical, but it is the way these types
have always been loaded.

.. __: https://www.postgresql.org/docs/current/catalog-pg-index.html

If you prefer to receive them as sequences of numbers, you can call
`~psycopg.types.catalog.register_catalog_vectors()` on the context where you
want to change the behaviour (or globally). The values will then be converted
to `~psycopg.types.catalog.Int2Vector` and `~psycopg.types.catalog.OidVector`
objects, which are `tuple` subclasses, and back.

.. code:: python

    >>> query = "select indkey, indclass from pg_index where indexrelid = %s::regclass"
    >>> conn.execute(query, ["pg_class_relname_nsp_index"]).fetchone()
    ('2 3', '10028 1981')

    >>> from psycopg.types.catalog import register_catalog_vectors
    >>> register_catalog_vectors(conn)
    >>> conn.execute(query, ["pg_class_relname_nsp_index"]).fetchone()
    (Int2Vector((2, 3)), OidVector((10028, 1981)))


.. index::
    pair: hstore; Data types
    pair: dict; Adaptation

.. _adapt-hstore:

Hstore adaptation
-----------------

The |hstore|_ data type is a key-value store embedded in PostgreSQL. It
supports GiST or GIN indexes allowing search by keys or key/value pairs as
well as regular BTree indexes for equality, uniqueness etc.

.. |hstore| replace:: :sql:`hstore`
.. _hstore: https://www.postgresql.org/docs/current/static/hstore.html

Psycopg can convert Python `!dict` objects to and from |hstore| structures.
Only dictionaries with string keys and values are supported. `!None` is also
allowed as a value but not as a key.

In order to use the |hstore| data type it is necessary to load it into a
database using:

.. code:: none

    =# CREATE EXTENSION hstore;

Because |hstore| is distributed as a contrib module, its oid is not well
known, so it is necessary to use `!TypeInfo`\.\
`~psycopg.types.TypeInfo.fetch()` to query the database and get its oid. The
resulting object can be passed to
`~psycopg.types.hstore.register_hstore()` to configure dumping `!dict` to
|hstore| and parsing |hstore| back to `!dict`, in the context where the
adapter is registered.

Example::

    >>> from psycopg.types import TypeInfo
    >>> from psycopg.types.hstore import register_hstore

    >>> info = TypeInfo.fetch(conn, "hstore")
    >>> register_hstore(info, conn)

    >>> conn.execute("SELECT pg_typeof(%s)", [{"a": "b"}]).fetchone()[0]
    'hstore'

    >>> conn.execute("SELECT 'foo => bar'::hstore").fetchone()[0]
    {'foo': 'bar'}


.. index::
    pair: geometry; Data types
    single: PostGIS; Data types

.. _adapt-shapely:

Geometry adaptation using Shapely
---------------------------------

When using the PostGIS_ extension, it can be useful to retrieve geometry_
values and have them automatically converted to Shapely_ instances. Likewise,
you may want to store such instances in the database and have the conversion
happen automatically.

.. warning::
    Psycopg doesn't have a dependency on the ``shapely`` package: you should
    install the library as an additional dependency of your project.

.. warning::
    This module is experimental and might be changed in the future according
    to users' feedback.

.. _PostGIS: https://postgis.net/
.. _geometry: https://postgis.net/docs/geometry.html
.. _Shapely: https://github.com/Toblerity/Shapely
.. _shape: https://shapely.readthedocs.io/en/stable/manual.html#shapely.geometry.shape

Since PostGIS is an extension, the :sql:`geometry` type oid is not well
known, so it is necessary to use `!TypeInfo`\.\
`~psycopg.types.TypeInfo.fetch()` to query the database and find it. The
resulting object can be passed to `~psycopg.types.shapely.register_shapely()`
to configure dumping `shape`_ instances to :sql:`geometry` columns and parsing
:sql:`geometry` data back to `!shape` instances, in the context where the
adapters are registered.

Example::

    >>> from psycopg.types import TypeInfo
    >>> from psycopg.types.shapely import register_shapely
    >>> from shapely.geometry import Point

    >>> info = TypeInfo.fetch(conn, "geometry")
    >>> register_shapely(info, conn)

    >>> conn.execute("SELECT pg_typeof(%s)", [Point(1.2, 3.4)]).fetchone()[0]
    'geometry'

    >>> conn.execute("""
    ... SELECT ST_GeomFromGeoJSON('{
    ...     "type":"Point",
    ...     "coordinates":[-48.23456,20.12345]}')
    ... """).fetchone()[0]
    <shapely.geometry.multipolygon.MultiPolygon object at 0x7fb131f3cd90>

Notice that, if the geometry adapters are registered on a specific object (a
connection or cursor), other connections and cursors will be unaffected::

    >>> conn2 = psycopg.connect(CONN_STR)
    >>> conn2.execute("""
    ... SELECT ST_GeomFromGeoJSON('{
    ...     "type":"Point",
    ...     "coordinates":[-48.23456,20.12345]}')
    ... """).fetchone()[0]
    '0101000020E61000009279E40F061E48C0F2B0506B9A1F3440'

