.. currentmodule:: psycopg.types

.. _psycopg.types:

`!types` -- Types information and adapters
==========================================

.. module:: psycopg.types

The `!psycopg.types` package exposes:

- objects to describe PostgreSQL types, such as `TypeInfo`, `TypesRegistry`,
  to help or :ref:`customise the types conversion <adaptation>`;

- concrete implementations of `~psycopg.abc.Loader` and `~psycopg.abc.Dumper`
  protocols to :ref:`handle builtin data types <types-adaptation>`;

- helper objects to represent PostgreSQL data types which :ref:`don't have a
  straightforward Python representation <extra-adaptation>`, such as
  `~range.Range`.


Types information
-----------------

The `TypeInfo` object describes simple information about a PostgreSQL data
type, such as its name, oid and array oid. `!TypeInfo` subclasses may hold more
information, for instance the components of a composite type.

You can use `TypeInfo.fetch()` to query information from a database catalog,
which is then used by helper functions, such as
`~psycopg.types.hstore.register_hstore()`, to register adapters on types whose
OID is not known upfront or to create more specialised adapters.

The `!TypeInfo` object doesn't instruct Psycopg to convert a PostgreSQL type
into a Python type: this is the role of a `~psycopg.abc.Loader`. However it
can extend the behaviour of other adapters: if you create a loader for
`!MyType`, using the `TypeInfo` information, Psycopg will be able to seamlessly
manage arrays of `!MyType` or ranges and composite types using `!MyType`
as a subtype.

.. seealso:: :ref:`adaptation` describes how to convert from Python objects to
    PostgreSQL types and back.

.. code:: python

    from psycopg.adapt import Loader
    from psycopg.types import TypeInfo

    t = TypeInfo.fetch(conn, "mytype")
    t.register(conn)

    for record in conn.execute("SELECT mytypearray FROM mytable"):
        # records will return lists of "mytype" as string

    class MyTypeLoader(Loader):
        def load(self, data):
            # parse the data and return a MyType instance

    conn.adapters.register_loader("mytype", MyTypeLoader)

    for record in conn.execute("SELECT mytypearray FROM mytable"):
        # records will return lists of MyType instances


.. autoclass:: TypeInfo

    .. method:: fetch(conn, name)
        :classmethod:

    .. method:: fetch(aconn, name)
        :classmethod:
        :async:
        :noindex:

        Query a system catalog to read information about a type.

        :param conn: the connection to query
        :type conn: ~psycopg.Connection or ~psycopg.AsyncConnection
        :param name: the name of the type to query. It can include a schema
            name.
        :type name: `!str` or `~psycopg.sql.Identifier`
        :return: a `!TypeInfo` object (or subclass) populated with the type
            information, `!None` if not found.

        If the connection is async, `!fetch()` will behave as a coroutine and
        the caller will need to `!await` on it to get the result::

            t = await TypeInfo.fetch(aconn, "mytype")

    .. automethod:: register

        :param context: the context where the type is registered, for instance
            a `~psycopg.Connection` or `~psycopg.Cursor`. `!None` registers
            the `!TypeInfo` globally.

        Registering the `TypeInfo` in a context allows the adapters of that
        context to look up type information: for instance it allows Psycopg
        to automatically recognise arrays of that type and load them from the
        database as a list of the base type.


In order to get information about dynamic PostgreSQL types, Psycopg offers a
few `!TypeInfo` subclasses, whose `!fetch()` method can extract more complete
information about the type, such as `~psycopg.types.composite.CompositeInfo`,
`~psycopg.types.range.RangeInfo`, `~psycopg.types.multirange.MultirangeInfo`,
`~psycopg.types.enum.EnumInfo`.

`!TypeInfo` objects are collected in `TypesRegistry` instances, which help type
information lookup. Every `~psycopg.adapt.AdaptersMap` exposes its type map on
its `~psycopg.adapt.AdaptersMap.types` attribute.

.. autoclass:: TypesRegistry

   `!TypesRegistry` instances are typically exposed by
   `~psycopg.adapt.AdaptersMap` objects in adapt contexts such as
   `~psycopg.Connection` or `~psycopg.Cursor` (e.g. `!conn.adapters.types`).

   The global registry, from which the others inherit, is available as
   `psycopg.adapters`\ `!.types`.

   .. automethod:: __getitem__

       .. code:: python

           >>> import psycopg

           >>> psycopg.adapters.types["text"]
           <TypeInfo: text (oid: 25, array oid: 1009)>

           >>> psycopg.adapters.types[23]
           <TypeInfo: int4 (oid: 23, array oid: 1007)>

   .. automethod:: get

   .. automethod:: get_oid

       .. code:: python

           >>> psycopg.adapters.types.get_oid("text[]")
           1009

   .. automethod:: get_by_subtype


.. _datetime-adapters:

Date/time adapters
------------------

.. currentmodule:: psycopg.types.datetime

.. autofunction:: register_infinity_adapters

    .. seealso:: :ref:`date-time-limits`

    .. versionadded:: 3.4


.. _json-adapters:

JSON adapters
-------------

See :ref:`adapt-json` for details.

.. currentmodule:: psycopg.types.json

.. autoclass:: Json
.. autoclass:: Jsonb

Wrappers to signal to convert `!obj` to a json or jsonb PostgreSQL value.

Any object supported by the underlying `!dumps()` function can be wrapped.

If a `!dumps` function is passed to the wrapper, use it to dump the wrapped
object. Otherwise use the function specified by `set_json_dumps()`.


.. autofunction:: set_json_dumps
.. autofunction:: set_json_loads


.. _enum-api:

Enum adapters
-------------

See :ref:`adapt-enum` for details.

.. currentmodule:: psycopg.types.enum

.. autoclass:: EnumInfo

   `!EnumInfo` is a subclass of `~psycopg.types.TypeInfo`: refer to the
   latter's documentation for generic usage, especially the
   `~psycopg.types.TypeInfo.fetch()` method.

   .. attribute:: labels
       :type: Sequence[str]

       After `~psycopg.types.TypeInfo.fetch()`, it contains the labels defined
       in the PostgreSQL enum type.

   .. attribute:: enum
       :type: type[Enum] | None

       After `register_enum()` is called, it will contain the Python type
       mapping to the registered enum.

.. autofunction:: register_enum

   After registering, fetching data of the registered enum will cast
   PostgreSQL enum labels into corresponding Python enum members.

   If no `!enum` is specified, a new `~enum.Enum` is created based on
   PostgreSQL enum labels.


.. _numeric-wrappers:

Numeric wrappers
----------------

.. currentmodule:: psycopg.types.numeric

Wrappers to force a Python number to be dumped as a specific PostgreSQL
type, overriding the automatic choice described in :ref:`adapt-numbers`.

.. code:: python

    >>> from psycopg.types.numeric import Int8
    >>> conn.execute("SELECT pg_typeof(%s)", [Int8(1)]).fetchone()[0]
    'bigint'

.. autoclass:: Int2
.. autoclass:: Int4
.. autoclass:: Int8
.. autoclass:: IntNumeric
.. autoclass:: Float4
.. autoclass:: Float8
.. autoclass:: Oid
.. autoclass:: Oid8

    .. versionadded:: 3.4


.. _range-api:

Range adapters
--------------

See :ref:`adapt-range` for details.

.. currentmodule:: psycopg.types.range

.. autoclass:: Range

    This Python type is only used to pass and retrieve range values to and
    from PostgreSQL and doesn't attempt to replicate the PostgreSQL range
    features: it doesn't perform normalization and doesn't implement all the
    operators__ supported by the database.

    PostgreSQL will perform normalisation on `!Range` objects used as query
    parameters, so, when they are fetched back, they will be found in the
    normal form (for instance ranges on integers will have ``[)`` bounds).

    .. __: https://www.postgresql.org/docs/current/static/functions-range.html#RANGE-OPERATORS-TABLE

    `!Range` objects are immutable, hashable, and support the `!in` operator
    (checking if an element is within the range). They can be tested for
    equivalence. Empty ranges evaluate to `!False` in a boolean context,
    nonempty ones evaluate to `!True`.

    `!Range` objects have the following attributes:

    .. autoattribute:: isempty
    .. autoattribute:: lower
    .. autoattribute:: upper
    .. autoattribute:: lower_inc
    .. autoattribute:: upper_inc
    .. autoattribute:: lower_inf
    .. autoattribute:: upper_inf

.. autoclass:: RangeInfo

    `!RangeInfo` is a `~psycopg.types.TypeInfo` subclass: check its
    documentation for generic details, especially the
    `~psycopg.types.TypeInfo.fetch()` method.

.. autofunction:: register_range


.. _multirange-api:

Multirange adapters
-------------------

See :ref:`adapt-multirange` for details.

.. currentmodule:: psycopg.types.multirange

.. autoclass:: Multirange

    This Python type is only used to pass and retrieve multirange values to
    and from PostgreSQL and doesn't attempt to replicate the PostgreSQL
    multirange features: overlapping items are not merged, empty ranges are
    not discarded, the items are not ordered, the behaviour of `multirange
    operators`__ is not replicated in Python.

    PostgreSQL will perform normalisation on `!Multirange` objects used as
    query parameters, so, when they are fetched back, they will be found
    ordered, with overlapping ranges merged, etc.

    .. __: https://www.postgresql.org/docs/current/static/functions-range.html#MULTIRANGE-OPERATORS-TABLE

    `!Multirange` objects are a `~collections.abc.MutableSequence` and are
    totally ordered: they behave pretty much like a list of `!Range`. Like
    Range, they are `~typing.Generic` on the subtype of their range, so you
    can declare a variable to be `!Multirange[date]` and mypy will complain if
    you try to add a `!Range[Decimal]` to it.

.. autoclass:: MultirangeInfo

    `!MultirangeInfo` is a `~psycopg.types.TypeInfo` subclass: check its
    documentation for general details, especially the
    `~psycopg.types.TypeInfo.fetch()` method.

.. autofunction:: register_multirange


.. _composite-api:

Composite adapters
------------------

See :ref:`adapt-composite` for details.

.. currentmodule:: psycopg.types.composite

.. autoclass:: CompositeInfo

   `!CompositeInfo` is a `~psycopg.types.TypeInfo` subclass: check its
   documentation for the general usage, especially the
   `~psycopg.types.TypeInfo.fetch()` method.

   .. attribute:: field_names
       :type: tuple[str, ...]

       Tuple containing the field names of the composite type.

   .. attribute:: field_types
       :type: tuple[int, ...]

       Tuple containing the field OIDs of the composite type.

   .. attribute:: python_type
       :type: Callable | None

       After `register_composite()` is called, it will contain the Python type
       adapting the registered composite.

.. autofunction:: register_composite

   After registering the `CompositeInfo`, fetching data of the registered
   composite type will invoke `!factory` to create corresponding Python
   objects. If no factory is specified, Psycopg will generate a
   `~collections.namedtuple` with the same fields as the composite type, and
   use it to return fetched data. The factory will be made available on
   `!info.`\ `~CompositeInfo.python_type`.

   If the `!factory` is a type (and not a generic callable) then dumpers for
   such type are created and registered too, so that passing objects of that
   type to a query will adapt them to the registered composite type. This
   assumes that the `!factory` type is a sequence; if this is not the case you
   can specify the `!make_sequence` parameter: a function taking the object to
   dump and the composite info and returning a sequence of values. See
   :ref:`composite-non-sequence`.

   The `!factory` callable will be called with the sequence of values from the
   composite. If passing the sequence of positional arguments is not suitable
   for the `!factory` type you can specify the `!make_object` parameter: a
   function taking the sequence of composite values and the type info, and
   which should return a new instance of the object to load. See
   :ref:`composite-non-sequence`.

   .. versionadded:: 3.3
        the `!make_object` and `!make_sequence` parameters.


.. _catalog-api:

Catalog types wrappers
----------------------

.. currentmodule:: psycopg.types.catalog

See :ref:`adapt-catalog` for an introduction.

.. autoclass:: Lsn

   :param value: The LSN, either as a string in the PostgreSQL format
       (``"16/B374D848"``) or as the integer it represents.

   The object represents a value of the PostgreSQL `pg_lsn`__ type.

   .. __: https://www.postgresql.org/docs/current/datatype-pg-lsn.html

   The object is a `str` whose value is the LSN in the canonical PostgreSQL
   representation (uppercase, with no leading zeros). `!int(lsn)` returns
   its numeric value.

   Raise `!ValueError` if a string is not a valid LSN, according to the same
   rules of the :sql:`pg_lsn` input function, and `!OverflowError` if a
   number, or the result of an operation, is outside the unsigned 64 bits
   range.

   Unlike strings, `!Lsn` objects are compared by their numeric value. They
   can be compared with strings too, as long as they are valid LSNs:

   .. code:: python

       >>> Lsn("10/0") > Lsn("F/0")
       True
       >>> Lsn("10/0") == "010/00000000"
       True
       >>> Lsn("10/0") > "foo"
       Traceback (most recent call last):
       ...
       ValueError: invalid Lsn value: 'foo'

   .. note::

       The hash of the object is the hash of its canonical string, so only
       the canonical string can be used to look up an `!Lsn` used as a `dict`
       key or as a `set` member.

   The object supports the same operations available in PostgreSQL:

   - ``Lsn - Lsn`` returns the distance in bytes as `!int`;
   - ``Lsn + int``, ``int + Lsn``, ``Lsn - int`` return a new `!Lsn`.

   An `!Lsn` is false if its value is ``0/0`` (the invalid LSN), true
   otherwise.


.. autoclass:: Xid

   :param value: The transaction identifier, either as a number or as a
       string of decimal digits.

   The object represents a value of the PostgreSQL `xid`__ type.

   .. __: https://www.postgresql.org/docs/current/datatype-oid.html

   The object is a `str` whose value is the decimal representation of the
   identifier. `!int(xid)` returns its numeric value.

   Raise `!ValueError` if a string is not a sequence of decimal digits with
   no leading zero, and `!OverflowError` if the number is outside the
   unsigned 32 bits range.

   `!Xid` objects are compared for equality by their numeric value; they can
   be compared with strings too. Like in PostgreSQL, they cannot be ordered:
   comparison operators other than ``==`` and ``!=`` raise `!TypeError`.

   An `!Xid` is false if its value is 0 (the invalid transaction identifier),
   true otherwise.

   .. note::

       This object is unrelated to `psycopg.Xid`, which identifies a
       transaction in the :ref:`two-phase commit protocol <two-phase-commit>`.

.. autoclass:: Xid8

   :param value: The transaction identifier, either as a number or as a
       string of decimal digits.

   The object represents a value of the PostgreSQL `xid8`__ type.

   .. __: https://www.postgresql.org/docs/current/datatype-oid.html

   The object behaves like `Xid`, but the number must be in the unsigned 64
   bits range. Furthermore `!Xid8` objects can be ordered, and they are
   ordered by their numeric value. They can be compared with strings too, as
   long as they are valid identifiers, otherwise the comparison raises
   `!ValueError`.

   .. autoattribute:: epoch
   .. autoattribute:: xid

.. autoclass:: Cid

   :param value: The command identifier, either as a number or as a string of
       decimal digits.

   The object represents a value of the PostgreSQL `cid`__ type.

   .. __: https://www.postgresql.org/docs/current/datatype-oid.html

   The object behaves like `Xid`: the number must be in the unsigned 32 bits
   range and the objects can be compared for equality but not ordered.

.. autoclass:: Tid

   :param value: The tuple identifier as a string in the PostgreSQL format
       (``"(42,7)"``), or the block number.
   :param offset: The position in the block, if `!value` is a block number.

   The object represents a value of the PostgreSQL `tid`__ type.

   .. __: https://www.postgresql.org/docs/current/datatype-oid.html

   The object is a `str` whose value is the identifier in the PostgreSQL
   representation.

   Raise `!ValueError` if a string is not a valid tuple identifier and
   `!OverflowError` if the block number is outside the unsigned 32 bits range
   or the offset is outside the unsigned 16 bits range.

   Unlike strings, `!Tid` objects are compared by block number and offset.
   They can be compared with strings too, as long as they are valid
   identifiers, otherwise ordering them raises `!ValueError`.

   .. autoattribute:: block
   .. autoattribute:: offset

.. autofunction:: register_catalog_vectors

.. autoclass:: Int2Vector

   :param values: The numbers in the vector.

   The object represents a value of the PostgreSQL :sql:`int2vector` type,
   used in the system catalogs, for instance in `pg_index`__.

   .. __: https://www.postgresql.org/docs/current/catalog-pg-index.html

   The object is a `tuple` of `!int`. Raise `!OverflowError` if any item is
   outside the signed 16 bits range.

   Like in PostgreSQL, the objects can be compared for equality but cannot be
   ordered: comparison operators other than ``==`` and ``!=`` raise
   `!TypeError`.

   The object is only used to load :sql:`int2vector` values, and can only be
   dumped, after calling `register_catalog_vectors()`.

.. autoclass:: OidVector

   :param values: The numbers in the vector.

   The object represents a value of the PostgreSQL :sql:`oidvector` type,
   used in the system catalogs, for instance in `pg_index`__.

   .. __: https://www.postgresql.org/docs/current/catalog-pg-index.html

   The object is a `tuple` of `!int`. Raise `!OverflowError` if any item is
   outside the unsigned 32 bits range.

   The objects are ordered the same way PostgreSQL does, which is different
   from the tuples ordering: shorter vectors sort before longer ones.

   The object is only used to load :sql:`oidvector` values, and can only be
   dumped, after calling `register_catalog_vectors()`.

   .. note::

       The vector objects are dumped in text format by default (when the
       ``%s`` placeholder is used), because the server doesn't accept empty
       vectors in binary format: dumping one using the ``%b`` placeholder
       raises `~psycopg.DataError`.


.. _hstore-api:

Hstore adapters
---------------

See :ref:`adapt-hstore` for details.

.. currentmodule:: psycopg.types.hstore

.. autofunction:: register_hstore


.. _shapely-api:

Shapely adapters
----------------

See :ref:`adapt-shapely` for details.

.. currentmodule:: psycopg.types.shapely

.. function:: register_shapely

    Register Shapely dumpers and loaders.

    After invoking this function on an adapter, the queries retrieving
    PostGIS geometry objects will return Shapely's shape object instances
    both in text and binary mode.

    Similarly, shape objects can be sent to the database.

    This requires the Shapely library to be installed.

    :param info: The object with the information about the geometry type.
    :param context: The context where to register the adapters. If `!None`,
        register it globally.

    .. note::

        Registering the adapters doesn't affect objects already created, even
        if they are children of the registered context. For instance,
        registering the adapter globally doesn't affect already existing
        connections.
