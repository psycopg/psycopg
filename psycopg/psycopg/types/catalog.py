"""
Adapters for catalog types.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

import re
import struct
from typing import TYPE_CHECKING, ClassVar, Self, cast, overload
from collections.abc import Callable, Iterable

from .. import _oids
from .. import errors as e
from .. import postgres
from ..pq import Format
from ..abc import AdaptContext, Buffer
from ..adapt import Dumper, Loader
from .._struct import pack_uint4, pack_uint8, unpack_uint4, unpack_uint8
from .._cmodule import _psycopg

_pack_tid = cast(Callable[[int, int], bytes], struct.Struct("!IH").pack)
_unpack_tid = cast(Callable[[Buffer], "tuple[int, int]"], struct.Struct("!IH").unpack)

# Vectors use the binary format of the arrays, with one dimension and no null:
# ndim, hasnull, elemtype, dim, lbound.
_unpack_vector_head = cast(
    Callable[[Buffer], "tuple[int, int, int, int, int]"],
    struct.Struct("!iiIii").unpack_from,
)
_VECTOR_HEAD_SIZE = 20
_pack_vector_head = cast(
    Callable[[int, int, int, int, int], bytes], struct.Struct("!iiIii").pack
)


class Lsn(str):
    """PostgreSQL LSN (Log Sequence Number).

    Subclass of ``str`` so existing code that receives ``pg_lsn`` as a plain
    string continues to work. Ordering operators use integer comparison, which
    is correct for LSNs (string ordering is wrong when the hex segments differ
    in digit count, e.g. ``"F/0"`` vs ``"10/0"``).
    """

    __slots__ = ("_value", "__weakref__")

    _value: int

    # Same rules of the PostgreSQL pg_lsn input function: 1 to 8 hex digits on
    # each side of the slash.
    _re_lsn: ClassVar[re.Pattern[str]] = re.compile(
        r"([0-9A-Fa-f]{1,8})/([0-9A-Fa-f]{1,8})"
    )

    def __new__(cls, value: int | str) -> Lsn:
        if isinstance(value, str):
            value = cls._parse_lsn(value)
        elif not isinstance(value, int):
            raise TypeError(
                f"Lsn() argument must be int or str, not {type(value).__name__}"
            )

        if not 0 <= value < 2**64:
            raise OverflowError("Lsn value must be in the unsigned 64 bits range")

        high = value >> 32
        low = value & 0xFFFFFFFF
        s = f"{high:X}/{low:X}"

        lsn = super().__new__(cls, s)
        lsn._value = value
        return lsn

    def __repr__(self) -> str:
        return f"{type(self).__name__}({super().__repr__()})"

    def __reduce__(self) -> tuple[type[Lsn], tuple[int]]:
        return (type(self), (self._value,))

    def __int__(self) -> int:
        return self._value

    def __bool__(self) -> bool:
        return bool(self._value)

    def __add__(self, other: int) -> Lsn:  # type: ignore[override]
        if isinstance(other, int):
            return Lsn(self._value + other)
        return NotImplemented

    def __radd__(self, other: int) -> Lsn:
        if isinstance(other, int):
            return Lsn(other + self._value)
        return NotImplemented

    @overload
    def __sub__(self, other: Lsn) -> int: ...

    @overload
    def __sub__(self, other: int) -> Lsn: ...

    def __sub__(self, other: Lsn | int) -> int | Lsn:
        if isinstance(other, Lsn):
            return self._value - other._value
        if isinstance(other, int):
            return Lsn(self._value - other)
        return NotImplemented

    # Equality with a str compares the value, so it is case insensitive and
    # ignores leading zeros. The hash is the one of the canonical string, so
    # only canonical strings can be used to look up Lsn keys in a dict.
    def __eq__(self, other: object) -> bool:
        if isinstance(other, Lsn):
            return self._value == other._value
        if isinstance(other, str):
            try:
                return self._value == self._parse_lsn(other)
            except ValueError:
                return False
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        if isinstance(other, str):
            return not self.__eq__(other)
        return NotImplemented

    __hash__ = str.__hash__

    def __lt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value < self._to_value(other)
        return NotImplemented

    def __le__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value <= self._to_value(other)
        return NotImplemented

    def __gt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value > self._to_value(other)
        return NotImplemented

    def __ge__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value >= self._to_value(other)
        return NotImplemented

    @classmethod
    def _parse_lsn(cls, s: str) -> int:
        if not (m := cls._re_lsn.fullmatch(s)):
            raise ValueError(f"invalid Lsn value: {s!r}")
        return (int(m[1], 16) << 32) | int(m[2], 16)

    @classmethod
    def _to_value(cls, s: str) -> int:
        return s._value if isinstance(s, Lsn) else cls._parse_lsn(s)


# Use the C implementation of the object if available.
if _psycopg and not TYPE_CHECKING:
    Lsn = _psycopg.Lsn  # noqa: F811


class _UintStr(str):
    """Base class for the catalog types represented by an unsigned integer.

    Subclass of ``str`` so existing code that receives these types as plain
    strings continues to work. Subclasses must define `_bits`.
    """

    __slots__ = ("_value", "__weakref__")

    _value: int
    _bits: ClassVar[int]

    # Stricter than the PostgreSQL input functions, which, depending on the
    # server version, also accept spaces, signs, octal and hex numbers.
    _re_uint: ClassVar[re.Pattern[str]] = re.compile(r"0|[1-9][0-9]*")

    def __new__(cls, value: int | str) -> Self:
        name = cls.__name__
        if isinstance(value, str):
            value = cls._parse(value)
        elif not isinstance(value, int):
            raise TypeError(
                f"{name}() argument must be int or str, not {type(value).__name__}"
            )

        if not 0 <= value < 1 << cls._bits:
            raise OverflowError(
                f"{name} value must be in the unsigned {cls._bits} bits range"
            )

        rv = super().__new__(cls, str(value))
        rv._value = value
        return rv

    def __repr__(self) -> str:
        return f"{type(self).__name__}({super().__repr__()})"

    def __reduce__(self) -> tuple[type[Self], tuple[int]]:
        return (type(self), (self._value,))

    def __int__(self) -> int:
        return self._value

    def __bool__(self) -> bool:
        return bool(self._value)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, _UintStr):
            return self._value == other._value
        if isinstance(other, str):
            try:
                return self._value == self._parse(other)
            except ValueError:
                return False
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        if isinstance(other, str):
            return not self.__eq__(other)
        return NotImplemented

    __hash__ = str.__hash__

    # PostgreSQL defines no ordering for most of these types. Raise instead
    # of returning NotImplemented, which would fall back on the str ordering.
    def _unorderable(self, other: object) -> bool:
        raise TypeError(f"{type(self).__name__} objects cannot be ordered")

    __lt__ = __le__ = __gt__ = __ge__ = _unorderable

    @classmethod
    def _parse(cls, s: str) -> int:
        if not cls._re_uint.fullmatch(s):
            raise ValueError(f"invalid {cls.__name__} value: {s!r}")
        return int(s)

    @classmethod
    def _to_value(cls, s: str) -> int:
        return s._value if isinstance(s, _UintStr) else cls._parse(s)


class Xid(_UintStr):
    """PostgreSQL transaction identifier (32 bits)."""

    __slots__ = ()
    _bits = 32


class Xid8(_UintStr):
    """PostgreSQL full transaction identifier (64 bits)."""

    __slots__ = ()
    _bits = 64

    @property
    def epoch(self) -> int:
        """The number of times the 32 bits transaction counter wrapped around."""
        return self._value >> 32

    @property
    def xid(self) -> Xid:
        """The 32 bits transaction identifier, without the epoch."""
        return Xid(self._value & 0xFFFFFFFF)

    def __lt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value < self._to_value(other)
        return NotImplemented

    def __le__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value <= self._to_value(other)
        return NotImplemented

    def __gt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value > self._to_value(other)
        return NotImplemented

    def __ge__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value >= self._to_value(other)
        return NotImplemented


class Cid(_UintStr):
    """PostgreSQL command identifier (32 bits)."""

    __slots__ = ()
    _bits = 32


class Tid(str):
    """PostgreSQL tuple identifier: the physical location of a row in a table.

    Subclass of ``str`` so existing code that receives ``tid`` as a plain
    string continues to work. Ordering operators compare the (block, offset)
    pair numerically.
    """

    __slots__ = ("_value", "__weakref__")

    _value: tuple[int, int]

    # The format of the PostgreSQL output function; spaces and signs, which
    # the input function may tolerate, are not accepted.
    _re_tid: ClassVar[re.Pattern[str]] = re.compile(r"\(([0-9]+),([0-9]+)\)")

    @overload
    def __new__(cls, value: str) -> Self: ...

    @overload
    def __new__(cls, value: int, offset: int) -> Self: ...

    def __new__(cls, value: int | str, offset: int | None = None) -> Self:
        if isinstance(value, str) and offset is None:
            block, offset = cls._parse_tid(value)
        elif isinstance(value, int) and isinstance(offset, int):
            block = value
        else:
            raise TypeError("Tid() arguments must be a str or two int")

        if not 0 <= block < 2**32:
            raise OverflowError("Tid block must be in the unsigned 32 bits range")
        if not 0 <= offset < 2**16:
            raise OverflowError("Tid offset must be in the unsigned 16 bits range")

        tid = super().__new__(cls, f"({block},{offset})")
        tid._value = (block, offset)
        return tid

    def __repr__(self) -> str:
        return f"{type(self).__name__}({super().__repr__()})"

    def __reduce__(self) -> tuple[type[Self], tuple[int, int]]:
        return (type(self), self._value)

    @property
    def block(self) -> int:
        """The number of the block containing the row."""
        return self._value[0]

    @property
    def offset(self) -> int:
        """The position of the row within the block."""
        return self._value[1]

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Tid):
            return self._value == other._value
        if isinstance(other, str):
            try:
                return self._value == self._parse_tid(other)
            except ValueError:
                return False
        return NotImplemented

    def __ne__(self, other: object) -> bool:
        if isinstance(other, str):
            return not self.__eq__(other)
        return NotImplemented

    __hash__ = str.__hash__

    def __lt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value < self._to_value(other)
        return NotImplemented

    def __le__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value <= self._to_value(other)
        return NotImplemented

    def __gt__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value > self._to_value(other)
        return NotImplemented

    def __ge__(self, other: object) -> bool:
        if isinstance(other, str):
            return self._value >= self._to_value(other)
        return NotImplemented

    @classmethod
    def _parse_tid(cls, s: str) -> tuple[int, int]:
        if not (m := cls._re_tid.fullmatch(s)):
            raise ValueError(f"invalid Tid value: {s!r}")
        return (int(m[1]), int(m[2]))

    @classmethod
    def _to_value(cls, s: str) -> tuple[int, int]:
        return s._value if isinstance(s, Tid) else cls._parse_tid(s)


class _IntVector(tuple[int, ...]):
    """Base class for the catalog types represented by a sequence of integers.

    Subclasses must define `_min`, `_max`.
    """

    __slots__ = ()

    _min: ClassVar[int]
    _max: ClassVar[int]

    def __new__(cls, values: Iterable[int] = ()) -> Self:
        rv = super().__new__(cls, values)
        for item in rv:
            if not isinstance(item, int):
                raise TypeError(
                    f"{cls.__name__} items must be int, not {type(item).__name__}"
                )
            if not cls._min <= item <= cls._max:
                raise OverflowError(
                    f"{cls.__name__} items must be between {cls._min} and {cls._max}"
                )
        return rv

    def __repr__(self) -> str:
        return f"{type(self).__name__}({super().__repr__()})"


class Int2Vector(_IntVector):
    """PostgreSQL :sql:`int2vector`: a sequence of 16 bits signed integers."""

    __slots__ = ()
    _min = -(2**15)
    _max = 2**15 - 1

    # PostgreSQL only defines equality for int2vector. Raise instead of
    # returning NotImplemented, which would fall back on the tuple ordering.
    def _unorderable(self, other: object) -> bool:
        raise TypeError(f"{type(self).__name__} objects cannot be ordered")

    __lt__ = __le__ = __gt__ = __ge__ = _unorderable


class OidVector(_IntVector):
    """PostgreSQL :sql:`oidvector`: a sequence of 32 bits unsigned integers."""

    __slots__ = ()
    _min = 0
    _max = 2**32 - 1

    # Same ordering of PostgreSQL: shorter vectors first.
    def __lt__(self, other: object) -> bool:
        if isinstance(other, tuple):
            return self._sort_key(self) < self._sort_key(other)
        return NotImplemented

    def __le__(self, other: object) -> bool:
        if isinstance(other, tuple):
            return self._sort_key(self) <= self._sort_key(other)
        return NotImplemented

    def __gt__(self, other: object) -> bool:
        if isinstance(other, tuple):
            return self._sort_key(self) > self._sort_key(other)
        return NotImplemented

    def __ge__(self, other: object) -> bool:
        if isinstance(other, tuple):
            return self._sort_key(self) >= self._sort_key(other)
        return NotImplemented

    @staticmethod
    def _sort_key(t: tuple[object, ...]) -> tuple[object, ...]:
        return (len(t), *t)


class LsnLoader(Loader):
    def load(self, data: Buffer) -> Lsn:
        try:
            return Lsn(str(data, "utf-8"))
        except ValueError:
            raise e.DataError(f"invalid Lsn value: {bytes(data)!r}") from None


class LsnBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> Lsn:
        try:
            value = unpack_uint8(data)[0]
        except struct.error:
            raise e.DataError("invalid Lsn data") from None
        return Lsn(value)


class LsnDumper(Dumper):
    oid = _oids.PG_LSN_OID

    def dump(self, obj: Lsn) -> Buffer | None:
        return str(obj).encode()


class LsnBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.PG_LSN_OID

    def dump(self, obj: Lsn) -> Buffer | None:
        return pack_uint8(int(obj))


class XidLoader(Loader):
    def load(self, data: Buffer) -> Xid:
        try:
            return Xid(str(data, "utf-8"))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid Xid value: {bytes(data)!r}") from None


class XidBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> Xid:
        try:
            value = unpack_uint4(data)[0]
        except struct.error:
            raise e.DataError("invalid Xid data") from None
        return Xid(value)


class XidDumper(Dumper):
    oid = _oids.XID_OID

    def dump(self, obj: Xid) -> Buffer | None:
        return str(obj).encode()


class XidBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.XID_OID

    def dump(self, obj: Xid) -> Buffer | None:
        return pack_uint4(int(obj))


class Xid8Loader(Loader):
    def load(self, data: Buffer) -> Xid8:
        try:
            return Xid8(str(data, "utf-8"))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid Xid8 value: {bytes(data)!r}") from None


class Xid8BinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> Xid8:
        try:
            value = unpack_uint8(data)[0]
        except struct.error:
            raise e.DataError("invalid Xid8 data") from None
        return Xid8(value)


class Xid8Dumper(Dumper):
    oid = _oids.XID8_OID

    def dump(self, obj: Xid8) -> Buffer | None:
        return str(obj).encode()


class Xid8BinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.XID8_OID

    def dump(self, obj: Xid8) -> Buffer | None:
        return pack_uint8(int(obj))


class CidLoader(Loader):
    def load(self, data: Buffer) -> Cid:
        try:
            return Cid(str(data, "utf-8"))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid Cid value: {bytes(data)!r}") from None


class CidBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> Cid:
        try:
            value = unpack_uint4(data)[0]
        except struct.error:
            raise e.DataError("invalid Cid data") from None
        return Cid(value)


class CidDumper(Dumper):
    oid = _oids.CID_OID

    def dump(self, obj: Cid) -> Buffer | None:
        return str(obj).encode()


class CidBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.CID_OID

    def dump(self, obj: Cid) -> Buffer | None:
        return pack_uint4(int(obj))


class TidLoader(Loader):
    def load(self, data: Buffer) -> Tid:
        try:
            return Tid(str(data, "utf-8"))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid Tid value: {bytes(data)!r}") from None


class TidBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> Tid:
        try:
            block, offset = _unpack_tid(data)
        except struct.error:
            raise e.DataError("invalid Tid data") from None
        return Tid(block, offset)


class TidDumper(Dumper):
    oid = _oids.TID_OID

    def dump(self, obj: Tid) -> Buffer | None:
        return str(obj).encode()


class TidBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.TID_OID

    def dump(self, obj: Tid) -> Buffer | None:
        return _pack_tid(obj.block, obj.offset)


class _IntVectorBinaryLoader(Loader):
    """Base class to load vectors in binary format.

    Subclasses must define `_elem_oid`, `_items`.
    """

    format = Format.BINARY

    # The oid of the items.
    _elem_oid: ClassVar[int]

    # The format of an item: the length followed by the value.
    _items: ClassVar[struct.Struct]

    def _load_items(self, data: Buffer) -> list[int]:
        try:
            ndim, hasnull, oid, nitems, lbound = _unpack_vector_head(data)
            items = list(self._items.iter_unpack(data[_VECTOR_HEAD_SIZE:]))
        except struct.error:
            raise e.DataError("invalid vector data") from None

        if ndim != 1 or hasnull or oid != self._elem_oid or lbound != 0:
            raise e.DataError("invalid vector header")
        if len(items) != nitems:
            raise e.DataError("invalid vector length")

        size = self._items.size - 4
        if any(length != size for length, _ in items):
            raise e.DataError("invalid vector item length")

        return [value for _, value in items]


class _IntVectorBinaryDumper(Dumper):
    """Base class to dump vectors in binary format.

    Subclasses must define `_elem_oid`, `_items`.
    """

    format = Format.BINARY

    # The oid of the items.
    _elem_oid: ClassVar[int]

    # The format of an item: the length followed by the value.
    _items: ClassVar[struct.Struct]

    def dump(self, obj: _IntVector) -> Buffer | None:
        if not obj:
            # The server refuses the binary format of an empty vector,
            # although it is the one it emits.
            raise e.DataError(
                f"cannot dump an empty {type(obj).__name__} in binary format"
            )

        pack = self._items.pack
        size = self._items.size - 4
        head = _pack_vector_head(1, 0, self._elem_oid, len(obj), 0)
        return head + b"".join(pack(size, item) for item in obj)


class Int2VectorLoader(Loader):
    def load(self, data: Buffer) -> Int2Vector:
        try:
            return Int2Vector(map(int, bytes(data).split()))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid int2vector value: {bytes(data)!r}") from None


class Int2VectorBinaryLoader(_IntVectorBinaryLoader):
    _elem_oid = _oids.INT2_OID
    _items = struct.Struct("!ih")

    def load(self, data: Buffer) -> Int2Vector:
        return Int2Vector(self._load_items(data))


class Int2VectorDumper(Dumper):
    oid = _oids.INT2VECTOR_OID

    def dump(self, obj: Int2Vector) -> Buffer | None:
        return " ".join(map(str, obj)).encode()


class Int2VectorBinaryDumper(_IntVectorBinaryDumper):
    oid = _oids.INT2VECTOR_OID
    _elem_oid = _oids.INT2_OID
    _items = struct.Struct("!ih")


class OidVectorLoader(Loader):
    def load(self, data: Buffer) -> OidVector:
        try:
            return OidVector(map(int, bytes(data).split()))
        except (ValueError, OverflowError):
            raise e.DataError(f"invalid oidvector value: {bytes(data)!r}") from None


class OidVectorBinaryLoader(_IntVectorBinaryLoader):
    _elem_oid = _oids.OID_OID
    _items = struct.Struct("!iI")

    def load(self, data: Buffer) -> OidVector:
        return OidVector(self._load_items(data))


class OidVectorDumper(Dumper):
    oid = _oids.OIDVECTOR_OID

    def dump(self, obj: OidVector) -> Buffer | None:
        return " ".join(map(str, obj)).encode()


class OidVectorBinaryDumper(_IntVectorBinaryDumper):
    oid = _oids.OIDVECTOR_OID
    _elem_oid = _oids.OID_OID
    _items = struct.Struct("!iI")


def register_default_adapters(context: AdaptContext) -> None:
    adapters = context.adapters
    adapters.register_loader("pg_lsn", LsnLoader)
    adapters.register_loader("pg_lsn", LsnBinaryLoader)
    adapters.register_dumper(Lsn, LsnDumper)
    adapters.register_dumper(Lsn, LsnBinaryDumper)
    adapters.register_loader("xid", XidLoader)
    adapters.register_loader("xid", XidBinaryLoader)
    adapters.register_dumper(Xid, XidDumper)
    adapters.register_dumper(Xid, XidBinaryDumper)
    adapters.register_loader("xid8", Xid8Loader)
    adapters.register_loader("xid8", Xid8BinaryLoader)
    adapters.register_dumper(Xid8, Xid8Dumper)
    adapters.register_dumper(Xid8, Xid8BinaryDumper)
    adapters.register_loader("cid", CidLoader)
    adapters.register_loader("cid", CidBinaryLoader)
    adapters.register_dumper(Cid, CidDumper)
    adapters.register_dumper(Cid, CidBinaryDumper)
    adapters.register_loader("tid", TidLoader)
    adapters.register_loader("tid", TidBinaryLoader)
    adapters.register_dumper(Tid, TidDumper)
    adapters.register_dumper(Tid, TidBinaryDumper)


def register_catalog_vectors(context: AdaptContext | None = None) -> None:
    """Register the adapters to load and dump the catalog vector types.

    :param context: The context where to register the adapters. If `!None`,
        register it globally.

    After registration, :sql:`int2vector` and :sql:`oidvector` values are
    loaded as `Int2Vector` and `OidVector` instead of `!str`.

    .. note::

        Registering the adapters doesn't affect objects already created, even
        if they are children of the registered context. For instance,
        registering the adapter globally doesn't affect already existing
        connections.
    """
    adapters = context.adapters if context else postgres.adapters

    # The text dumpers are registered last, to be the default ones, because
    # an empty vector cannot be dumped in binary format.
    adapters.register_loader("int2vector", Int2VectorLoader)
    adapters.register_loader("int2vector", Int2VectorBinaryLoader)
    adapters.register_dumper(Int2Vector, Int2VectorBinaryDumper)
    adapters.register_dumper(Int2Vector, Int2VectorDumper)
    adapters.register_loader("oidvector", OidVectorLoader)
    adapters.register_loader("oidvector", OidVectorBinaryLoader)
    adapters.register_dumper(OidVector, OidVectorBinaryDumper)
    adapters.register_dumper(OidVector, OidVectorDumper)
