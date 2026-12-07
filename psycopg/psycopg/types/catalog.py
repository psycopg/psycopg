"""
Adapters for catalog types.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

import re
import struct
from typing import TYPE_CHECKING, Callable, ClassVar, cast, overload

from .. import _oids
from .. import errors as e
from ..pq import Format
from ..abc import AdaptContext, Buffer
from ..adapt import Dumper, Loader
from .._compat import Self
from .._struct import pack_uint4, pack_uint8, unpack_uint4, unpack_uint8
from .._cmodule import _psycopg

_pack_tid = cast(Callable[[int, int], bytes], struct.Struct("!IH").pack)
_unpack_tid = cast(Callable[[Buffer], "tuple[int, int]"], struct.Struct("!IH").unpack)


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
