"""
Adapters for catalog types.
"""

# Copyright (C) 2026 The Psycopg Team

from __future__ import annotations

import re
import struct
from typing import TYPE_CHECKING, ClassVar, overload

from .. import _oids
from .. import errors as e
from ..pq import Format
from ..abc import AdaptContext, Buffer
from ..adapt import Dumper, Loader
from .._struct import pack_uint8, unpack_uint8
from .._cmodule import _psycopg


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


def register_default_adapters(context: AdaptContext) -> None:
    adapters = context.adapters
    adapters.register_loader("pg_lsn", LsnLoader)
    adapters.register_loader("pg_lsn", LsnBinaryLoader)
    adapters.register_dumper(Lsn, LsnDumper)
    adapters.register_dumper(Lsn, LsnBinaryDumper)
