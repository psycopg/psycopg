"""
Adapters for date/time types.
"""

# Copyright (C) 2020 The Psycopg Team

from __future__ import annotations

import re
import struct
from typing import TYPE_CHECKING, Any, cast
from datetime import date, datetime, time, timedelta, timezone
from collections.abc import Callable

from .. import _oids, postgres
from ..pq import Format
from .._tz import get_tzinfo
from ..abc import AdaptContext, DumperKey
from ..adapt import Buffer, Dumper, Loader, PyFormat
from ..errors import DataError, InterfaceError
from .._struct import pack_int4, pack_int8, unpack_int4, unpack_int8

if TYPE_CHECKING:
    from .._connection_base import BaseConnection

_struct_timetz = struct.Struct("!qi")  # microseconds, sec tz offset
_pack_timetz = cast(Callable[[int, int], bytes], _struct_timetz.pack)
_unpack_timetz = cast(Callable[[Buffer], "tuple[int, int]"], _struct_timetz.unpack)

_struct_interval = struct.Struct("!qii")  # microseconds, days, months
_pack_interval = cast(Callable[[int, int, int], bytes], _struct_interval.pack)
_unpack_interval = cast(
    Callable[[Buffer], "tuple[int, int, int]"], _struct_interval.unpack
)

utc = timezone.utc
_pg_date_epoch_days = date(2000, 1, 1).toordinal()
_pg_datetime_epoch = datetime(2000, 1, 1)
_pg_datetimetz_epoch = datetime(2000, 1, 1, tzinfo=utc)
_py_date_min_days = date.min.toordinal()


def _unpack_date(data: Buffer) -> int:
    try:
        return unpack_int4(data)[0]
    except struct.error:
        raise DataError(f"bad date binary data: {len(data)} bytes") from None


def _unpack_micros(data: Buffer) -> int:
    try:
        return unpack_int8(data)[0]
    except struct.error:
        raise DataError(f"bad time binary data: {len(data)} bytes") from None


class DateDumper(Dumper):
    oid = _oids.DATE_OID

    def dump(self, obj: date) -> Buffer | None:
        # NOTE: whatever the PostgreSQL DateStyle input format (DMY, MDY, YMD)
        # the YYYY-MM-DD is always understood correctly.
        return str(obj).encode()


class DateBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.DATE_OID

    def dump(self, obj: date) -> Buffer | None:
        days = obj.toordinal() - _pg_date_epoch_days
        return pack_int4(days)


class _BaseTimeDumper(Dumper):
    def get_key(self, obj: time, format: PyFormat) -> DumperKey:
        # Use (cls,) to report the need to upgrade to a dumper for timetz (the
        # Frankenstein of the data types).
        if not obj.tzinfo:
            return self.cls
        else:
            return (self.cls,)

    def upgrade(self, obj: time, format: PyFormat) -> Dumper:
        raise NotImplementedError

    def _get_offset(self, obj: time) -> timedelta:
        if (offset := obj.utcoffset()) is None:
            raise DataError(
                f"cannot calculate the offset of tzinfo '{obj.tzinfo}' without a date"
            )
        return offset


class _BaseTimeTextDumper(_BaseTimeDumper):
    def dump(self, obj: time) -> Buffer | None:
        return str(obj).encode()


class TimeDumper(_BaseTimeTextDumper):
    oid = _oids.TIME_OID

    def upgrade(self, obj: time, format: PyFormat) -> Dumper:
        if not obj.tzinfo:
            return self
        else:
            return TimeTzDumper(self.cls)


class TimeTzDumper(_BaseTimeTextDumper):
    oid = _oids.TIMETZ_OID

    def dump(self, obj: time) -> Buffer | None:
        self._get_offset(obj)
        return super().dump(obj)


class TimeBinaryDumper(_BaseTimeDumper):
    format = Format.BINARY
    oid = _oids.TIME_OID

    def dump(self, obj: time) -> Buffer | None:
        us = obj.microsecond + 1_000_000 * (
            obj.second + 60 * (obj.minute + 60 * obj.hour)
        )
        return pack_int8(us)

    def upgrade(self, obj: time, format: PyFormat) -> Dumper:
        if not obj.tzinfo:
            return self
        else:
            return TimeTzBinaryDumper(self.cls)


class TimeTzBinaryDumper(_BaseTimeDumper):
    format = Format.BINARY
    oid = _oids.TIMETZ_OID

    def dump(self, obj: time) -> Buffer | None:
        us = obj.microsecond + 1_000_000 * (
            obj.second + 60 * (obj.minute + 60 * obj.hour)
        )
        off = self._get_offset(obj)
        return _pack_timetz(us, -int(off.total_seconds()))


class _BaseDatetimeDumper(Dumper):
    def get_key(self, obj: datetime, format: PyFormat) -> DumperKey:
        # Use (cls,) to report the need to upgrade (downgrade, actually) to a
        # dumper for naive timestamp.
        if obj.tzinfo:
            return self.cls
        else:
            return (self.cls,)

    def upgrade(self, obj: datetime, format: PyFormat) -> Dumper:
        raise NotImplementedError


class _BaseDatetimeTextDumper(_BaseDatetimeDumper):
    def dump(self, obj: datetime) -> Buffer | None:
        # NOTE: whatever the PostgreSQL DateStyle input format (DMY, MDY, YMD)
        # the YYYY-MM-DD is always understood correctly.
        return str(obj).encode()


class DatetimeDumper(_BaseDatetimeTextDumper):
    oid = _oids.TIMESTAMPTZ_OID

    def upgrade(self, obj: datetime, format: PyFormat) -> Dumper:
        if obj.tzinfo:
            return self
        else:
            return DatetimeNoTzDumper(self.cls)


class DatetimeNoTzDumper(_BaseDatetimeTextDumper):
    oid = _oids.TIMESTAMP_OID


class DatetimeBinaryDumper(_BaseDatetimeDumper):
    format = Format.BINARY
    oid = _oids.TIMESTAMPTZ_OID

    def dump(self, obj: datetime) -> Buffer | None:
        delta = obj - _pg_datetimetz_epoch
        micros = delta.microseconds + 1_000_000 * (86_400 * delta.days + delta.seconds)
        return pack_int8(micros)

    def upgrade(self, obj: datetime, format: PyFormat) -> Dumper:
        if obj.tzinfo:
            return self
        else:
            return DatetimeNoTzBinaryDumper(self.cls)


class DatetimeNoTzBinaryDumper(_BaseDatetimeDumper):
    format = Format.BINARY
    oid = _oids.TIMESTAMP_OID

    def dump(self, obj: datetime) -> Buffer | None:
        delta = obj - _pg_datetime_epoch
        micros = delta.microseconds + 1_000_000 * (86_400 * delta.days + delta.seconds)
        return pack_int8(micros)


class TimedeltaDumper(Dumper):
    oid = _oids.INTERVAL_OID

    def __init__(self, cls: type, context: AdaptContext | None = None):
        super().__init__(cls, context)
        if _get_intervalstyle(self.connection) == b"sql_standard":
            self._dump_method = self._dump_sql
        else:
            self._dump_method = self._dump_any

    def dump(self, obj: timedelta) -> Buffer | None:
        return self._dump_method(self, obj)

    @staticmethod
    def _dump_any(self: TimedeltaDumper, obj: timedelta) -> bytes:
        # The comma is parsed ok by PostgreSQL but it's not documented
        # and it seems brittle to rely on it. CRDB doesn't consume it well.
        return str(obj).encode().replace(b",", b"")

    @staticmethod
    def _dump_sql(self: TimedeltaDumper, obj: timedelta) -> bytes:
        # sql_standard format needs explicit signs
        # otherwise -1 day 1 sec will mean -1 sec
        return b"%+d day %+d second %+d microsecond" % (
            obj.days,
            obj.seconds,
            obj.microseconds,
        )


class TimedeltaBinaryDumper(Dumper):
    format = Format.BINARY
    oid = _oids.INTERVAL_OID

    def dump(self, obj: timedelta) -> Buffer | None:
        micros = 1_000_000 * obj.seconds + obj.microseconds
        return _pack_interval(micros, obj.days, 0)


class DateLoader(Loader):
    _ORDER_YMD = 0
    _ORDER_DMY = 1
    _ORDER_MDY = 2

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        if (ds := _get_datestyle(self.connection)).startswith(b"I"):  # ISO
            self._order = self._ORDER_YMD
        elif ds.startswith(b"G"):  # German
            self._order = self._ORDER_DMY
        elif ds.startswith(b"S") or ds.startswith(b"P"):  # SQL or Postgres
            self._order = self._ORDER_DMY if ds.endswith(b"DMY") else self._ORDER_MDY
        else:
            raise InterfaceError(f"unexpected DateStyle: {ds.decode('ascii')}")

    def load(self, data: Buffer) -> date:
        if self._order == self._ORDER_YMD:
            ye = data[:4]
            mo = data[5:7]
            da = data[8:]
        elif self._order == self._ORDER_DMY:
            da = data[:2]
            mo = data[3:5]
            ye = data[6:]
        else:
            mo = data[:2]
            da = data[3:5]
            ye = data[6:]

        try:
            return date(int(ye), int(mo), int(da))
        except ValueError as ex:
            s = bytes(data).decode("utf8", "replace")
            if s == "infinity" or (s and len(s.split()[0]) > 10):
                raise DataError(f"date too large (after year 10K): {s!r}") from None
            elif s == "-infinity" or "BC" in s:
                raise DataError(f"date too small (before year 1): {s!r}") from None
            else:
                raise DataError(f"can't parse date {s!r}: {ex}") from None


class DateBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> date:
        days = _unpack_date(data) + _pg_date_epoch_days
        try:
            return date.fromordinal(days)
        except (ValueError, OverflowError):
            if days < _py_date_min_days:
                raise DataError("date too small (before year 1)") from None
            else:
                raise DataError("date too large (after year 10K)") from None


class TimeLoader(Loader):
    _re_format = re.compile(rb"^(\d+):(\d+):(\d+)(?:\.(\d+))?")

    def load(self, data: Buffer) -> time:
        if not (m := self._re_format.match(data)):
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse time {s!r}")

        ho, mi, se, fr = m.groups()

        # Pad the fraction of second to get micros
        if fr:
            us = int(fr)
            if len(fr) < 6:
                us *= _uspad[len(fr)]
        else:
            us = 0

        try:
            return time(int(ho), int(mi), int(se), us)
        except ValueError as e:
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse time {s!r}: {e}") from None


class TimeBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> time:
        val = _unpack_micros(data)
        val, us = divmod(val, 1_000_000)
        val, s = divmod(val, 60)
        h, m = divmod(val, 60)
        try:
            return time(h, m, s, us)
        except ValueError:
            raise DataError(f"time not supported by Python: hour={h}") from None


class TimetzLoader(Loader):
    _re_format = re.compile(rb"""(?ix)
        ^
        (\d+) : (\d+) : (\d+) (?: \. (\d+) )?       # Time and micros
        ([-+]) (\d+) (?: : (\d+) )? (?: : (\d+) )?  # Timezone
        $
        """)

    def load(self, data: Buffer) -> time:
        if not (m := self._re_format.match(data)):
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse timetz {s!r}")

        ho, mi, se, fr, sgn, oh, om, os = m.groups()

        # Pad the fraction of second to get the micros
        if fr:
            us = int(fr)
            if len(fr) < 6:
                us *= _uspad[len(fr)]
        else:
            us = 0

        # Calculate timezone
        off = 60 * 60 * int(oh)
        if om:
            off += 60 * int(om)
        if os:
            off += int(os)
        tz = timezone(timedelta(0, off if sgn == b"+" else -off))

        try:
            return time(int(ho), int(mi), int(se), us, tz)
        except ValueError as e:
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse timetz {s!r}: {e}") from None


class TimetzBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> time:
        try:
            val, off = _unpack_timetz(data)
        except struct.error:
            raise DataError(f"bad timetz binary data: {len(data)} bytes") from None

        val, us = divmod(val, 1_000_000)
        val, s = divmod(val, 60)
        h, m = divmod(val, 60)

        try:
            return time(h, m, s, us, timezone(timedelta(seconds=-off)))
        except ValueError:
            raise DataError(f"time not supported by Python: hour={h}") from None


class TimestampLoader(Loader):
    _re_format = re.compile(rb"""(?ix)
        ^
        (\d+) [^a-z0-9] (\d+) [^a-z0-9] (\d+)   # Date
        (?: T | [^a-z0-9] )                     # Separator, including T
        (\d+) [^a-z0-9] (\d+) [^a-z0-9] (\d+)   # Time
        (?: \.(\d+) )?                          # Micros
        $
        """)
    _re_format_pg = re.compile(rb"""(?ix)
        ^
        [a-z]+          [^a-z0-9]               # DoW, separator
        (\d+|[a-z]+)    [^a-z0-9]               # Month or day
        (\d+|[a-z]+)    [^a-z0-9]               # Month or day
        (\d+) [^a-z0-9] (\d+) [^a-z0-9] (\d+)   # Time
        (?: \.(\d+) )?                          # Micros
        [^a-z0-9] (\d+)                         # Year
        $
        """)

    _ORDER_YMD = 0
    _ORDER_DMY = 1
    _ORDER_MDY = 2
    _ORDER_PGDM = 3
    _ORDER_PGMD = 4

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        if (ds := _get_datestyle(self.connection)).startswith(b"I"):  # ISO
            self._order = self._ORDER_YMD
        elif ds.startswith(b"G"):  # German
            self._order = self._ORDER_DMY
        elif ds.startswith(b"S"):  # SQL
            self._order = self._ORDER_DMY if ds.endswith(b"DMY") else self._ORDER_MDY
        elif ds.startswith(b"P"):  # Postgres
            self._order = self._ORDER_PGDM if ds.endswith(b"DMY") else self._ORDER_PGMD
            self._re_format = self._re_format_pg
        else:
            raise InterfaceError(f"unexpected DateStyle: {ds.decode('ascii')}")

    def load(self, data: Buffer) -> datetime:
        if not (m := self._re_format.match(data)):
            raise _get_timestamp_load_error(self.connection, data) from None

        if self._order == self._ORDER_YMD:
            ye, mo, da, ho, mi, se, fr = m.groups()
            imo = int(mo)
        elif self._order == self._ORDER_DMY:
            da, mo, ye, ho, mi, se, fr = m.groups()
            imo = int(mo)
        elif self._order == self._ORDER_MDY:
            mo, da, ye, ho, mi, se, fr = m.groups()
            imo = int(mo)
        else:
            if self._order == self._ORDER_PGDM:
                da, mo, ho, mi, se, fr, ye = m.groups()
            else:
                mo, da, ho, mi, se, fr, ye = m.groups()
            try:
                imo = _month_abbr[mo]
            except KeyError:
                s = mo.decode("utf8", "replace")
                raise DataError(f"can't parse month: {s!r}") from None

        # Pad the fraction of second to get the micros
        if fr:
            us = int(fr)
            if len(fr) < 6:
                us *= _uspad[len(fr)]
        else:
            us = 0

        try:
            return datetime(int(ye), imo, int(da), int(ho), int(mi), int(se), us)
        except ValueError as ex:
            raise _get_timestamp_load_error(self.connection, data, ex) from None


class TimestampBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> datetime:
        micros = _unpack_micros(data)
        try:
            return _pg_datetime_epoch + timedelta(microseconds=micros)
        except OverflowError:
            if micros <= 0:
                raise DataError("timestamp too small (before year 1)") from None
            else:
                raise DataError("timestamp too large (after year 10K)") from None


class TimestamptzLoader(Loader):
    _re_format = re.compile(rb"""(?ix)
        ^
        (\d+) [^a-z0-9] (\d+) [^a-z0-9] (\d+)       # Date
        (?: T | [^a-z0-9] )                         # Separator, including T
        (\d+) [^a-z0-9] (\d+) [^a-z0-9] (\d+)       # Time
        (?: \.(\d+) )?                              # Micros
        ([-+]) (\d+) (?: : (\d+) )? (?: : (\d+) )?  # Timezone
        $
        """)

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        self._timezone = get_tzinfo(self.connection.pgconn if self.connection else None)

        if _get_datestyle(self.connection).startswith(b"I"):  # ISO
            self._load_method = self._load_iso
        else:
            self._load_method = self._load_notimpl

    def load(self, data: Buffer) -> datetime:
        return self._load_method(self, data)

    @staticmethod
    def _load_iso(self: TimestamptzLoader, data: Buffer) -> datetime:
        if not (m := self._re_format.match(data)):
            raise _get_timestamp_load_error(self.connection, data) from None

        ye, mo, da, ho, mi, se, fr, sgn, oh, om, os = m.groups()

        # Pad the fraction of second to get the micros
        if fr:
            us = int(fr)
            if len(fr) < 6:
                us *= _uspad[len(fr)]
        else:
            us = 0

        # Calculate timezone offset
        soff = 60 * 60 * int(oh)
        if om:
            soff += 60 * int(om)
        if os:
            soff += int(os)
        tzoff = timedelta(0, soff if sgn == b"+" else -soff)

        # The return value is a datetime with the timezone of the connection
        # (in order to be consistent with the binary loader, which is the only
        # thing it can return). So create a temporary datetime object, in utc,
        # shift it by the offset parsed from the timestamp, and then move it to
        # the connection timezone.
        dt = None
        ex: Exception
        try:
            dt = datetime(int(ye), int(mo), int(da), int(ho), int(mi), int(se), us, utc)
            return (dt - tzoff).astimezone(self._timezone)
        except OverflowError as e:
            # If we have created the temporary 'dt' it means that we have a
            # datetime close to max, the shift pushed it past max, overflowing.
            # In this case return the datetime in a fixed offset timezone.
            if dt is not None:
                return dt.replace(tzinfo=timezone(tzoff))
            else:
                ex = e
        except ValueError as e:
            ex = e

        raise _get_timestamp_load_error(self.connection, data, ex) from None

    @staticmethod
    def _load_notimpl(self: TimestamptzLoader, data: Buffer) -> datetime:
        s = bytes(data).decode("utf8", "replace")
        ds = _get_datestyle(self.connection).decode("ascii")
        raise NotImplementedError(
            f"can't parse timestamptz with DateStyle {ds!r}: {s!r}"
        )


class TimestamptzBinaryLoader(Loader):
    format = Format.BINARY

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        self._timezone = get_tzinfo(self.connection.pgconn if self.connection else None)

    def load(self, data: Buffer) -> datetime:
        micros = _unpack_micros(data)
        try:
            ts = _pg_datetimetz_epoch + timedelta(microseconds=micros)
            return ts.astimezone(self._timezone)
        except OverflowError:
            # If we were asked about a timestamp which would overflow in UTC,
            # but not in the desired timezone (e.g. datetime.max at Chicago
            # timezone) we can still save the day by shifting the value by the
            # timezone offset and then replacing the timezone.
            if self._timezone:
                if utcoff := self._timezone.utcoffset(
                    datetime.min if micros < 0 else datetime.max
                ):
                    usoff = 1_000_000 * int(utcoff.total_seconds())
                    try:
                        ts = _pg_datetime_epoch + timedelta(microseconds=micros + usoff)
                    except OverflowError:
                        pass  # will raise downstream
                    else:
                        return ts.replace(tzinfo=self._timezone)

            if micros <= 0:
                raise DataError("timestamp too small (before year 1)") from None
            else:
                raise DataError("timestamp too large (after year 10K)") from None


class IntervalLoader(Loader):
    _re_interval = re.compile(
        rb"""
        (?: ([-+]?\d+) \s+ years? \s* )?                # Years
        (?: ([-+]?\d+) \s+ mons? \s* )?                 # Months
        (?: ([-+]?\d+) \s+ days? \s* )?                 # Days
        (?: ([-+])? (\d+) : (\d+) : (\d+ (?:\.\d+)?)    # Time
        )?
        """,
        re.VERBOSE,
    )

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        if _get_intervalstyle(self.connection) == b"postgres":
            self._load_method = self._load_postgres
        else:
            self._load_method = self._load_notimpl

    def load(self, data: Buffer) -> timedelta:
        return self._load_method(self, data)

    @staticmethod
    def _load_postgres(self: IntervalLoader, data: Buffer) -> timedelta:
        # All groups are optional. A prefix match would accept an empty
        # interval at the start of infinity and -infinity (PostgreSQL 17+).
        if not data or not (m := self._re_interval.fullmatch(data)):
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse interval {s!r}")

        ye, mo, da, sgn, ho, mi, se = m.groups()
        days = 0
        seconds = 0
        micros = 0

        if ye:
            days += 365 * int(ye)
        if mo:
            days += 30 * int(mo)
        if da:
            days += int(da)

        if ho:
            seconds = 3600 * int(ho) + 60 * int(mi)
            micros = round(float(se) * 1_000_000)
            if sgn == b"-":
                seconds = -seconds
                micros = -micros

        try:
            return timedelta(days=days, seconds=seconds, microseconds=micros)
        except OverflowError as e:
            s = bytes(data).decode("utf8", "replace")
            raise DataError(f"can't parse interval {s!r}: {e}") from None

    @staticmethod
    def _load_notimpl(self: IntervalLoader, data: Buffer) -> timedelta:
        s = bytes(data).decode("utf8", "replace")
        ints = _get_intervalstyle(self.connection).decode("utf8", "replace")
        raise NotImplementedError(
            f"can't parse interval with IntervalStyle {ints}: {s!r}"
        )


class IntervalBinaryLoader(Loader):
    format = Format.BINARY

    def load(self, data: Buffer) -> timedelta:
        try:
            micros, days, months = _unpack_interval(data)
        except struct.error:
            raise DataError(f"bad interval binary data: {len(data)} bytes") from None
        if months > 0:
            years, months = divmod(months, 12)
            days = days + 30 * months + 365 * years
        elif months < 0:
            years, months = divmod(-months, 12)
            days = days - 30 * months - 365 * years

        try:
            return timedelta(days=days, microseconds=micros)
        except OverflowError as e:
            raise DataError(f"can't parse interval: {e}") from None


def _get_datestyle(conn: BaseConnection[Any] | None) -> bytes:
    if conn and (ds := conn.pgconn.parameter_status(b"DateStyle")):
        return ds

    return b"ISO, DMY"


def _get_intervalstyle(conn: BaseConnection[Any] | None) -> bytes:
    if conn and (ints := conn.pgconn.parameter_status(b"IntervalStyle")):
        return ints

    return b"unknown"


def _get_timestamp_load_error(
    conn: BaseConnection[Any] | None, data: Buffer, ex: Exception | None = None
) -> Exception:
    s = bytes(data).decode("utf8", "replace")

    def is_overflow(s: str) -> bool:
        if not s:
            return False

        if not _get_datestyle(conn).startswith(b"P"):  # Postgres
            return len(s.split()[0]) > 10  # date is first token
        else:
            return len(s.split()[-1]) > 4  # year is last token

    if s == "-infinity" or s.endswith("BC"):
        return DataError(f"timestamp too small (before year 1): {s!r}")
    elif s == "infinity" or is_overflow(s):
        return DataError(f"timestamp too large (after year 10K): {s!r}")
    else:
        return DataError(f"can't parse timestamp {s!r}: {ex or '(unknown)'}")


_month_abbr = {
    n: i
    for i, n in enumerate(b"Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), 1)
}

# Pad to get microseconds from a fraction of seconds
_uspad = [0, 100_000, 10_000, 1_000, 100, 10, 1]


def register_default_adapters(context: AdaptContext) -> None:
    adapters = context.adapters
    adapters.register_dumper(date, DateDumper)
    adapters.register_dumper(date, DateBinaryDumper)

    # first register dumpers for 'timetz' oid, then the proper ones on time type.
    adapters.register_dumper(time, TimeTzDumper)
    adapters.register_dumper(time, TimeTzBinaryDumper)
    adapters.register_dumper(time, TimeDumper)
    adapters.register_dumper(time, TimeBinaryDumper)

    # first register dumpers for 'timestamp' oid, then the proper ones
    # on the datetime type.
    adapters.register_dumper(datetime, DatetimeNoTzDumper)
    adapters.register_dumper(datetime, DatetimeNoTzBinaryDumper)
    adapters.register_dumper(datetime, DatetimeDumper)
    adapters.register_dumper(datetime, DatetimeBinaryDumper)

    adapters.register_dumper(timedelta, TimedeltaDumper)
    adapters.register_dumper(timedelta, TimedeltaBinaryDumper)

    adapters.register_loader("date", DateLoader)
    adapters.register_loader("date", DateBinaryLoader)
    adapters.register_loader("time", TimeLoader)
    adapters.register_loader("time", TimeBinaryLoader)
    adapters.register_loader("timetz", TimetzLoader)
    adapters.register_loader("timetz", TimetzBinaryLoader)
    adapters.register_loader("timestamp", TimestampLoader)
    adapters.register_loader("timestamp", TimestampBinaryLoader)
    adapters.register_loader("timestamptz", TimestamptzLoader)
    adapters.register_loader("timestamptz", TimestamptzBinaryLoader)
    adapters.register_loader("interval", IntervalLoader)
    adapters.register_loader("interval", IntervalBinaryLoader)


# The reserved values PostgreSQL uses for infinite dates and timestamps.
# Text format uses the "infinity" and "-infinity" strings, binary format
# uses the extreme int4 (days, for dates) and int8 (microseconds, for
# timestamps) values. See
# https://www.postgresql.org/docs/current/datatype-datetime.html

_pg_date_inf_days = 2**31 - 1
_pg_date_neg_inf_days = -(2**31)
_pg_ts_inf_micros = 2**63 - 1
_pg_ts_neg_inf_micros = -(2**63)

# Infinite intervals (PostgreSQL 17+) have all the fields at their extremes.
# The text representation is the same in every IntervalStyle.
_pg_interval_inf = _pack_interval(2**63 - 1, 2**31 - 1, 2**31 - 1)
_pg_interval_neg_inf = _pack_interval(-(2**63), -(2**31), -(2**31))


def _wallclock(obj: datetime) -> datetime:
    # Compare aware datetimes by their wall time: there is no aware
    # `datetime.max` (attaching a tzinfo to it may overflow), so a timestamp
    # reading 9999-12-31 23:59:59.999999 in any timezone maps to infinity.
    return obj.replace(tzinfo=None) if obj.tzinfo is not None else obj


class InfinityDateDumper(DateDumper):
    """Dump `date.max` and `date.min` as :sql:`infinity` and :sql:`-infinity`."""

    def dump(self, obj: date) -> Buffer | None:
        if obj == date.max:
            return b"infinity"
        elif obj == date.min:
            return b"-infinity"
        else:
            return super().dump(obj)


class InfinityDateBinaryDumper(DateBinaryDumper):
    """
    Dump `date.max` and `date.min` as binary :sql:`infinity` and
    :sql:`-infinity`.
    """

    def dump(self, obj: date) -> Buffer | None:
        if obj == date.max:
            return pack_int4(_pg_date_inf_days)
        elif obj == date.min:
            return pack_int4(_pg_date_neg_inf_days)
        else:
            return super().dump(obj)


class InfinityDatetimeDumper(DatetimeDumper):
    """Dump an aware max or min `datetime` as :sql:`infinity` or :sql:`-infinity`."""

    def dump(self, obj: datetime) -> Buffer | None:
        wall = _wallclock(obj)
        if wall == datetime.max:
            return b"infinity"
        elif wall == datetime.min:
            return b"-infinity"
        else:
            return super().dump(obj)

    def upgrade(self, obj: datetime, format: PyFormat) -> Dumper:
        if obj.tzinfo:
            return self
        else:
            return InfinityDatetimeNoTzDumper(self.cls)


class InfinityDatetimeBinaryDumper(DatetimeBinaryDumper):
    """
    Dump an aware max or min `datetime` as binary :sql:`infinity` or
    :sql:`-infinity`.
    """

    def dump(self, obj: datetime) -> Buffer | None:
        wall = _wallclock(obj)
        if wall == datetime.max:
            return pack_int8(_pg_ts_inf_micros)
        elif wall == datetime.min:
            return pack_int8(_pg_ts_neg_inf_micros)
        else:
            return super().dump(obj)

    def upgrade(self, obj: datetime, format: PyFormat) -> Dumper:
        if obj.tzinfo:
            return self
        else:
            return InfinityDatetimeNoTzBinaryDumper(self.cls)


class InfinityDatetimeNoTzDumper(DatetimeNoTzDumper):
    """Dump a naive max or min `datetime` as :sql:`infinity` or :sql:`-infinity`."""

    def dump(self, obj: datetime) -> Buffer | None:
        if obj == datetime.max:
            return b"infinity"
        elif obj == datetime.min:
            return b"-infinity"
        else:
            return super().dump(obj)


class InfinityDatetimeNoTzBinaryDumper(DatetimeNoTzBinaryDumper):
    """
    Dump a naive max or min `datetime` as binary :sql:`infinity` or
    :sql:`-infinity`.
    """

    def dump(self, obj: datetime) -> Buffer | None:
        if obj == datetime.max:
            return pack_int8(_pg_ts_inf_micros)
        elif obj == datetime.min:
            return pack_int8(_pg_ts_neg_inf_micros)
        else:
            return super().dump(obj)


def _infinite_intervals_supported(dumper: Dumper) -> bool:
    # Before PostgreSQL 17 the text "infinity" is rejected, but the binary
    # representation is accepted as a huge finite interval: refuse to dump.
    # Without a connection we cannot know: let the server decide.
    conn = dumper.connection
    return not conn or conn.info.server_version >= 170000


def _check_inf_interval(supported: bool) -> None:
    if not supported:
        raise DataError("infinite intervals require PostgreSQL 17 or later")


class InfinityTimedeltaDumper(TimedeltaDumper):
    """
    Dump `timedelta.max` and `timedelta.min` as :sql:`infinity` and
    :sql:`-infinity`.
    """

    def __init__(self, cls: type, context: AdaptContext | None = None):
        super().__init__(cls, context)
        self._inf_ok = _infinite_intervals_supported(self)

    def dump(self, obj: timedelta) -> Buffer | None:
        if obj == timedelta.max:
            _check_inf_interval(self._inf_ok)
            return b"infinity"
        elif obj == timedelta.min:
            _check_inf_interval(self._inf_ok)
            return b"-infinity"
        else:
            return super().dump(obj)


class InfinityTimedeltaBinaryDumper(TimedeltaBinaryDumper):
    """
    Dump `timedelta.max` and `timedelta.min` as binary :sql:`infinity` and
    :sql:`-infinity`.
    """

    def __init__(self, cls: type, context: AdaptContext | None = None):
        super().__init__(cls, context)
        self._inf_ok = _infinite_intervals_supported(self)

    def dump(self, obj: timedelta) -> Buffer | None:
        if obj == timedelta.max:
            _check_inf_interval(self._inf_ok)
            return _pg_interval_inf
        elif obj == timedelta.min:
            _check_inf_interval(self._inf_ok)
            return _pg_interval_neg_inf
        else:
            return super().dump(obj)


class InfinityDateLoader(DateLoader):
    """Load :sql:`infinity` and :sql:`-infinity` as `date.max` and `date.min`."""

    def load(self, data: Buffer) -> date:
        raw = bytes(data)
        if raw == b"infinity":
            return date.max
        elif raw == b"-infinity":
            return date.min
        else:
            return super().load(data)


class InfinityDateBinaryLoader(DateBinaryLoader):
    """
    Load binary :sql:`infinity` and :sql:`-infinity` as `date.max` and
    `date.min`.
    """

    def load(self, data: Buffer) -> date:
        days = _unpack_date(data)
        if days == _pg_date_inf_days:
            return date.max
        elif days == _pg_date_neg_inf_days:
            return date.min
        else:
            return super().load(data)


class InfinityTimestampLoader(TimestampLoader):
    """
    Load :sql:`infinity` and :sql:`-infinity` as `datetime.max` and
    `datetime.min`.
    """

    def load(self, data: Buffer) -> datetime:
        raw = bytes(data)
        if raw == b"infinity":
            return datetime.max
        elif raw == b"-infinity":
            return datetime.min
        else:
            return super().load(data)


class InfinityTimestampBinaryLoader(TimestampBinaryLoader):
    """
    Load binary :sql:`infinity` and :sql:`-infinity` as `datetime.max` and
    `datetime.min`.
    """

    def load(self, data: Buffer) -> datetime:
        micros = _unpack_micros(data)
        if micros == _pg_ts_inf_micros:
            return datetime.max
        elif micros == _pg_ts_neg_inf_micros:
            return datetime.min
        else:
            return super().load(data)


class InfinityTimestamptzLoader(TimestamptzLoader):
    """
    Load :sql:`infinity` and :sql:`-infinity` with timezone as `datetime.max`
    and `datetime.min` in UTC.

    An infinite timestamp has no timezone, so it is returned with a fixed UTC
    offset instead of the connection timezone.
    """

    def load(self, data: Buffer) -> datetime:
        raw = bytes(data)
        if raw == b"infinity":
            return datetime.max.replace(tzinfo=utc)
        elif raw == b"-infinity":
            return datetime.min.replace(tzinfo=utc)
        else:
            return super().load(data)


class InfinityTimestamptzBinaryLoader(TimestamptzBinaryLoader):
    """
    Load binary :sql:`infinity` and :sql:`-infinity` with timezone as
    `datetime.max` and `datetime.min` in UTC.

    See `InfinityTimestamptzLoader` for the choice of timezone.
    """

    def load(self, data: Buffer) -> datetime:
        micros = _unpack_micros(data)
        if micros == _pg_ts_inf_micros:
            return datetime.max.replace(tzinfo=utc)
        elif micros == _pg_ts_neg_inf_micros:
            return datetime.min.replace(tzinfo=utc)
        else:
            return super().load(data)


class InfinityIntervalLoader(IntervalLoader):
    """
    Load :sql:`infinity` and :sql:`-infinity` as `timedelta.max` and
    `timedelta.min`.
    """

    def load(self, data: Buffer) -> timedelta:
        raw = bytes(data)
        if raw == b"infinity":
            return timedelta.max
        elif raw == b"-infinity":
            return timedelta.min
        else:
            return super().load(data)


class InfinityIntervalBinaryLoader(IntervalBinaryLoader):
    """
    Load binary :sql:`infinity` and :sql:`-infinity` as `timedelta.max` and
    `timedelta.min`.
    """

    def load(self, data: Buffer) -> timedelta:
        raw = bytes(data)
        if raw == _pg_interval_inf:
            return timedelta.max
        elif raw == _pg_interval_neg_inf:
            return timedelta.min
        else:
            return super().load(data)


def register_infinity_adapters(context: AdaptContext | None = None) -> None:
    r"""
    Map Python's `!date`, `!datetime`, `!timedelta` extremes to PostgreSQL
    infinities.

    Register adapters converting PostgreSQL :sql:`infinity`/:sql:`-infinity`
    dates and timestamps to `!date`\.\ `~datetime.date.max`/\
    `~datetime.date.min` and `!datetime`\.\ `~datetime.datetime.max`/\
    `~datetime.datetime.min`, and intervals to `!timedelta`\.\
    `~datetime.timedelta.max`/\ `~datetime.timedelta.min`, and back.
    Infinite timestamps with timezone load as UTC datetimes.

    Infinite intervals are only available from PostgreSQL 17: dumping
    `!timedelta.max`/\ `!min` to an older server raises `~psycopg.DataError`.

    Note that, after registration, the Python `!max` and `!min` values cannot
    be used to represent their own finite values anymore, as they are dumped as
    infinity. Finite values which are valid in PostgreSQL but out of the Python
    range, such as the date 12000-01-01, still raise `~psycopg.DataError`.

    :param context: The context where to register the adapters. If `!None`,
        register them globally.
    """
    adapters = context.adapters if context else postgres.adapters

    adapters.register_dumper(date, InfinityDateDumper)
    adapters.register_dumper(date, InfinityDateBinaryDumper)

    # Mirror `register_default_adapters` order: naive timestamp dumpers first,
    # then the aware ones, so the tzinfo-based upgrade keeps working.
    adapters.register_dumper(datetime, InfinityDatetimeNoTzDumper)
    adapters.register_dumper(datetime, InfinityDatetimeNoTzBinaryDumper)
    adapters.register_dumper(datetime, InfinityDatetimeDumper)
    adapters.register_dumper(datetime, InfinityDatetimeBinaryDumper)

    adapters.register_loader("date", InfinityDateLoader)
    adapters.register_loader("date", InfinityDateBinaryLoader)
    adapters.register_loader("timestamp", InfinityTimestampLoader)
    adapters.register_loader("timestamp", InfinityTimestampBinaryLoader)
    adapters.register_loader("timestamptz", InfinityTimestamptzLoader)
    adapters.register_loader("timestamptz", InfinityTimestamptzBinaryLoader)

    adapters.register_dumper(timedelta, InfinityTimedeltaDumper)
    adapters.register_dumper(timedelta, InfinityTimedeltaBinaryDumper)
    adapters.register_loader("interval", InfinityIntervalLoader)
    adapters.register_loader("interval", InfinityIntervalBinaryLoader)
