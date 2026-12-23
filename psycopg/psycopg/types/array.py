"""
Adapters for arrays
"""

# Copyright (C) 2020 The Psycopg Team

from __future__ import annotations

import re
import struct
from math import prod
from typing import Any, cast
from functools import cache
from collections.abc import Callable

from .. import errors as e
from .. import postgres, pq
from ..abc import AdaptContext, Buffer, Dumper, DumperKey, Loader, NoneType, Transformer
from .._oids import INVALID_OID, TEXT_ARRAY_OID, TEXT_OID
from ..adapt import Dumper as BaseDumper
from ..adapt import PyFormat, RecursiveDumper, RecursiveLoader
from .._struct import pack_len, unpack_len
from .._cmodule import _psycopg
from .._typeinfo import TypeInfo

_struct_head = struct.Struct("!III")  # ndims, hasnull, elem oid
_pack_head = cast(Callable[[int, int, int], bytes], _struct_head.pack)
_unpack_head = cast(
    Callable[[Buffer], "tuple[int, int, int]"], _struct_head.unpack_from
)
_struct_dim = struct.Struct("!II")  # dim, lower bound
_pack_dim = cast(Callable[[int, int], bytes], _struct_dim.pack)
_unpack_dim = cast(Callable[[Buffer, int], "tuple[int, int]"], _struct_dim.unpack_from)

PY_TEXT = PyFormat.TEXT
PQ_BINARY = pq.Format.BINARY

ARRAY_NULL = b"\xff\xff\xff\xff"


class BaseListDumper(RecursiveDumper):
    element_oid = INVALID_OID

    def __init__(self, cls: type, context: AdaptContext | None = None):
        if cls is NoneType:
            cls = list

        super().__init__(cls, context)
        self.sub_dumper: Dumper | None = None
        if self.element_oid and context:
            sdclass = context.adapters.get_dumper_by_oid(self.element_oid, self.format)
            self.sub_dumper = sdclass(NoneType, context)

    def _get_base_type_info(self, base_oid: int) -> TypeInfo:
        """
        Return info about the base type.

        Return text info as fallback.
        """
        if base_oid:
            if info := self._tx.adapters.types.get(base_oid):
                return info

        return self._tx.adapters.types["text"]


class _MixedItems(dict[type, Any]):
    """An item for each type found in a list, if they need different dumpers."""


class _MixedItemsDumper(BaseDumper):
    """Dump each item of a list using the dumper for its type."""

    def __init__(self, items: _MixedItems, tx: Transformer, format: PyFormat):
        super().__init__(_MixedItems, tx)
        self._dumpers = {t: tx.get_dumper(item, format) for t, item in items.items()}
        self.oid = next(iter(self._dumpers.values())).oid

    def get_key(self, obj: _MixedItems, format: PyFormat) -> DumperKey:
        keys = ((t, d.get_key(obj[t], format)) for t, d in self._dumpers.items())
        return (self.cls, *keys)

    def dump(self, obj: Any) -> Buffer | None:
        return self._dumpers[type(obj)].dump(obj)


def _get_element_dumper(item: Any, tx: Transformer, format: PyFormat) -> Dumper:
    """
    Return the dumper for the items of a list from the `_find_element()` result.
    """
    if type(item) is _MixedItems:
        return _MixedItemsDumper(item, tx, format)
    return tx.get_dumper(item, format)


def _find_element_py(L: list[Any], tx: Transformer, format: PyFormat) -> Any:
    """
    Find the first non-null element of a possibly nested list
    """
    # Flattening the list in Python is slow: only do it if it is nested.
    types = set(map(type, L))
    if any(issubclass(t, list) for t in types):
        items = list(_flatiter(L, set()))
        types = set(map(type, items))
    elif NoneType in types:
        items = [item for item in L if item is not None]
        types.discard(NoneType)
    else:
        items = L

    if not types:
        return None

    if len(types) == 1:
        t, v = types.pop(), items[-1]
    else:
        # More than one type in the list. It might be still good, as long
        # as they dump with the same oid (e.g. IPv4Network, IPv6Network).
        values = {type(item): item for item in items}
        dumpers = [tx.get_dumper(item, format) for item in values.values()]
        if len({d.oid for d in dumpers}) == 1:
            # The dumper of one type might not be able to dump the others
            # (e.g. IPv4Address and IPv4Interface in binary format).
            if len(set(map(type, dumpers))) > 1:
                mixed = _MixedItems(values)
                if int in mixed:
                    mixed[int] = _widest_int([i for i in items if type(i) is int])
                if len({tx.get_dumper(i, format).oid for i in mixed.values()}) == 1:
                    return mixed
            t, v = values.popitem()
        else:
            raise e.DataError(
                "cannot dump lists of mixed types;"
                f" got: {', '.join(sorted(t.__name__ for t in types))}"
            )

    # Checking for precise type. If the type is a subclass (e.g. Int4)
    # we assume the user knows what type they are passing.
    if t is not int:
        return v

    return _widest_int(items)


def _widest_int(items: list[int]) -> int:
    # If we got an int, let's see what is the biggest one in order to
    # choose the smallest OID and allow Postgres to do the right cast.
    imax: int = max(items)
    imin: int = min(items)
    if imin >= 0:
        return imax
    else:
        return max(imax, -imin - 1)


def _flatiter(L: list[Any], seen: set[int]) -> Any:
    if id(L) in seen:
        raise e.DataError("cannot dump a recursive list")

    seen.add(id(L))

    for item in L:
        if isinstance(item, list):
            yield from _flatiter(item, seen)
        elif item is not None:
            yield item

    # The same list can appear more than once, as long as not in itself.
    seen.discard(id(L))
    return None


class ListDumper(BaseListDumper):
    delimiter = b","

    def get_key(self, obj: list[Any], format: PyFormat) -> DumperKey:
        if self.oid:
            return self.cls

        if (item := _find_element(obj, self._tx, format)) is None:
            return self.cls

        sd = _get_element_dumper(item, self._tx, format)
        return (self.cls, sd.get_key(item, format))

    def upgrade(self, obj: list[Any], format: PyFormat) -> BaseListDumper:
        # If we have an oid we don't need to upgrade
        if self.oid:
            return self

        if (item := _find_element(obj, self._tx, format)) is None:
            # Empty lists can only be dumped as text if the type is unknown.
            return self

        sd = _get_element_dumper(item, self._tx, PyFormat.from_pq(self.format))
        dumper = type(self)(self.cls, self._tx)
        dumper.sub_dumper = sd

        # We consider an array of unknowns as unknown, so we can dump empty
        # lists or lists containing only None elements.
        if sd.oid != INVALID_OID:
            info = self._get_base_type_info(sd.oid)
            dumper.oid = info.array_oid or TEXT_ARRAY_OID
            dumper.delimiter = info.delimiter.encode()
        else:
            dumper.oid = INVALID_OID

        return dumper

    def dump(self, obj: list[Any]) -> Buffer | None:
        return _dump_text(obj, self.sub_dumper, self.delimiter, self._tx)


def _dump_text_py(
    obj: list[Any], sub_dumper: Dumper | None, delimiter: bytes, tx: Transformer
) -> Buffer:
    """
    Return the text representation of a list as Postgres array.

    Dump the items with `!sub_dumper` if specified, otherwise look up a
    dumper for each of them.
    """
    tokens: list[Buffer] = []
    needs_quotes = _get_needs_quotes_regexp(delimiter).search
    dump = sub_dumper.dump if sub_dumper else None
    _dump_text_rec(obj, tokens, needs_quotes, dump, delimiter, tx)
    return b"".join(tokens)


# Double quotes and backslashes embedded in element values will be
# backslash-escaped.
_re_esc = re.compile(rb'(["\\])')


def _dump_text_rec(
    obj: list[Any],
    tokens: list[Buffer],
    needs_quotes: Callable[[Buffer], object],
    dump: Callable[[Any], Buffer | None] | None,
    delimiter: bytes,
    tx: Transformer,
) -> None:
    """
    Append the tokens of the text representation of a list to *tokens*.
    """
    if not obj:
        tokens.append(b"{}")
        return

    tokens.append(b"{")
    for item in obj:
        if item is None:
            tokens.append(b"NULL")
        elif isinstance(item, list):
            _dump_text_rec(item, tokens, needs_quotes, dump, delimiter, tx)
        else:
            if dump:
                ad = dump(item)
            else:
                ad = tx.get_dumper(item, PY_TEXT).dump(item)

            if ad is None:
                tokens.append(b"NULL")
            else:
                if needs_quotes(ad):
                    ad = b'"' + _re_esc.sub(rb"\\\1", ad) + b'"'
                tokens.append(ad)

        tokens.append(delimiter)

    tokens[-1] = b"}"


@cache
def _get_needs_quotes_regexp(delimiter: bytes) -> re.Pattern[bytes]:
    """Return a regexp to recognise when a value needs quotes

    from https://www.postgresql.org/docs/current/arrays.html#ARRAYS-IO

    The array output routine will put double quotes around element values if
    they are empty strings, contain curly braces, delimiter characters,
    double quotes, backslashes, or white space, or match the word NULL.

    Also quote values containing Unicode white space: Postgres doesn't strip
    it from unquoted elements, but CockroachDB does (see
    https://github.com/cockroachdb/cockroach/issues/176211).
    """
    return re.compile(rb"""(?xi)
          ^$              # the empty string
        | ["{}%s\\\s]      # or a char to escape
        | ^null$          # or the word NULL
        | \xe1\x9a\x80    # or UTF-8 Unicode spaces stripped by CockroachDB:
        | \xe2\x80[\x80-\x8a\xa8\xa9\xaf]   # U+1680, U+2000-U+200A,
        | \xe2\x81\x9f    # U+2028, U+2029, U+202F, U+205F, U+3000
        | \xe3\x80\x80
        """ % delimiter)


class ListBinaryDumper(BaseListDumper):
    format = pq.Format.BINARY

    def get_key(self, obj: list[Any], format: PyFormat) -> DumperKey:
        if self.oid:
            return self.cls

        if (item := _find_element(obj, self._tx, format)) is None:
            return (self.cls,)

        sd = _get_element_dumper(item, self._tx, format)
        return (self.cls, sd.get_key(item, format))

    def upgrade(self, obj: list[Any], format: PyFormat) -> BaseListDumper:
        # If we have an oid we don't need to upgrade
        if self.oid:
            return self

        if (item := _find_element(obj, self._tx, format)) is None:
            return ListDumper(self.cls, self._tx)

        sd = _get_element_dumper(item, self._tx, format.from_pq(self.format))
        dumper = type(self)(self.cls, self._tx)
        dumper.sub_dumper = sd
        info = self._get_base_type_info(sd.oid)
        dumper.oid = info.array_oid or TEXT_ARRAY_OID

        return dumper

    def dump(self, obj: list[Any]) -> Buffer | None:
        return _dump_binary(obj, self.cls, self.sub_dumper)


def _dump_binary_py(
    obj: list[Any], cls: type[list[Any]], sub_dumper: Dumper | None
) -> Buffer:
    """
    Return the binary representation of a list as Postgres array.

    Nested lists are recognised as instances of `!cls`. The `!sub_dumper` can
    be omitted only if the list contains no item to dump.
    """
    # Postgres won't take unknown for element oid: fall back on text
    sub_oid = sub_dumper and sub_dumper.oid or TEXT_OID

    if not obj:
        return _pack_head(0, 0, sub_oid)

    data: list[Buffer] = [b"", b""]  # placeholders to avoid a resize
    dims: list[int] = []
    _calc_dims(obj, cls, dims)
    hasnull = _dump_binary_rec(obj, cls, sub_dumper, 0, dims, data)

    if not dims[-1]:
        return _pack_head(0, 0, sub_oid)

    data[0] = _pack_head(len(dims), hasnull, sub_oid)
    data[1] = b"".join(_pack_dim(dim, 1) for dim in dims)
    return b"".join(data)


def _calc_dims(L: list[Any], cls: type[list[Any]], dims: list[int]) -> None:
    if isinstance(L, cls):
        dims.append(len(L))
        if L:
            _calc_dims(L[0], cls, dims)


def _dump_binary_rec(
    L: list[Any],
    cls: type[list[Any]],
    sub_dumper: Dumper | None,
    dim: int,
    dims: list[int],
    data: list[Buffer],
) -> int:
    """
    Append the dumped items of a list to *data*.

    Return 1 if any item is null, else 0.
    """
    if len(L) != dims[dim]:
        raise e.DataError("nested lists have inconsistent lengths")

    hasnull = 0
    if dim == len(dims) - 1:
        for item in L:
            if item is not None:
                # A nested list here means inconsistent depths, but checking
                # every item is expensive: don't bother, the element dumper
                # will fail on it. The C implementation does check.
                # if isinstance(item, cls):
                #     raise e.DataError("nested lists have inconsistent depths")
                # If we get here, the sub_dumper must have been set
                item = sub_dumper.dump(item)  # type: ignore[union-attr]
            if item is not None:
                data.append(pack_len(len(item)))
                data.append(item)
            else:
                hasnull = 1
                data.append(ARRAY_NULL)
    else:
        for item in L:
            if not isinstance(item, cls):
                raise e.DataError("nested lists have inconsistent depths")
            hasnull |= _dump_binary_rec(item, cls, sub_dumper, dim + 1, dims, data)

    return hasnull


class ArrayLoader(RecursiveLoader):
    delimiter = b","
    base_oid: int

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        # Create the element loader now: the connection might be closed
        # by the time data is loaded (#1428).
        self._loader = self._tx.get_loader(self.base_oid, self.format)

    def load(self, data: Buffer) -> list[Any]:
        return _load_text(data, self._loader, self.delimiter)


class ArrayBinaryLoader(RecursiveLoader):
    format = pq.Format.BINARY

    def __init__(self, oid: int, context: AdaptContext | None = None):
        super().__init__(oid, context)
        # The element oid is in the data, but if the array type is known,
        # create the element loader now, while the connection is still open.
        if (info := self._tx.adapters.types.get(oid)) and info.array_oid == oid:
            self._tx.get_loader(info.oid, self.format)

    def load(self, data: Buffer) -> list[Any]:
        return _load_binary(data, self._tx)


def register_array(info: TypeInfo, context: AdaptContext | None = None) -> None:
    if not info.array_oid:
        raise ValueError(f"the type info {info} doesn't describe an array")

    adapters = context.adapters if context else postgres.adapters

    loader = _make_loader(info.name, info.oid, info.delimiter)
    adapters.register_loader(info.array_oid, loader)

    # No need to make a new loader because the binary datum has all the info.
    loader = getattr(_psycopg, "ArrayBinaryLoader", ArrayBinaryLoader)
    adapters.register_loader(info.array_oid, loader)

    dumper = _make_dumper(info.name, info.oid, info.array_oid, info.delimiter)
    adapters.register_dumper(None, dumper)

    dumper = _make_binary_dumper(info.name, info.oid, info.array_oid)
    adapters.register_dumper(None, dumper)


# Cache all dynamically-generated types to avoid leaks in case the types
# cannot be GC'd.


@cache
def _make_loader(name: str, oid: int, delimiter: str) -> type[Loader]:
    # Note: caching this function is really needed because, if the C extension
    # is available, the resulting type cannot be GC'd, so calling
    # register_array() in a loop results in a leak. See #647.
    base = getattr(_psycopg, "ArrayLoader", ArrayLoader)
    attribs = {"base_oid": oid, "delimiter": delimiter.encode()}
    return type(f"{name.title()}{base.__name__}", (base,), attribs)


@cache
def _make_dumper(
    name: str, oid: int, array_oid: int, delimiter: str
) -> type[BaseListDumper]:
    attribs = {"oid": array_oid, "element_oid": oid, "delimiter": delimiter.encode()}
    return type(f"{name.title()}ListDumper", (ListDumper,), attribs)


@cache
def _make_binary_dumper(name: str, oid: int, array_oid: int) -> type[BaseListDumper]:
    attribs = {"oid": array_oid, "element_oid": oid}
    return type(f"{name.title()}ListBinaryDumper", (ListBinaryDumper,), attribs)


def register_default_adapters(context: AdaptContext) -> None:
    # The text dumper is more flexible as it can handle lists of mixed type,
    # so register it later.
    context.adapters.register_dumper(list, ListBinaryDumper)
    context.adapters.register_dumper(list, ListDumper)


def register_all_arrays(context: AdaptContext) -> None:
    """
    Associate the array oid of all the types in Loader.globals.

    This function is designed to be called once at import time, after having
    registered all the base loaders.
    """
    for t in context.adapters.types:
        if t.array_oid:
            t.register(context)


def _load_text(
    data: Buffer,
    loader: Loader,
    delimiter: bytes = b",",
    __re_unescape: re.Pattern[bytes] = re.compile(rb"\\(.)"),
) -> list[Any]:
    rv = None
    stack: list[Any] = []
    a: list[Any] = []
    rv = a
    load = loader.load

    # Remove the dimensions information prefix (``[...]=``)
    if data and data[0] == b"["[0]:
        if isinstance(data, memoryview):
            data = bytes(data)

        if (idx := data.find(b"=")) == -1:
            raise e.DataError("malformed array: no '=' after dimension information")
        data = data[idx + 1 :]

    re_parse = _get_array_parse_regexp(delimiter)
    for m in re_parse.finditer(data):
        if (t := m.group(1)) == b"{":
            if stack:
                stack[-1].append(a)
            stack.append(a)
            a = []

        elif t == b"}":
            if not stack:
                raise e.DataError("malformed array: unexpected '}'")
            rv = stack.pop()

        else:
            if not stack:
                wat = t[:10].decode("utf8", "replace") + "..." if len(t) > 10 else ""
                raise e.DataError(f"malformed array: unexpected '{wat}'")
            if t == b"NULL":
                v = None
            else:
                if t.startswith(b'"'):
                    t = __re_unescape.sub(rb"\1", t[1:-1])
                v = load(t)

            stack[-1].append(v)

    assert rv is not None
    return rv


@cache
def _get_array_parse_regexp(delimiter: bytes) -> re.Pattern[bytes]:
    """
    Return a regexp to tokenize an array representation into item and brackets
    """
    return re.compile(rb"""(?xi)
        (     [{}]                        # open or closed bracket
            | " (?: [^"\\] | \\. )* "     # or a quoted string
            | [^"{}%s\\]+                 # or an unquoted non-empty string
        ) ,?
        """ % delimiter)


def _load_binary(data: Buffer, tx: Transformer) -> list[Any]:
    try:
        ndims, hasnull, oid = _unpack_head(data)
    except struct.error:
        raise e.DataError("malformed array: truncated header") from None
    load = tx.get_loader(oid, PQ_BINARY).load

    if not ndims:
        return []

    p = 12 + 8 * ndims
    if len(data) < p:
        raise e.DataError("malformed array: truncated dimensions")
    dims = [_unpack_dim(data, i)[0] for i in range(12, p, 8)]
    if not (nelems := prod(dims)):
        return []

    # Every item takes at least the 4 bytes of its length: don't allocate
    # the list for more items than the data can contain.
    if nelems > (len(data) - p) // 4:
        raise e.DataError("malformed array: more items than data")

    out: list[Any] = [None] * nelems
    for i in range(nelems):
        try:
            size = unpack_len(data, p)[0]
        except struct.error:
            raise e.DataError("malformed array: truncated item length") from None
        p += 4
        if size == -1:
            continue
        if size < 0 or p + size > len(data):
            raise e.DataError("malformed array: item length exceeding data")
        out[i] = load(data[p : p + size])
        p += size

    # fon ndims > 1 we have to aggregate the array into sub-arrays
    for dim in dims[-1:0:-1]:
        out = [out[i : i + dim] for i in range(0, len(out), dim)]

    return out


_find_element: Callable[[list[Any], Transformer, PyFormat], Any]
_dump_text: Callable[[list[Any], "Dumper | None", bytes, Transformer], Buffer]
_dump_binary: Callable[[list[Any], "type[list[Any]]", "Dumper | None"], Buffer]

# Override functions with fast versions if available
if _psycopg:
    _find_element = _psycopg.array_find_element
    _dump_text = _psycopg.array_dump_text
    _dump_binary = _psycopg.array_dump_binary
else:
    _find_element = _find_element_py
    _dump_text = _dump_text_py
    _dump_binary = _dump_binary_py
