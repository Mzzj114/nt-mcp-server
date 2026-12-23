"""Decode WPILib packed structs using the publisher's schema (struct.adoc)."""

import math
import re
import struct
from collections.abc import Callable
from functools import lru_cache

_FORMATS = {
    "bool": "?", "char": "c", "float": "f", "float32": "f",
    "double": "d", "float64": "d",
    "int8": "b", "int16": "h", "int32": "i", "int64": "q",
    "uint8": "B", "uint16": "H", "uint32": "I", "uint64": "Q",
}
_FIELD = re.compile(
    r"(?:(?:enum\s*)?\{[^{}]*\}\s*)?(\w+)\s+(\w+)"
    r"(?:\s*\[\s*(\d+)\s*\]|\s*:\s*(\d+))?"
)


@lru_cache(maxsize=128)
def _fields(text: str):
    fields = {}
    for decl in text.split(";"):
        if not decl.strip():
            continue
        match = _FIELD.fullmatch(decl.strip())
        if not match:
            raise ValueError
        kind, name, count, bits = match.groups()
        if name in fields or count and int(count) == 0:
            raise ValueError
        fields[name] = (kind, int(count) if count else None, int(bits) if bits else None)
    if not fields:
        raise ValueError
    return fields


def decode(type_str: str, data: bytes, schema: Callable[[str], str | None]) -> dict | list:
    """Resolve schemas afresh per value, including after a late announcement."""
    def marker(reason):
        return {"type_str": type_str, "byte_length": len(data), "reason": reason}

    if not type_str.startswith("struct:"):
        return marker("unsupported_type")
    layouts = {}

    def resolve(name, stack=()):
        if name in stack or len(stack) >= 32:
            raise ValueError
        if name in layouts:
            return
        text = schema(name)
        if text is None:
            raise KeyError(name)
        if len(text) > 65536:
            raise ValueError
        fields = _fields(text)
        for kind, _, bits in fields.values():
            fmt = _FORMATS.get(kind)
            if bits is not None:
                if not fmt or fmt in "cfd":
                    raise ValueError
                width = 1 if fmt == "?" else 8 * struct.calcsize(fmt)
                if not 1 <= bits <= width:
                    raise ValueError
            elif not fmt:
                resolve(kind, (*stack, name))
        layouts[name] = fields

    root = type_str[7:].removesuffix("[]")
    try:
        resolve(root)
    except KeyError:
        return marker("missing_schema")
    except ValueError:
        return marker("invalid_schema")

    offset = 0

    def read(kind):
        nonlocal offset
        fmt = _FORMATS.get(kind)
        if fmt:
            value, = struct.unpack_from("<" + fmt, data, offset)
            offset += struct.calcsize(fmt)
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError
            return value

        result = {}
        storage = used = word = 0
        for name, (field, count, bits) in layouts[kind].items():
            if bits:
                # Boolean flags may share the preceding integer's storage.
                size = struct.calcsize(_FORMATS[field])
                if (field != "bool" and size != storage) or used + bits > storage * 8:
                    storage, used = size, 0
                    word = int.from_bytes(data[offset:offset + size], "little")
                    offset += size
                value = (word >> used) & ((1 << bits) - 1)
                if field.startswith("int") and value >= 1 << (bits - 1):
                    value -= 1 << bits
                result[name] = bool(value) if field == "bool" else value
                used += bits
                continue
            storage = used = 0
            if field == "char":
                end = offset + (count or 1)
                result[name] = data[offset:end].rstrip(b"\0").decode()
                offset = end
            elif count:
                if count > len(data) - offset:
                    raise ValueError
                result[name] = [read(field) for _ in range(count)]
            else:
                result[name] = read(field)
        return result

    try:
        if type_str.endswith("[]"):
            values = []
            while offset < len(data):
                values.append(read(root))
        else:
            values = read(root)
        return values if offset == len(data) else marker("invalid_payload")
    except (struct.error, ValueError, OverflowError):
        return marker("invalid_payload")
