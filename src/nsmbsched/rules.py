"""Pure rules: refusals, canonical JSON, write-scope paths and the host admission guard."""
import ctypes
import hashlib
import json
import shutil
import sys

SCHEMA = "1.0"  # message and artifact schema; incompatible majors are refused
GIB = 1024**3
DISK_RESERVE = 10 * GIB
SCRATCH_CEILING = 64 * 1024**2
RAM_FLOOR = 3 * GIB
MAX_ARTIFACT = 1024**2


class Rejected(Exception):
    """A structured refusal. `reason` is a stable identifier, safe to store and compare."""

    def __init__(self, reason):
        super().__init__(reason)
        self.reason = reason


def canonical(value):
    text = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False)
    return text.encode("ascii")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def compatible(schema):
    return isinstance(schema, str) and schema.split(".")[0] == SCHEMA.split(".")[0]


def normalize_scope(path):
    """Canonical form of a repository-relative path. Lexical only: links are not resolved.

    Anything Windows could read as an alias of another path is refused.
    """
    if not isinstance(path, str):
        raise ValueError(f"unsafe write scope: {path!r}")
    parts = path.replace("\\", "/").split("/")
    for part in parts:
        if (
            part in ("", ".", "..")
            or part != part.rstrip(". ")
            or not (part.isascii() and part.isprintable())
            or any(char in part for char in ':*?<>|"~')
        ):
            raise ValueError(f"unsafe write scope: {path!r}")
    return "/".join(parts).lower()


def overlaps(a, b):
    return a == b or a.startswith(b + "/") or b.startswith(a + "/")


class _MemoryStatus(ctypes.Structure):
    _fields_ = [("length", ctypes.c_ulong), ("load", ctypes.c_ulong)] + [
        (name, ctypes.c_ulonglong)
        for name in ("total", "available", "page_total", "page_free", "virtual_total", "virtual_free", "extended")
    ]


def host_resources(root):
    """(free disk bytes, available RAM bytes), or None when either is unknown."""
    if sys.platform != "win32":
        return None
    status = _MemoryStatus(length=ctypes.sizeof(_MemoryStatus))
    if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return None
    try:
        return shutil.disk_usage(root).free, status.available
    except OSError:
        return None


def host_allows(sample):
    """Unknown is a refusal. The disk must keep its reserve after a full scratch allocation."""
    if sample is None:
        return False
    disk_free, ram_available = sample
    return disk_free - SCRATCH_CEILING >= DISK_RESERVE and ram_available >= RAM_FLOOR
