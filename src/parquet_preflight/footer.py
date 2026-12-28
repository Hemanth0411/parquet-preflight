"""Zero-dependency Parquet footer size reader.

Every valid Parquet file ends with 8 bytes:
  - bytes [-8:-4]: 4-byte little-endian unsigned int (footer metadata length)
  - bytes [-4:]  : ASCII magic bytes b"PAR1"
"""

from __future__ import annotations

import struct

PARQUET_MAGIC = b"PAR1"
TRAILER_SIZE = 8


def parse_footer_length(trailer: bytes, file_size_bytes: int) -> int | None:
    """Return footer length in bytes from an 8-byte Parquet trailer, or None if invalid."""
    if len(trailer) != TRAILER_SIZE:
        return None
    if trailer[4:8] != PARQUET_MAGIC:
        return None
    (footer_len,) = struct.unpack("<I", trailer[:4])
    if file_size_bytes < TRAILER_SIZE or footer_len > (file_size_bytes - TRAILER_SIZE):
        return None
    return footer_len


def read_local_footer_length(path: str, file_size_bytes: int) -> int | None:
    """Read the last 8 bytes of a local file and return Parquet footer length."""
    if file_size_bytes < TRAILER_SIZE:
        return None
    try:
        with open(path, "rb") as fh:
            fh.seek(-TRAILER_SIZE, 2)
            trailer = fh.read(TRAILER_SIZE)
    except OSError:
        return None
    return parse_footer_length(trailer, file_size_bytes)
