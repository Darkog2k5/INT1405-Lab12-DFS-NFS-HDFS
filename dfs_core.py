"""Core data models and helper utilities for the Distributed File System simulator."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import List


@dataclass(frozen=True)
class FileHandle:
    """Stateless NFS-style File Handle formatted as `volume_id:inode:generation`."""

    volume_id: str
    inode: int
    generation: int

    def __str__(self) -> str:
        return f"{self.volume_id}:{self.inode}:{self.generation}"

    @classmethod
    def parse(cls, raw: str) -> "FileHandle":
        parts = raw.split(":")
        if len(parts) != 3:
            raise ValueError(f"Invalid FileHandle format: {raw!r}")
        return cls(volume_id=parts[0], inode=int(parts[1]), generation=int(parts[2]))


@dataclass
class ChunkMetadata:
    """Metadata for a single fixed-size chunk stored across DataNodes."""

    chunk_id: str
    index: int
    size: int
    sha256: str
    locations: List[str] = field(default_factory=list)


@dataclass
class FileMetadata:
    """Metadata maintained by the Metadata/NameNode server for a file."""

    path: str
    handle: FileHandle
    version: int
    mtime: float
    size: int
    sha256: str
    chunks: List[ChunkMetadata] = field(default_factory=list)


def sha256_bytes(data: bytes) -> str:
    """Return the hex-encoded SHA-256 digest of `data`."""
    return hashlib.sha256(data).hexdigest()


def split_into_chunks(data: bytes, chunk_size: int) -> List[bytes]:
    """Split raw bytes into fixed-size chunks (at least one chunk even for empty data)."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be a positive integer")
    if not data:
        return [b""]
    return [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
