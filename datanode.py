"""Simulated HDFS DataNode storing replicated file chunks."""

from __future__ import annotations

from typing import Dict, List


class DataNodeOfflineError(RuntimeError):
    """Raised when a client attempts to access a crashed/offline DataNode."""


class ChunkNotFoundError(KeyError):
    """Raised when a requested chunk does not exist on a DataNode."""


class DataNode:
    """Independent storage node that holds chunk replicas and supports crash simulation."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.is_alive = True
        self._chunks: Dict[str, bytes] = {}

    def _ensure_alive(self) -> None:
        if not self.is_alive:
            raise DataNodeOfflineError(f"{self.node_id} is OFFLINE (crashed)")

    def put_chunk(self, chunk_id: str, data: bytes) -> None:
        """Store a chunk on this DataNode."""
        self._ensure_alive()
        self._chunks[chunk_id] = bytes(data)

    def get_chunk(self, chunk_id: str) -> bytes:
        """Retrieve a chunk from this DataNode."""
        self._ensure_alive()
        if chunk_id not in self._chunks:
            raise ChunkNotFoundError(f"Chunk {chunk_id} not found on {self.node_id}")
        return self._chunks[chunk_id]

    def has_chunk(self, chunk_id: str) -> bool:
        return self.is_alive and chunk_id in self._chunks

    def list_chunks(self) -> List[str]:
        return sorted(self._chunks.keys())

    def crash(self) -> None:
        """Simulate an unexpected DataNode crash."""
        self.is_alive = False

    def recover(self) -> None:
        """Bring the DataNode back online."""
        self.is_alive = True

    def __repr__(self) -> str:
        status = "ONLINE" if self.is_alive else "OFFLINE"
        return f"DataNode({self.node_id}, status={status}, chunks={len(self._chunks)})"
