"""Stateless NFS Metadata Server + HDFS NameNode simulator."""

from __future__ import annotations

import time
from typing import Dict, List, Optional, Tuple

from datanode import DataNode
from dfs_core import ChunkMetadata, FileHandle, FileMetadata


class StaleFileHandleError(RuntimeError):
    """Raised when a client presents an unknown or outdated FileHandle."""


class InsufficientDataNodesError(RuntimeError):
    """Raised when fewer alive DataNodes exist than the required replication factor."""


class MetadataServer:
    """
    Combines:
    - NFS Stateless Metadata Server: issues `volume_id:inode:generation` File Handles
      and serves `lookup`/`getattr` without storing any client session state.
    - HDFS NameNode: manages chunk-to-DataNode placement with 2x replication.
    """

    def __init__(
        self,
        volume_id: str = "vol01",
        replication_factor: int = 2,
    ) -> None:
        self.volume_id = volume_id
        self.replication_factor = replication_factor
        self._next_inode = 1001
        self._path_to_handle: Dict[str, FileHandle] = {}
        self._handle_to_meta: Dict[FileHandle, FileMetadata] = {}
        self._path_generations: Dict[str, int] = {}
        self._datanodes: Dict[str, DataNode] = {}
        self._rr_cursor = 0

    def register_datanode(self, datanode: DataNode) -> None:
        self._datanodes[datanode.node_id] = datanode

    def get_datanode(self, node_id: str) -> DataNode:
        return self._datanodes[node_id]

    def get_alive_datanodes(self) -> List[DataNode]:
        return [dn for dn in self._datanodes.values() if dn.is_alive]

    def allocate_handle(self, path: str) -> FileHandle:
        """Return existing FileHandle for `path` or allocate a new stateless handle."""
        if path in self._path_to_handle:
            return self._path_to_handle[path]

        generation = self._path_generations.get(path, 0) + 1
        self._path_generations[path] = generation
        handle = FileHandle(
            volume_id=self.volume_id,
            inode=self._next_inode,
            generation=generation,
        )
        self._next_inode += 1
        self._path_to_handle[path] = handle
        return handle

    def lookup(self, path: str) -> FileHandle:
        """NFS LOOKUP: resolve a file path to its stateless FileHandle."""
        if path not in self._path_to_handle:
            raise FileNotFoundError(f"Path not found on MetadataServer: {path}")
        return self._path_to_handle[path]

    def getattr(self, handle: FileHandle) -> FileMetadata:
        """NFS GETATTR: stateless metadata lookup using only the FileHandle."""
        if handle not in self._handle_to_meta:
            raise StaleFileHandleError(f"Stale or unknown FileHandle: {handle}")
        return self._handle_to_meta[handle]

    def allocate_chunk_targets(self, num_chunks: int) -> List[List[str]]:
        """
        HDFS NameNode block placement: assign `replication_factor` distinct alive
        DataNodes for each chunk using round-robin striping.
        """
        alive = self.get_alive_datanodes()
        if len(alive) < self.replication_factor:
            raise InsufficientDataNodesError(
                f"Need at least {self.replication_factor} alive DataNodes, "
                f"but only {len(alive)} available."
            )

        placements: List[List[str]] = []
        n = len(alive)
        for _ in range(num_chunks):
            chosen = [
                alive[(self._rr_cursor + offset) % n].node_id
                for offset in range(self.replication_factor)
            ]
            self._rr_cursor = (self._rr_cursor + 1) % n
            placements.append(chosen)
        return placements

    def commit_file(
        self,
        path: str,
        size: int,
        file_sha256: str,
        chunks: List[ChunkMetadata],
        mtime: Optional[float] = None,
    ) -> Tuple[FileHandle, FileMetadata]:
        """Commit new or updated file metadata (called on client close)."""
        handle = self.allocate_handle(path)
        prev = self._handle_to_meta.get(handle)
        version = 1 if prev is None else prev.version + 1
        now = time.time() if mtime is None else mtime

        meta = FileMetadata(
            path=path,
            handle=handle,
            version=version,
            mtime=now,
            size=size,
            sha256=file_sha256,
            chunks=chunks,
        )
        self._handle_to_meta[handle] = meta
        return handle, meta

    def delete_file(self, path: str) -> None:
        """Delete a file and invalidate its current FileHandle."""
        handle = self._path_to_handle.pop(path, None)
        if handle is not None:
            self._handle_to_meta.pop(handle, None)

    def get_block_locations(self, handle: FileHandle) -> List[ChunkMetadata]:
        """HDFS NameNode: return chunk metadata and DataNode replica locations."""
        return self.getattr(handle).chunks
