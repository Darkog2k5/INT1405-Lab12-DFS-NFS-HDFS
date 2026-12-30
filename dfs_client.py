"""DFS Client implementing NFS Caching (TTL + Close-to-Open) and HDFS Failover."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Dict, List, Optional

from datanode import ChunkNotFoundError, DataNodeOfflineError
from dfs_core import ChunkMetadata, FileHandle, sha256_bytes, split_into_chunks
from metadata_server import MetadataServer


class UnrecoverableChunkError(RuntimeError):
    """Raised when all replica DataNodes for a chunk are offline or corrupted."""


@dataclass
class CacheEntry:
    handle: FileHandle
    data: bytes
    version: int
    mtime: float
    cached_at: float


class DFSClient:
    """
    Client for the hybrid NFS/HDFS simulator:
    - Uses stateless File Handles for all metadata requests.
    - Maintains a local cache with TTL and Close-to-Open consistency.
    - Writes files in fixed-size chunks with 2x replication & SHA-256 checksums.
    - Automatically fails over to replica DataNodes when a DataNode crashes.
    """

    def __init__(
        self,
        client_id: str,
        metadata_server: MetadataServer,
        cache_ttl: float = 2.0,
        chunk_size: int = 64,
        verbose: bool = True,
    ) -> None:
        self.client_id = client_id
        self.metadata_server = metadata_server
        self.cache_ttl = cache_ttl
        self.chunk_size = chunk_size
        self.verbose = verbose
        self._cache: Dict[FileHandle, CacheEntry] = {}
        self._write_buffers: Dict[str, bytes] = {}
        self.stats: Dict[str, int] = {
            "cache_hits": 0,
            "cache_revalidated": 0,
            "cache_misses": 0,
            "failovers": 0,
        }

    def _log(self, message: str) -> None:
        if self.verbose:
            print(f"[{self.client_id}] {message}")

    def write_buffer(self, path: str, data: bytes) -> None:
        """Buffer file writes locally (not visible to other clients until close)."""
        self._write_buffers[path] = data
        self._log(
            f"WRITE (buffered locally) path={path} bytes={len(data)} "
            f"(pending Close-to-Open flush)"
        )

    def close_write(self, path: str) -> FileHandle:
        """
        Close-to-Open flush: split buffered data into chunks, replicate 2x across
        DataNodes, commit metadata to MetadataServer, and update local cache.
        """
        if path not in self._write_buffers:
            raise ValueError(f"No pending write buffer for {path}")

        data = self._write_buffers.pop(path)
        raw_chunks = split_into_chunks(data, self.chunk_size)
        placements = self.metadata_server.allocate_chunk_targets(len(raw_chunks))

        handle = self.metadata_server.allocate_handle(path)
        next_version = 1
        try:
            next_version = self.metadata_server.getattr(handle).version + 1
        except Exception:
            pass

        chunk_metas: List[ChunkMetadata] = []
        for idx, (chunk_bytes, targets) in enumerate(zip(raw_chunks, placements)):
            chunk_id = f"chk_{handle.inode}_v{next_version}_{idx:02d}"
            digest = sha256_bytes(chunk_bytes)
            for node_id in targets:
                dn = self.metadata_server.get_datanode(node_id)
                dn.put_chunk(chunk_id, chunk_bytes)
            chunk_metas.append(
                ChunkMetadata(
                    chunk_id=chunk_id,
                    index=idx,
                    size=len(chunk_bytes),
                    sha256=digest,
                    locations=targets,
                )
            )
            self._log(
                f"  -> Chunk {chunk_id} ({len(chunk_bytes)}B, sha256={digest[:12]}...) "
                f"replicated 2x to {targets}"
            )

        file_digest = sha256_bytes(data)
        handle, meta = self.metadata_server.commit_file(
            path=path,
            size=len(data),
            file_sha256=file_digest,
            chunks=chunk_metas,
        )
        self._cache[handle] = CacheEntry(
            handle=handle,
            data=data,
            version=meta.version,
            mtime=meta.mtime,
            cached_at=time.time(),
        )
        self._log(
            f"CLOSE & COMMIT path={path} handle={handle} version={meta.version} "
            f"chunks={len(chunk_metas)} file_sha256={file_digest[:12]}..."
        )
        return handle

    def write_file(self, path: str, data: bytes) -> FileHandle:
        """Convenience method: buffer write and immediately flush via close_write."""
        self.write_buffer(path, data)
        return self.close_write(path)

    def read_file(
        self,
        path: str,
        reopen: bool = False,
        bypass_cache: bool = False,
    ) -> bytes:
        """
        Read a file by path:
        - Resolves stateless FileHandle via LOOKUP.
        - If cached and within TTL (and not `reopen` / `bypass_cache`): CACHE HIT.
        - If TTL expired or `reopen=True` (Close-to-Open): calls GETATTR(handle) to
          compare `(version, mtime)`; revalidates if unchanged, or fetches fresh chunks.
        """
        handle = self.metadata_server.lookup(path)
        self._log(f"LOOKUP path={path} -> stateless handle={handle}")
        return self.read_by_handle(handle, reopen=reopen, bypass_cache=bypass_cache)

    def read_by_handle(
        self,
        handle: FileHandle,
        reopen: bool = False,
        bypass_cache: bool = False,
    ) -> bytes:
        now = time.time()
        entry: Optional[CacheEntry] = self._cache.get(handle)

        if entry is not None and not bypass_cache:
            age = now - entry.cached_at
            if not reopen and age < self.cache_ttl:
                self.stats["cache_hits"] += 1
                self._log(
                    f"CACHE HIT handle={handle} (age={age:.2f}s < TTL={self.cache_ttl:.2f}s, "
                    f"v{entry.version}) -> served locally without DataNode fetch"
                )
                return entry.data

            reason = "Close-to-Open reopen" if reopen else f"TTL expired ({age:.2f}s >= {self.cache_ttl:.2f}s)"
            self._log(f"REVALIDATE handle={handle} reason=({reason}) -> calling GETATTR")
            server_meta = self.metadata_server.getattr(handle)
            if server_meta.version == entry.version and server_meta.mtime == entry.mtime:
                self.stats["cache_revalidated"] += 1
                entry.cached_at = now
                self._log(
                    f"CACHE VALID (Not Modified: v{server_meta.version}) -> refreshed TTL, "
                    f"no DataNode download needed"
                )
                return entry.data

            self._log(
                f"CACHE STALE (local v{entry.version} != server v{server_meta.version}) "
                f"-> fetching updated chunks"
            )

        self.stats["cache_misses"] += 1
        meta = self.metadata_server.getattr(handle)
        data = self._fetch_all_chunks(meta.chunks, expected_file_sha256=meta.sha256)
        self._cache[handle] = CacheEntry(
            handle=handle,
            data=data,
            version=meta.version,
            mtime=meta.mtime,
            cached_at=time.time(),
        )
        return data

    def _fetch_all_chunks(
        self,
        chunks: List[ChunkMetadata],
        expected_file_sha256: str,
    ) -> bytes:
        parts: List[bytes] = []
        for chunk in sorted(chunks, key=lambda c: c.index):
            chunk_data = self._fetch_chunk_with_failover(chunk)
            parts.append(chunk_data)

        assembled = b"".join(parts)
        actual_sha = sha256_bytes(assembled)
        if actual_sha != expected_file_sha256:
            raise UnrecoverableChunkError(
                f"Assembled file SHA-256 mismatch: expected {expected_file_sha256}, got {actual_sha}"
            )
        self._log(
            f"INTEGRITY OK: reassembled {len(chunks)} chunks ({len(assembled)}B), "
            f"file_sha256={actual_sha[:12]}... matches 100%"
        )
        return assembled

    def _fetch_chunk_with_failover(self, chunk: ChunkMetadata) -> bytes:
        errors: List[str] = []
        for attempt_idx, node_id in enumerate(chunk.locations):
            dn = self.metadata_server.get_datanode(node_id)
            try:
                raw = dn.get_chunk(chunk.chunk_id)
                digest = sha256_bytes(raw)
                if digest != chunk.sha256:
                    raise ValueError(
                        f"Checksum mismatch on {node_id}: expected {chunk.sha256[:12]}, got {digest[:12]}"
                    )
                if attempt_idx > 0:
                    self.stats["failovers"] += 1
                    self._log(
                        f"  -> FAILOVER SUCCESS: read {chunk.chunk_id} from replica {node_id} "
                        f"(sha256={digest[:12]}... OK)"
                    )
                else:
                    self._log(
                        f"  -> Read {chunk.chunk_id} from primary {node_id} "
                        f"(sha256={digest[:12]}... OK)"
                    )
                return raw
            except (DataNodeOfflineError, ChunkNotFoundError, ValueError) as exc:
                errors.append(f"{node_id}: {exc}")
                self._log(f"  -> WARN: {node_id} failed for {chunk.chunk_id} ({exc}); trying next replica...")

        raise UnrecoverableChunkError(
            f"All replicas failed for {chunk.chunk_id}: {'; '.join(errors)}"
        )
