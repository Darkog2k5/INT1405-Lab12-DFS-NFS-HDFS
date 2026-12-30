"""Unit tests for the Hybrid NFS / HDFS Distributed File System Simulator."""

from __future__ import annotations

import time
import unittest

from datanode import DataNode
from dfs_client import DFSClient, UnrecoverableChunkError
from dfs_core import FileHandle, sha256_bytes
from metadata_server import MetadataServer, StaleFileHandleError


class TestHybridDFS(unittest.TestCase):
    def setUp(self) -> None:
        self.server = MetadataServer(volume_id="vol01", replication_factor=2)
        self.dn1 = DataNode("DataNode_1")
        self.dn2 = DataNode("DataNode_2")
        self.dn3 = DataNode("DataNode_3")
        for dn in (self.dn1, self.dn2, self.dn3):
            self.server.register_datanode(dn)

    def test_stateless_file_handle_format_and_delete(self) -> None:
        client = DFSClient("C1", self.server, verbose=False)
        handle = client.write_file("/docs/a.txt", b"hello")
        raw = str(handle)
        parsed = FileHandle.parse(raw)
        self.assertEqual(parsed, handle)
        self.assertEqual(handle.volume_id, "vol01")
        self.assertEqual(handle.generation, 1)

        self.server.delete_file("/docs/a.txt")
        with self.assertRaises(StaleFileHandleError):
            self.server.getattr(handle)

        # Recreating the same path increments generation
        new_handle = client.write_file("/docs/a.txt", b"hello again")
        self.assertEqual(new_handle.generation, 2)

    def test_nfs_cache_hit_and_ttl_revalidation(self) -> None:
        client = DFSClient("C1", self.server, cache_ttl=0.3, verbose=False)
        client.write_file("/docs/cache.txt", b"cached-content")

        # Within TTL -> cache hit
        self.assertEqual(client.read_file("/docs/cache.txt"), b"cached-content")
        self.assertEqual(client.stats["cache_hits"], 1)

        # After TTL expires, file unchanged -> revalidated without miss
        time.sleep(0.35)
        self.assertEqual(client.read_file("/docs/cache.txt"), b"cached-content")
        self.assertEqual(client.stats["cache_revalidated"], 1)
        self.assertEqual(client.stats["cache_misses"], 0)

    def test_close_to_open_consistency(self) -> None:
        c1 = DFSClient("C1", self.server, cache_ttl=5.0, verbose=False)
        c2 = DFSClient("C2", self.server, cache_ttl=5.0, verbose=False)

        c1.write_file("/shared/config.ini", b"mode=v1")
        self.assertEqual(c2.read_file("/shared/config.ini"), b"mode=v1")

        # C1 buffers a write but has NOT closed yet -> C2 still sees v1 on reopen
        c1.write_buffer("/shared/config.ini", b"mode=v2")
        self.assertEqual(c2.read_file("/shared/config.ini", reopen=True), b"mode=v1")

        # C1 closes -> C2 sees v2 on reopen
        c1.close_write("/shared/config.ini")
        self.assertEqual(c2.read_file("/shared/config.ini", reopen=True), b"mode=v2")

    def test_hdfs_2x_replication_and_failover(self) -> None:
        writer = DFSClient("W", self.server, chunk_size=32, verbose=False)
        reader = DFSClient("R", self.server, chunk_size=32, verbose=False)

        payload = b"0123456789ABCDEF" * 10  # 160 bytes -> 5 chunks
        handle = writer.write_file("/big/data.bin", payload)

        chunks = self.server.get_block_locations(handle)
        self.assertEqual(len(chunks), 5)
        for c in chunks:
            self.assertEqual(len(c.locations), 2)
            self.assertEqual(len(set(c.locations)), 2)

        # Crash DataNode_1 and verify reader recovers 100% of the file
        self.dn1.crash()
        recovered = reader.read_by_handle(handle, bypass_cache=True)
        self.assertEqual(recovered, payload)
        self.assertEqual(sha256_bytes(recovered), sha256_bytes(payload))
        self.assertGreaterEqual(reader.stats["failovers"], 1)

    def test_unrecoverable_when_all_replicas_down(self) -> None:
        writer = DFSClient("W", self.server, chunk_size=32, verbose=False)
        reader = DFSClient("R", self.server, chunk_size=32, verbose=False)
        handle = writer.write_file("/big/loss.bin", b"some-important-data")

        for dn in (self.dn1, self.dn2, self.dn3):
            dn.crash()

        with self.assertRaises(UnrecoverableChunkError):
            reader.read_by_handle(handle, bypass_cache=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
