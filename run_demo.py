"""CLI demonstration for INT1405 Lab 12 — Distributed File System (NFS/HDFS) Simulator.

Usage:
    python run_demo.py                 # Run both NFS and HDFS scenarios
    python run_demo.py --scenario nfs  # Run Scenario 1 (NFS Handle & Caching)
    python run_demo.py --scenario hdfs # Run Scenario 2 (HDFS 2x Replication & Failover)
"""

from __future__ import annotations

import argparse
import time

from datanode import DataNode
from dfs_client import DFSClient
from dfs_core import sha256_bytes
from metadata_server import MetadataServer, StaleFileHandleError


def print_banner(title: str) -> None:
    line = "=" * 78
    print(f"\n{line}")
    print(f"  {title}")
    print(f"{line}")


def run_nfs_scenario() -> None:
    print_banner("SCENARIO 1: NFS STATELESS FILE HANDLE, TTL CACHE & CLOSE-TO-OPEN")

    server = MetadataServer(volume_id="vol01", replication_factor=2)
    for name in ("DataNode_1", "DataNode_2", "DataNode_3"):
        server.register_datanode(DataNode(name))

    client_a = DFSClient("Client_A", server, cache_ttl=1.0, verbose=True)
    client_b = DFSClient("Client_B", server, cache_ttl=1.0, verbose=True)

    path = "/docs/lecture12_notes.txt"
    v1_data = b"INT1405 Distributed File Systems - Version 1: NFS Stateless Handles."

    print("\n[Step 1] Client_A writes file (Close-to-Open flush) -> Stateless File Handle")
    handle = client_a.write_file(path, v1_data)
    print(f"  Path       : {path}")
    print(f"  FileHandle : {handle}  (format: volume_id:inode:generation)")

    print("\n[Step 2] Client_A reads file within TTL (1.0s) -> CACHE HIT")
    _ = client_a.read_file(path)
    print(f"  Stats: {client_a.stats}")

    print("\n[Step 3] Wait for TTL expiry (1.1s), file unchanged -> Close-to-Open REVALIDATED")
    time.sleep(1.1)
    _ = client_a.read_file(path)
    print(f"  Stats: {client_a.stats}")

    print("\n[Step 4] Client_B buffers a write (not closed yet) -> Client_A reopen still sees v1")
    v2_data = b"INT1405 Distributed File Systems - Version 2: Updated by Client_B!"
    client_b.write_buffer(path, v2_data)
    data_before_close = client_a.read_file(path, reopen=True)
    print(f"  Client_A read before Client_B close: {data_before_close.decode('utf-8')}")

    print("\n[Step 5] Client_B closes write -> Client_A reopens and reloads v2")
    client_b.close_write(path)
    data_after_close = client_a.read_file(path, reopen=True)
    print(f"  Client_A read after  Client_B close: {data_after_close.decode('utf-8')}")

    print("\n[Step 6] Stale File Handle check: delete & recreate file (generation bump)")
    server.delete_file(path)
    try:
        server.getattr(handle)
    except StaleFileHandleError as exc:
        print(f"  GETATTR({handle}) rejected as expected: {exc}")
    new_handle = client_a.write_file(path, b"Recreated file content.")
    print(f"  Old Handle: {handle}  -->  New Handle: {new_handle}")


def run_hdfs_scenario() -> None:
    print_banner("SCENARIO 2: HDFS CHUNKING, 2X REPLICATION & DATANODE FAILOVER")

    server = MetadataServer(volume_id="vol01", replication_factor=2)
    nodes = [DataNode("DataNode_1"), DataNode("DataNode_2"), DataNode("DataNode_3")]
    for dn in nodes:
        server.register_datanode(dn)

    writer = DFSClient("Writer", server, chunk_size=48, verbose=False)
    reader = DFSClient("Reader", server, chunk_size=48, verbose=True)

    path = "/data/telemetry_log.bin"
    payload = (
        b"[BLOCK-0] Sensor cluster telemetry stream started at 2026-12-30. "
        b"[BLOCK-1] Replication factor = 2 across DataNode_1..3. "
        b"[BLOCK-2] Checksum verification uses SHA-256 per chunk. "
        b"[BLOCK-3] Automatic failover guarantees 100% data integrity."
    )

    print(f"\n[Step 1] Upload {len(payload)} bytes with chunk_size=48B and 2x replication")
    handle = writer.write_file(path, payload)
    chunks = server.get_block_locations(handle)
    expected_sha = sha256_bytes(payload)
    print(f"  FileHandle : {handle} | Total Chunks: {len(chunks)} | SHA-256: {expected_sha[:16]}...")
    print("\n  Chunk Placement Table (2x Replication):")
    print("  +-------+----------------------+--------+----------------+----------------------------+")
    print("  | Index | Chunk ID             | Size   | SHA-256 (12B)  | Replicas                   |")
    print("  +-------+----------------------+--------+----------------+----------------------------+")
    for c in chunks:
        rep_str = ", ".join(c.locations)
        print(f"  | {c.index:<5} | {c.chunk_id:<20} | {c.size:<4} B | {c.sha256[:12]}.. | {rep_str:<26} |")
    print("  +-------+----------------------+--------+----------------+----------------------------+")

    print("\n[Step 2] Simulate CRASH on DataNode_1 (offline)")
    nodes[0].crash()
    for n in nodes:
        status = "ONLINE " if n.is_alive else "CRASHED"
        print(f"  - {n.node_id}: [{status}]")

    print("\n[Step 3] Reader reads file with DataNode_1 offline -> Automatic Failover")
    recovered = reader.read_by_handle(handle, bypass_cache=True)
    actual_sha = sha256_bytes(recovered)
    integrity_ok = (recovered == payload) and (actual_sha == expected_sha)
    print(f"\n  Reassembled Size : {len(recovered)} / {len(payload)} bytes")
    print(f"  Expected SHA-256 : {expected_sha}")
    print(f"  Actual   SHA-256 : {actual_sha}")
    print(f"  Failover Count   : {reader.stats['failovers']}")
    print(f"  Integrity Check  : {'PASS (100% match after failover!)' if integrity_ok else 'FAIL'}")

    print("\n[Step 4] Recover DataNode_1 -> Cluster healthy again")
    nodes[0].recover()
    status_line = ", ".join(f"{n.node_id}={'ONLINE' if n.is_alive else 'CRASHED'}" for n in nodes)
    print(f"  Cluster Status: {status_line}")


def main() -> None:
    parser = argparse.ArgumentParser(description="INT1405 Lab 12 - DFS (NFS/HDFS) Simulator Demo")
    parser.add_argument(
        "--scenario",
        choices=["all", "nfs", "hdfs"],
        default="all",
        help="Select which scenario to run (default: all)",
    )
    args = parser.parse_args()

    if args.scenario in ("all", "nfs"):
        run_nfs_scenario()
    if args.scenario in ("all", "hdfs"):
        run_hdfs_scenario()


if __name__ == "__main__":
    main()
