"""Comprehensive unit, crash-recovery, and chaos convergence tests for ChronoCRDT.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import random
import struct
import tempfile
import unittest
from pathlib import Path

from chronocrdt.broker.server import ChronoLogBroker
from chronocrdt.broker.storage import SegmentLog
from chronocrdt.exceptions import ChecksumMismatchError, InvalidMagicByteError
from chronocrdt.protocol.constants import HEADER_SIZE, Command
from chronocrdt.protocol.frame import Frame
from chronocrdt.vortex.rga import VortexDocument
from chronocrdt.vortex.types import CRDTOperation

class TestWireProtocol(unittest.TestCase):
    """Tests for the 14-byte ChronoLog binary wire protocol."""

    def test_roundtrip_encode_decode(self) -> None:
        original = Frame(
            command=Command.PUBLISH,
            topic="design-doc",
            payload=b'{"op":"insert","val":"A"}',
        )
        raw = original.encode()
        header, body = raw[:HEADER_SIZE], raw[HEADER_SIZE:]
        decoded = Frame.from_bytes(header, body)

        self.assertEqual(decoded.command, Command.PUBLISH)
        self.assertEqual(decoded.topic, "design-doc")
        self.assertEqual(decoded.payload, original.payload)

    def test_corrupted_payload_raises_checksum_error(self) -> None:
        frame = Frame(command=Command.PUBLISH, topic="doc1", payload=b"hello world")
        raw = bytearray(frame.encode())
        raw[-1] ^= 0xFF  # Flip bits in the last byte of payload

        with self.assertRaises(ChecksumMismatchError):
            Frame.from_bytes(bytes(raw[:HEADER_SIZE]), bytes(raw[HEADER_SIZE:]))

    def test_invalid_magic_bytes_rejected(self) -> None:
        frame = Frame(command=Command.PING)
        raw = bytearray(frame.encode())
        raw[0:2] = b"XX"

        with self.assertRaises(InvalidMagicByteError):
            Frame.decode_header(bytes(raw[:HEADER_SIZE]))

class TestSegmentLogRecovery(unittest.TestCase):
    """Tests for append-only disk storage and power-loss tail truncation."""

    def test_append_read_and_tail_corruption_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            log = SegmentLog(topic="recovery-test", data_dir=tmpdir)
            r0 = log.append(b"first-op")
            r1 = log.append(b"second-op")
            self.assertEqual(r0.offset, 0)
            self.assertEqual(r1.offset, 1)
            log.close()

            # Simulate an interrupted write / power failure appending garbage bytes
            log_file = Path(tmpdir) / "recovery-test.log"
            with open(log_file, "ab") as f:
                f.write(b"\x00\x01\x02\x03incomplete-corrupt-tail")

            # Re-open segment log: must truncate corrupt tail and preserve offsets 0 and 1
            recovered = SegmentLog(topic="recovery-test", data_dir=tmpdir)
            self.assertEqual(recovered.next_offset, 2)
            self.assertEqual(recovered.read(0).payload, b"first-op")  # type: ignore[union-attr]
            self.assertEqual(recovered.read(1).payload, b"second-op")  # type: ignore[union-attr]
            recovered.close()

class TestVortexCRDTConvergence(unittest.TestCase):
    """Chaos tests verifying deterministic convergence under shuffled network delivery."""

    def test_three_peers_random_delivery_convergence(self) -> None:
        rng = random.Random(2026)
        alice = VortexDocument(site_id="alice")
        bob = VortexDocument(site_id="bob")
        charlie = VortexDocument(site_id="charlie")

        ops: list[CRDTOperation] = []

        # Initial shared base text
        for ch in "Hello":
            op = alice.local_insert(len(alice), ch)
            ops.append(op)
            bob.apply(op)
            charlie.apply(op)

        # Concurrent offline edits across all three peers
        for ch in " World":
            ops.append(alice.local_insert(len(alice), ch))
        for ch in " [Bob]":
            ops.append(bob.local_insert(0, ch))
        ops.append(charlie.local_delete(1))  # Delete 'e' concurrently
        for ch in "!!!":
            ops.append(charlie.local_insert(len(charlie), ch))

        # Build 3 fresh replicas and feed all operations in completely different random orders
        for seed in (11, 22, 33):
            shuffled = list(ops)
            random.Random(seed).shuffle(shuffled)

            replica_a = VortexDocument(site_id="r1")
            replica_b = VortexDocument(site_id="r2")

            for op in shuffled:
                replica_a.apply(op)

            # Reverse order on replica_b + duplicate every operation to test idempotency
            for op in reversed(shuffled):
                replica_b.apply(op)
                replica_b.apply(op)

            self.assertEqual(replica_a.render(), replica_b.render())

class TestBrokerEndToEnd(unittest.IsolatedAsyncioTestCase):
    """End-to-end async TCP tests against a live ChronoLogBroker instance."""

    async def test_publish_and_subscribe_catchup(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            broker = ChronoLogBroker(host="127.0.0.1", port=0, data_dir=tmpdir)
            await broker.start()
            assert broker._server is not None
            port = broker._server.sockets[0].getsockname()[1]

            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", port)

                # Publish 2 records
                for msg in (b"op-1", b"op-2"):
                    pub = Frame(command=Command.PUBLISH, topic="live-doc", payload=msg)
                    writer.write(pub.encode())
                    await writer.drain()
                    ack = await Frame.read_from_stream(reader)
                    self.assertEqual(ack.command, Command.ACK)

                # Subscribe from offset 0 and verify both records arrive in order
                sub = Frame(
                    command=Command.SUBSCRIBE,
                    topic="live-doc",
                    payload=struct.pack("!Q", 0),
                )
                writer.write(sub.encode())
                await writer.drain()

                d0 = await Frame.read_from_stream(reader)
                d1 = await Frame.read_from_stream(reader)

                self.assertEqual(d0.command, Command.DELIVER)
                self.assertEqual(d0.payload[8:], b"op-1")
                self.assertEqual(d1.payload[8:], b"op-2")

                writer.close()
                await writer.wait_closed()
            finally:
                await broker.stop()

if __name__ == "__main__":
    unittest.main()
