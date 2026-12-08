"""Crash-safe append-only segment log (.log) and offset index (.idx) storage engine.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import os
import re
import struct
import time
import zlib
from dataclasses import dataclass
from pathlib import Path

from chronocrdt.exceptions import CorruptSegmentError, StorageError

# Record header stored on disk:
# Q = logical offset (8 bytes, unsigned long long)
# Q = timestamp in nanoseconds (8 bytes, unsigned long long)
# I = payload length (4 bytes, unsigned int)
# I = CRC32 checksum of payload (4 bytes, unsigned int)
RECORD_HEADER_FORMAT: str = "!QQII"
RECORD_HEADER_SIZE: int = 24

# Index entry stored in .idx file:
# Q = logical offset (8 bytes)
# Q = byte file position in .log file (8 bytes)
INDEX_ENTRY_FORMAT: str = "!QQ"
INDEX_ENTRY_SIZE: int = 16

_SAFE_TOPIC_RE = re.compile(r"^[a-zA-Z0-9._-]+$")

@dataclass(frozen=True, slots=True)
class LogRecord:
    """Represents a single persisted record in a ChronoLog segment."""

    offset: int
    timestamp_ns: int
    payload: bytes

class SegmentLog:
    """Append-only binary log with O(1) offset indexing and tail-corruption recovery."""

    def __init__(self, topic: str, data_dir: Path | str = "data") -> None:
        if not topic or not _SAFE_TOPIC_RE.match(topic):
            raise StorageError(
                f"Invalid topic name {topic!r}: must match [a-zA-Z0-9._-]+"
            )

        self.topic: str = topic
        self.base_dir: Path = Path(data_dir)
        self.base_dir.mkdir(parents=True, exist_ok=True)

        self.log_path: Path = self.base_dir / f"{topic}.log"
        self.idx_path: Path = self.base_dir / f"{topic}.idx"

        self._offsets: list[int] = []  # Maps logical offset -> file byte position
        self._recover_and_sync()

        self._log_file = open(self.log_path, "ab+")
        self._idx_file = open(self.idx_path, "ab+")

    @property
    def next_offset(self) -> int:
        """Return the next sequential logical offset to be assigned."""
        return len(self._offsets)

    def _recover_and_sync(self) -> None:
        """Verify existing .log records on startup, truncate corrupt tails, and rebuild .idx."""
        if not self.log_path.exists():
            self.log_path.touch()
            self.idx_path.write_bytes(b"")
            return

        valid_positions: list[int] = []
        valid_end_pos: int = 0
        expected_offset: int = 0

        with open(self.log_path, "rb") as f:
            while True:
                record_start = f.tell()
                header = f.read(RECORD_HEADER_SIZE)
                if not header:
                    break  # Clean EOF

                if len(header) < RECORD_HEADER_SIZE:
                    # Truncated header from an interrupted write
                    break

                offset, _ts_ns, payload_len, expected_crc = struct.unpack(
                    RECORD_HEADER_FORMAT, header
                )

                if offset != expected_offset:
                    # Torn or corrupted header bytes at the tail of the segment
                    break

                payload = f.read(payload_len)
                if len(payload) < payload_len:
                    # Truncated payload from an interrupted write
                    break

                actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
                if actual_crc != expected_crc:
                    # Corrupted payload bytes at tail
                    break

                valid_positions.append(record_start)
                valid_end_pos = f.tell()
                expected_offset += 1

        # Truncate any partial/corrupted trailing bytes from the log file
        current_size = self.log_path.stat().st_size
        if valid_end_pos < current_size:
            with open(self.log_path, "r+b") as f:
                f.truncate(valid_end_pos)
                f.flush()
                os.fsync(f.fileno())

        # Rebuild clean .idx file matching the verified offsets
        with open(self.idx_path, "wb") as idx_f:
            for logical_offset, file_pos in enumerate(valid_positions):
                idx_f.write(
                    struct.pack(INDEX_ENTRY_FORMAT, logical_offset, file_pos)
                )
            idx_f.flush()
            os.fsync(idx_f.fileno())

        self._offsets = valid_positions

    def append(self, payload: bytes) -> LogRecord:
        """Append a payload atomically to the segment log and update the offset index."""
        offset = self.next_offset
        timestamp_ns = time.time_ns()
        payload_len = len(payload)
        checksum = zlib.crc32(payload) & 0xFFFFFFFF

        header = struct.pack(
            RECORD_HEADER_FORMAT,
            offset,
            timestamp_ns,
            payload_len,
            checksum,
        )

        self._log_file.seek(0, os.SEEK_END)
        file_pos = self._log_file.tell()

        self._log_file.write(header + payload)
        self._log_file.flush()

        self._idx_file.seek(0, os.SEEK_END)
        self._idx_file.write(struct.pack(INDEX_ENTRY_FORMAT, offset, file_pos))
        self._idx_file.flush()

        self._offsets.append(file_pos)
        return LogRecord(offset=offset, timestamp_ns=timestamp_ns, payload=payload)

    def read(self, offset: int) -> LogRecord | None:
        """Read a single verified record by logical offset in O(1) time."""
        if offset < 0 or offset >= len(self._offsets):
            return None

        file_pos = self._offsets[offset]
        with open(self.log_path, "rb") as f:
            f.seek(file_pos)
            header = f.read(RECORD_HEADER_SIZE)
            if len(header) != RECORD_HEADER_SIZE:
                raise CorruptSegmentError(
                    f"Failed to read complete header at offset {offset}"
                )

            rec_offset, timestamp_ns, payload_len, expected_crc = struct.unpack(
                RECORD_HEADER_FORMAT, header
            )
            if rec_offset != offset:
                raise CorruptSegmentError(
                    f"Index mismatch at offset {offset}: found {rec_offset}"
                )

            payload = f.read(payload_len)
            if len(payload) != payload_len:
                raise CorruptSegmentError(
                    f"Truncated payload at offset {offset}"
                )

            actual_crc = zlib.crc32(payload) & 0xFFFFFFFF
            if actual_crc != expected_crc:
                raise CorruptSegmentError(
                    f"CRC32 corruption detected on disk at offset {offset}"
                )

            return LogRecord(
                offset=rec_offset,
                timestamp_ns=timestamp_ns,
                payload=payload,
            )

    def read_from(self, start_offset: int, limit: int = 1000) -> list[LogRecord]:
        """Read up to `limit` sequential records starting from `start_offset`."""
        if start_offset < 0:
            start_offset = 0
        end_offset = min(start_offset + limit, self.next_offset)
        records: list[LogRecord] = []
        for off in range(start_offset, end_offset):
            rec = self.read(off)
            if rec is not None:
                records.append(rec)
        return records

    def close(self) -> None:
        """Flush and close underlying log and index file descriptors."""
        if not self._log_file.closed:
            self._log_file.flush()
            self._log_file.close()
        if not self._idx_file.closed:
            self._idx_file.flush()
            self._idx_file.close()
