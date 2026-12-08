"""Binary wire frame encoding, decoding, and async TCP stream reader.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import struct
import zlib
from dataclasses import dataclass

from chronocrdt.exceptions import (
    ChecksumMismatchError,
    InvalidMagicByteError,
    ProtocolError,
    UnsupportedProtocolVersionError,
)
from chronocrdt.protocol.constants import (
    HEADER_FORMAT,
    HEADER_SIZE,
    MAGIC_BYTES,
    MAX_PAYLOAD_LENGTH,
    MAX_TOPIC_LENGTH,
    PROTOCOL_VERSION,
    Command,
)


@dataclass(frozen=True, slots=True)
class Frame:
    """Immutable representation of a single ChronoLog binary protocol frame."""

    command: Command
    topic: str = ""
    payload: bytes = b""
    version: int = PROTOCOL_VERSION

    def encode(self) -> bytes:
        """Serialize this frame into a 14-byte header + topic + payload byte string."""
        if self.version != PROTOCOL_VERSION:
            raise UnsupportedProtocolVersionError(
                f"Cannot encode unsupported protocol version: {self.version}"
            )

        topic_bytes = self.topic.encode("utf-8")
        topic_len = len(topic_bytes)
        payload_len = len(self.payload)

        if topic_len > MAX_TOPIC_LENGTH:
            raise ProtocolError(
                f"Topic length {topic_len} exceeds maximum allowed {MAX_TOPIC_LENGTH}"
            )
        if payload_len > MAX_PAYLOAD_LENGTH:
            raise ProtocolError(
                f"Payload length {payload_len} exceeds maximum allowed {MAX_PAYLOAD_LENGTH}"
            )

        body = topic_bytes + self.payload
        checksum = zlib.crc32(body) & 0xFFFFFFFF

        header = struct.pack(
            HEADER_FORMAT,
            MAGIC_BYTES,
            self.version,
            int(self.command),
            topic_len,
            payload_len,
            checksum,
        )
        return header + body

    @staticmethod
    def decode_header(header_bytes: bytes) -> tuple[int, Command, int, int, int]:
        """Unpack and validate a 14-byte binary header.

        Returns:
            Tuple of (version, command, topic_len, payload_len, expected_crc32).
        """
        if len(header_bytes) != HEADER_SIZE:
            raise ProtocolError(
                f"Expected {HEADER_SIZE}-byte header, received {len(header_bytes)} bytes"
            )

        magic, version, cmd_raw, topic_len, payload_len, checksum = struct.unpack(
            HEADER_FORMAT, header_bytes
        )

        if magic != MAGIC_BYTES:
            raise InvalidMagicByteError(
                f"Invalid magic bytes {magic!r}; expected {MAGIC_BYTES!r}"
            )

        if version != PROTOCOL_VERSION:
            raise UnsupportedProtocolVersionError(
                f"Unsupported protocol version {version}; expected {PROTOCOL_VERSION}"
            )

        try:
            command = Command(cmd_raw)
        except ValueError as exc:
            raise ProtocolError(f"Unknown command opcode: 0x{cmd_raw:02X}") from exc

        if topic_len > MAX_TOPIC_LENGTH:
            raise ProtocolError(
                f"Header topic length {topic_len} exceeds limit {MAX_TOPIC_LENGTH}"
            )
        if payload_len > MAX_PAYLOAD_LENGTH:
            raise ProtocolError(
                f"Header payload length {payload_len} exceeds limit {MAX_PAYLOAD_LENGTH}"
            )

        return version, command, topic_len, payload_len, checksum

    @classmethod
    def from_bytes(cls, header_bytes: bytes, body_bytes: bytes) -> Frame:
        """Construct and CRC32-verify a Frame from raw header and body bytes."""
        version, command, topic_len, payload_len, expected_crc = cls.decode_header(
            header_bytes
        )

        expected_body_len = topic_len + payload_len
        if len(body_bytes) != expected_body_len:
            raise ProtocolError(
                f"Body length mismatch: expected {expected_body_len} bytes, got {len(body_bytes)}"
            )

        actual_crc = zlib.crc32(body_bytes) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            raise ChecksumMismatchError(
                f"CRC32 mismatch: expected 0x{expected_crc:08X}, computed 0x{actual_crc:08X}"
            )

        try:
            topic = body_bytes[:topic_len].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolError("Topic bytes are not valid UTF-8") from exc

        payload = body_bytes[topic_len:]
        return cls(command=command, topic=topic, payload=payload, version=version)

    @classmethod
    async def read_from_stream(cls, reader: asyncio.StreamReader) -> Frame:
        """Read and validate one complete binary frame from an asyncio TCP stream."""
        header_bytes = await reader.readexactly(HEADER_SIZE)
        version, command, topic_len, payload_len, expected_crc = cls.decode_header(
            header_bytes
        )

        body_len = topic_len + payload_len
        body_bytes = await reader.readexactly(body_len) if body_len > 0 else b""

        actual_crc = zlib.crc32(body_bytes) & 0xFFFFFFFF
        if actual_crc != expected_crc:
            raise ChecksumMismatchError(
                f"CRC32 mismatch: expected 0x{expected_crc:08X}, computed 0x{actual_crc:08X}"
            )

        try:
            topic = body_bytes[:topic_len].decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ProtocolError("Topic bytes are not valid UTF-8") from exc

        payload = body_bytes[topic_len:]
        return cls(command=command, topic=topic, payload=payload, version=version)
