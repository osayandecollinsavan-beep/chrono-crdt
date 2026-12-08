"""Zero-dependency RFC 6455 WebSocket handshake and frame codec.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import struct

from chronocrdt.exceptions import ProtocolError

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

# RFC 6455 Opcodes
WS_OP_TEXT = 0x1
WS_OP_BINARY = 0x2
WS_OP_CLOSE = 0x8
WS_OP_PING = 0x9
WS_OP_PONG = 0xA


def compute_accept_key(sec_websocket_key: str) -> str:
    """Compute the RFC 6455 Sec-WebSocket-Accept response header value."""
    digest = hashlib.sha1((sec_websocket_key.strip() + _WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_ws_text(message: str) -> bytes:
    """Encode a UTF-8 string into an unmasked server-to-client WebSocket text frame."""
    payload = message.encode("utf-8")
    length = len(payload)
    first_byte = 0x80 | WS_OP_TEXT  # FIN=1, opcode=0x1 (text)

    if length <= 125:
        header = struct.pack("!BB", first_byte, length)
    elif length <= 65535:
        header = struct.pack("!BBH", first_byte, 126, length)
    else:
        header = struct.pack("!BBQ", first_byte, 127, length)

    return header + payload


def encode_ws_close(code: int = 1000) -> bytes:
    """Encode a WebSocket close control frame."""
    payload = struct.pack("!H", code)
    return struct.pack("!BB", 0x80 | WS_OP_CLOSE, len(payload)) + payload


def encode_ws_pong(payload: bytes = b"") -> bytes:
    """Encode a WebSocket pong control frame."""
    return struct.pack("!BB", 0x80 | WS_OP_PONG, len(payload)) + payload


async def read_ws_frame(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """Read and unmask a single RFC 6455 client-to-server WebSocket frame.

    Returns:
        Tuple of (opcode, unmasked_payload_bytes).
    """
    b1, b2 = await reader.readexactly(2)
    opcode = b1 & 0x0F
    is_masked = bool(b2 & 0x80)
    length = b2 & 0x7F

    if length == 126:
        (length,) = struct.unpack("!H", await reader.readexactly(2))
    elif length == 127:
        (length,) = struct.unpack("!Q", await reader.readexactly(8))

    if length > 4 * 1024 * 1024:
        raise ProtocolError(f"WebSocket frame too large: {length} bytes")

    mask_key = await reader.readexactly(4) if is_masked else b"\x00\x00\x00\x00"
    masked_payload = await reader.readexactly(length) if length > 0 else b""

    if is_masked and length > 0:
        unmasked = bytes(
            masked_payload[i] ^ mask_key[i % 4] for i in range(length)
        )
    else:
        unmasked = masked_payload

    return opcode, unmasked
