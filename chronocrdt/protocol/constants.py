"""Wire protocol constants and command opcodes for ChronoLog TCP framing.

Created by Osayande Collins Avan.
"""

from enum import IntEnum

# 2-byte magic signature ('CL' -> 0x43 0x4C)
MAGIC_BYTES: bytes = b"CL"

# Current binary wire protocol version
PROTOCOL_VERSION: int = 1

# Network byte order (big-endian):
# 2s = Magic Bytes (2 bytes)
# B  = Protocol Version (1 byte, unsigned char)
# B  = Command Opcode (1 byte, unsigned char)
# H  = Topic Length (2 bytes, unsigned short)
# I  = Payload Length (4 bytes, unsigned int)
# I  = CRC32 Checksum (4 bytes, unsigned int)
HEADER_FORMAT: str = "!2sBBHII"
HEADER_SIZE: int = 14

# Hard safety limits to guard against malformed frames or memory exhaustion
MAX_TOPIC_LENGTH: int = 256
MAX_PAYLOAD_LENGTH: int = 16 * 1024 * 1024  # 16 MiB per frame


class Command(IntEnum):
    """Supported ChronoLog binary wire protocol command opcodes."""

    PUBLISH = 0x01    # Client/Gateway -> Broker: append payload to topic log
    SUBSCRIBE = 0x02  # Client/Gateway -> Broker: stream topic from given offset
    ACK = 0x03        # Client/Gateway -> Broker: acknowledge processed offset
    PING = 0x04       # Heartbeat request
    PONG = 0x05       # Heartbeat response
    DELIVER = 0x06    # Broker -> Subscriber: deliver stored message + offset
    ERROR = 0xFF      # Broker -> Client: protocol or storage error notification
