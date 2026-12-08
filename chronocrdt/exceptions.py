"""Custom domain exception hierarchy for ChronoCRDT.

Created by Osayande Collins Avan.
"""


class ChronoCRDTError(Exception):
    """Base exception for all ChronoCRDT errors."""


class ProtocolError(ChronoCRDTError):
    """Raised when a binary wire frame violates the ChronoLog protocol specification."""


class InvalidMagicByteError(ProtocolError):
    """Raised when an incoming TCP stream does not begin with the 0x434C ('CL') magic bytes."""


class UnsupportedProtocolVersionError(ProtocolError):
    """Raised when a frame specifies an unsupported wire protocol version."""


class ChecksumMismatchError(ProtocolError):
    """Raised when a frame's CRC32 checksum does not match its topic and payload."""


class StorageError(ChronoCRDTError):
    """Raised when the ChronoLog append-only disk storage encounters an I/O issue."""


class CorruptSegmentError(StorageError):
    """Raised when a segment log file contains a truncated or corrupted record."""


class CRDTError(ChronoCRDTError):
    """Raised when the Vortex CRDT engine encounters an invalid mutation or state."""


class DuplicateOperationError(CRDTError):
    """Raised when an operation with an already-applied ID is strictly rejected."""


class MissingOriginError(CRDTError):
    """Raised when an insert references a parent node ID not yet present in the RGA tree."""
