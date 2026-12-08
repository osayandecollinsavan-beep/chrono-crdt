"""Core immutable data types and operation envelopes for the Vortex RGA CRDT.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from enum import Enum
from typing import Any

from chronocrdt.exceptions import CRDTError


@dataclass(frozen=True, order=True, slots=True)
class NodeID:
    """Globally unique, totally ordered identifier (lamport_clock, site_id)."""

    clock: int
    site_id: str

    def to_list(self) -> list[int | str]:
        """Serialize NodeID to a compact JSON-friendly pair."""
        return [self.clock, self.site_id]

    @classmethod
    def from_list(cls, raw: list[Any]) -> NodeID:
        """Deserialize NodeID from a two-element list."""
        if not isinstance(raw, list) or len(raw) != 2:
            raise CRDTError(f"Invalid serialized NodeID: {raw!r}")
        clock, site_id = raw
        if not isinstance(clock, int) or not isinstance(site_id, str):
            raise CRDTError(f"Invalid NodeID field types: {raw!r}")
        return cls(clock=clock, site_id=site_id)


# Virtual head sentinel representing the beginning of every document
ROOT_ID: NodeID = NodeID(clock=0, site_id="")


@dataclass(slots=True)
class RGANode:
    """Represents a single character element (or tombstone) inside the RGA sequence."""

    node_id: NodeID
    origin_id: NodeID
    value: str
    is_deleted: bool = False


class OpType(str, Enum):
    """Supported CRDT mutation types."""

    INSERT = "insert"
    DELETE = "delete"


@dataclass(frozen=True, slots=True)
class CRDTOperation:
    """Self-contained, idempotent CRDT operation transmitted over ChronoLog."""

    op_type: OpType
    node_id: NodeID
    origin_id: NodeID | None = None
    value: str = ""

    def to_bytes(self) -> bytes:
        """Encode operation into compact UTF-8 JSON bytes for ChronoLog payloads."""
        data: dict[str, Any] = {
            "op": self.op_type.value,
            "id": self.node_id.to_list(),
        }
        if self.op_type == OpType.INSERT:
            if self.origin_id is None:
                raise CRDTError("INSERT operation requires an origin_id")
            data["origin"] = self.origin_id.to_list()
            data["val"] = self.value
        return json.dumps(data, separators=(",", ":")).encode("utf-8")

    @classmethod
    def from_bytes(cls, raw: bytes) -> CRDTOperation:
        """Decode a CRDTOperation from ChronoLog payload bytes."""
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CRDTError("Malformed JSON in CRDT operation payload") from exc

        if not isinstance(data, dict) or "op" not in data or "id" not in data:
            raise CRDTError(f"Missing required CRDT operation fields: {data!r}")

        try:
            op_type = OpType(data["op"])
        except ValueError as exc:
            raise CRDTError(f"Unknown CRDT operation type: {data['op']!r}") from exc

        node_id = NodeID.from_list(data["id"])

        if op_type == OpType.INSERT:
            if "origin" not in data or "val" not in data:
                raise CRDTError("INSERT payload missing 'origin' or 'val'")
            origin_id = NodeID.from_list(data["origin"])
            val = data["val"]
            if not isinstance(val, str) or len(val) != 1:
                raise CRDTError(f"INSERT 'val' must be a single character, got {val!r}")
            return cls(
                op_type=OpType.INSERT,
                node_id=node_id,
                origin_id=origin_id,
                value=val,
            )

        return cls(op_type=OpType.DELETE, node_id=node_id)
