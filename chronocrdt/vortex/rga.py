"""Vortex RGA (Replicated Growable Array) Sequence CRDT implementation.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

from chronocrdt.exceptions import CRDTError, MissingOriginError
from chronocrdt.vortex.types import ROOT_ID, CRDTOperation, NodeID, OpType, RGANode


class VortexDocument:
    """Conflict-free replicated sequence supporting concurrent inserts and deletes."""

    def __init__(self, site_id: str) -> None:
        if not site_id:
            raise CRDTError("site_id must be a non-empty string")

        self.site_id: str = site_id
        self.clock: int = 0

        # Sequence always starts with the virtual ROOT_ID sentinel node
        root_node = RGANode(
            node_id=ROOT_ID,
            origin_id=ROOT_ID,
            value="",
            is_deleted=True,
        )
        self._nodes: list[RGANode] = [root_node]
        self._seen_ops: set[tuple[OpType, NodeID]] = set()
        self._pending: list[CRDTOperation] = []

    def _find_index(self, node_id: NodeID) -> int:
        """Return the internal array index of `node_id`, or -1 if not present."""
        for idx, node in enumerate(self._nodes):
            if node.node_id == node_id:
                return idx
        return -1

    def _visible_to_internal_index(self, visible_pos: int) -> int:
        """Translate a 0-based visible character index into its internal node index."""
        if visible_pos < 0:
            raise CRDTError(f"Negative cursor index: {visible_pos}")

        visible_seen = 0
        for idx in range(1, len(self._nodes)):
            if not self._nodes[idx].is_deleted:
                if visible_seen == visible_pos:
                    return idx
                visible_seen += 1

        raise CRDTError(
            f"Cursor index {visible_pos} out of bounds for document length {visible_seen}"
        )

    def _origin_for_insert_pos(self, visible_pos: int) -> NodeID:
        """Find the NodeID immediately preceding `visible_pos` (ROOT_ID if pos == 0)."""
        if visible_pos < 0:
            raise CRDTError(f"Negative insert position: {visible_pos}")
        if visible_pos == 0:
            return ROOT_ID

        visible_seen = 0
        for idx in range(1, len(self._nodes)):
            if not self._nodes[idx].is_deleted:
                visible_seen += 1
                if visible_seen == visible_pos:
                    return self._nodes[idx].node_id

        raise CRDTError(
            f"Insert position {visible_pos} exceeds document length {visible_seen}"
        )

    def local_insert(self, visible_pos: int, char: str) -> CRDTOperation:
        """Insert a single character locally at `visible_pos` and return its CRDTOperation."""
        if len(char) != 1:
            raise CRDTError(f"local_insert expects a single character, got {char!r}")

        origin_id = self._origin_for_insert_pos(visible_pos)
        self.clock += 1
        node_id = NodeID(clock=self.clock, site_id=self.site_id)

        op = CRDTOperation(
            op_type=OpType.INSERT,
            node_id=node_id,
            origin_id=origin_id,
            value=char,
        )
        self.apply(op)
        return op

    def local_delete(self, visible_pos: int) -> CRDTOperation:
        """Delete the visible character at `visible_pos` and return its CRDTOperation."""
        internal_idx = self._visible_to_internal_index(visible_pos)
        target_id = self._nodes[internal_idx].node_id

        op = CRDTOperation(op_type=OpType.DELETE, node_id=target_id)
        self.apply(op)
        return op

    def apply(self, op: CRDTOperation, *, buffer_if_missing: bool = True) -> bool:
        """Apply a local or remote CRDTOperation idempotently.

        Returns:
            True if the operation mutated state, False if already applied or buffered.
        """
        op_key = (op.op_type, op.node_id)
        if op_key in self._seen_ops:
            return False

        # Advance local Lamport clock on remote events
        if op.node_id.clock > self.clock:
            self.clock = op.node_id.clock

        if op.op_type == OpType.INSERT:
            assert op.origin_id is not None
            origin_idx = self._find_index(op.origin_id)
            if origin_idx == -1:
                if buffer_if_missing:
                    self._pending.append(op)
                    return False
                raise MissingOriginError(
                    f"Cannot insert {op.node_id}: missing origin {op.origin_id}"
                )

            # RGA deterministic tie-breaking:
            # Scan right from origin_idx + 1. Any existing node with a strictly greater
            # NodeID (higher clock, or equal clock + higher site_id) precedes this insert.
            insert_idx = origin_idx + 1
            while insert_idx < len(self._nodes):
                existing = self._nodes[insert_idx]
                if existing.node_id > op.node_id:
                    insert_idx += 1
                else:
                    break

            new_node = RGANode(
                node_id=op.node_id,
                origin_id=op.origin_id,
                value=op.value,
                is_deleted=False,
            )
            self._nodes.insert(insert_idx, new_node)
            self._seen_ops.add(op_key)
            self._drain_pending()
            return True

        elif op.op_type == OpType.DELETE:
            target_idx = self._find_index(op.node_id)
            if target_idx == -1:
                if buffer_if_missing:
                    self._pending.append(op)
                    return False
                raise MissingOriginError(
                    f"Cannot delete {op.node_id}: target node not found"
                )

            self._nodes[target_idx].is_deleted = True
            self._seen_ops.add(op_key)
            return True

        raise CRDTError(f"Unsupported operation type: {op.op_type!r}")

    def _drain_pending(self) -> None:
        """Attempt to apply any buffered out-of-order operations whose origins arrived."""
        if not self._pending:
            return

        progressed = True
        while progressed and self._pending:
            progressed = False
            remaining: list[CRDTOperation] = []
            for op in self._pending:
                if self.apply(op, buffer_if_missing=False) if self._can_apply(op) else False:
                    progressed = True
                else:
                    remaining.append(op)
            self._pending = remaining

    def _can_apply(self, op: CRDTOperation) -> bool:
        """Check whether an operation's target/origin exists in the current sequence."""
        if op.op_type == OpType.INSERT:
            return op.origin_id is not None and self._find_index(op.origin_id) != -1
        return self._find_index(op.node_id) != -1

    def render(self) -> str:
        """Materialize the current visible document string."""
        return "".join(
            node.value for node in self._nodes[1:] if not node.is_deleted
        )

    def __len__(self) -> int:
        """Return the count of currently visible (non-deleted) characters."""
        return sum(1 for node in self._nodes[1:] if not node.is_deleted)

    def total_nodes(self) -> int:
        """Return total internal nodes including tombstones (excluding virtual ROOT)."""
        return len(self._nodes) - 1

    def compact_tombstones(self) -> int:
        """Safely purge tombstones that are not referenced as any remaining node's origin."""
        referenced_origins = {node.origin_id for node in self._nodes[1:]}
        kept: list[RGANode] = [self._nodes[0]]
        removed = 0

        for node in self._nodes[1:]:
            if node.is_deleted and node.node_id not in referenced_origins:
                removed += 1
            else:
                kept.append(node)

        self._nodes = kept
        return removed
