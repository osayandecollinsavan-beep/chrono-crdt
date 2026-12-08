"""Hybrid HTTP/WebSocket-to-ChronoLog TCP Gateway supporting Thick and Thin clients.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import json
import logging
import struct
import uuid
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import parse_qs, urlparse

from chronocrdt.exceptions import ChronoCRDTError
from chronocrdt.gateway.ws_protocol import (
    WS_OP_CLOSE,
    WS_OP_PING,
    WS_OP_TEXT,
    compute_accept_key,
    encode_ws_close,
    encode_ws_pong,
    encode_ws_text,
    read_ws_frame,
)
from chronocrdt.protocol.constants import Command
from chronocrdt.protocol.frame import Frame
from chronocrdt.vortex.rga import VortexDocument
from chronocrdt.vortex.types import CRDTOperation, NodeID, OpType

logger = logging.getLogger("chronocrdt.gateway")

_WEB_DIR = Path(__file__).resolve().parent.parent / "clients" / "web"

@dataclass(slots=True, eq=False)
class ClientSession:
    """Represents a single connected WebSocket client (Thick or Thin mode)."""

    writer: asyncio.StreamWriter
    site_id: str
    mode: str  # "crdt_native" (Option A) or "thin_index" (Option B)

class TopicSession:
    """Bridges one document topic between WebSocket clients and the ChronoLog Broker."""

    def __init__(self, topic: str, broker_host: str, broker_port: int) -> None:
        self.topic: str = topic
        self.broker_host: str = broker_host
        self.broker_port: int = broker_port
        self.doc: VortexDocument = VortexDocument(site_id=f"gateway-{uuid.uuid4().hex[:6]}")
        self.clients: set[ClientSession] = set()
        self.last_offset: int = -1

        self._pub_reader: asyncio.StreamReader | None = None
        self._pub_writer: asyncio.StreamWriter | None = None
        self._sub_reader: asyncio.StreamReader | None = None
        self._sub_writer: asyncio.StreamWriter | None = None
        self._pub_lock: asyncio.Lock = asyncio.Lock()
        self._sub_task: asyncio.Task[None] | None = None
        self._started: bool = False

    async def ensure_connected(self) -> None:
        """Establish publisher and subscriber TCP streams to the ChronoLog Broker."""
        if self._started:
            return

        self._pub_reader, self._pub_writer = await asyncio.open_connection(
            self.broker_host, self.broker_port
        )
        self._sub_reader, self._sub_writer = await asyncio.open_connection(
            self.broker_host, self.broker_port
        )

        # Subscribe from offset 0 to replay full history and stream live commits
        sub_frame = Frame(
            command=Command.SUBSCRIBE,
            topic=self.topic,
            payload=struct.pack("!Q", 0),
        )
        self._sub_writer.write(sub_frame.encode())
        await self._sub_writer.drain()

        self._sub_task = asyncio.create_task(self._consume_broker_stream())
        self._started = True

    async def publish_operation(self, op: CRDTOperation) -> int:
        """Send a CRDTOperation to ChronoLog and await its committed offset ACK."""
        await self.ensure_connected()
        assert self._pub_writer is not None and self._pub_reader is not None

        async with self._pub_lock:
            frame = Frame(
                command=Command.PUBLISH,
                topic=self.topic,
                payload=op.to_bytes(),
            )
            self._pub_writer.write(frame.encode())
            await self._pub_writer.drain()

            ack_frame = await Frame.read_from_stream(self._pub_reader)
            if ack_frame.command == Command.ERROR:
                raise ChronoCRDTError(ack_frame.payload.decode("utf-8", errors="replace"))
            if ack_frame.command != Command.ACK or len(ack_frame.payload) != 8:
                raise ChronoCRDTError("Unexpected broker response to PUBLISH")

            (committed_offset,) = struct.unpack("!Q", ack_frame.payload)
            return committed_offset

    async def _consume_broker_stream(self) -> None:
        """Read committed DELIVER frames from ChronoLog, update CRDT, and broadcast."""
        assert self._sub_reader is not None
        try:
            while not self._sub_reader.at_eof():
                frame = await Frame.read_from_stream(self._sub_reader)
                if frame.command != Command.DELIVER or len(frame.payload) < 8:
                    continue

                (offset,) = struct.unpack("!Q", frame.payload[:8])
                op_bytes = frame.payload[8:]
                op = CRDTOperation.from_bytes(op_bytes)

                self.doc.apply(op)
                self.last_offset = offset

                # Build wire-level telemetry packet for the Web Studio & clients
                encoded_wire = frame.encode()
                event = {
                    "type": "commit",
                    "topic": self.topic,
                    "offset": offset,
                    "text": self.doc.render(),
                    "clock": self.doc.clock,
                    "total_nodes": self.doc.total_nodes(),
                    "op": json.loads(op_bytes.decode("utf-8")),
                    "wire_hex_header": encoded_wire[:14].hex(" ").upper(),
                    "wire_bytes": len(encoded_wire),
                }
                await self._broadcast(json.dumps(event))

        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Broker subscription loop ended for topic %r: %s", self.topic, exc)

    async def _broadcast(self, payload_text: str) -> None:
        """Push a JSON message to every connected WebSocket client on this topic."""
        packet = encode_ws_text(payload_text)
        dead: list[ClientSession] = []
        for client in list(self.clients):
            try:
                client.writer.write(packet)
                await client.writer.drain()
            except Exception:
                dead.append(client)
        for client in dead:
            self.clients.discard(client)

    async def close(self) -> None:
        """Cleanly close broker TCP connections."""
        if self._sub_task is not None:
            self._sub_task.cancel()
            await asyncio.gather(self._sub_task, return_exceptions=True)
        for writer in (self._pub_writer, self._sub_writer):
            if writer is not None:
                writer.close()
                try:
                    await writer.wait_closed()
                except Exception:
                    pass

class HybridGatewayServer:
    """Serves the Web Telemetry Studio and bridges Thick/Thin WebSocket clients."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8080,
        broker_host: str = "127.0.0.1",
        broker_port: int = 9092,
    ) -> None:
        self.host: str = host
        self.port: int = port
        self.broker_host: str = broker_host
        self.broker_port: int = broker_port
        self._sessions: dict[str, TopicSession] = {}
        self._server: asyncio.AbstractServer | None = None

    async def get_session(self, topic: str) -> TopicSession:
        """Retrieve or initialize a connected TopicSession."""
        session = self._sessions.get(topic)
        if session is None:
            session = TopicSession(topic, self.broker_host, self.broker_port)
            self._sessions[topic] = session
        await session.ensure_connected()
        return session

    async def start(self) -> None:
        """Start listening for HTTP and WebSocket connections."""
        self._server = await asyncio.start_server(
            self._handle_connection, self.host, self.port
        )
        addrs = ", ".join(str(sock.getsockname()) for sock in self._server.sockets)
        logger.info("ChronoCRDT Hybrid Gateway listening on http://%s", addrs)

    async def serve_forever(self) -> None:
        """Run the gateway server until cancelled."""
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        """Shut down the gateway and close all broker sessions."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for session in self._sessions.values():
            await session.close()
        self._sessions.clear()

    async def _handle_connection(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Route incoming connection to static HTTP response or RFC 6455 WebSocket upgrade."""
        try:
            raw_headers = await reader.readuntil(b"\r\n\r\n")
        except Exception:
            writer.close()
            return

        lines = raw_headers.decode("utf-8", errors="replace").split("\r\n")
        request_line = lines[0].split(" ")
        if len(request_line) < 2:
            writer.close()
            return

        method, target = request_line[0], request_line[1]
        parsed = urlparse(target)
        headers: dict[str, str] = {}
        for line in lines[1:]:
            if ":" in line:
                k, v = line.split(":", 1)
                headers[k.strip().lower()] = v.strip()

        if headers.get("upgrade", "").lower() == "websocket" and parsed.path == "/ws":
            await self._handle_websocket(reader, writer, headers, parsed.query)
        elif method == "GET" and parsed.path in ("/", "/index.html"):
            await self._serve_web_studio(writer)
        else:
            body = b"Not Found"
            resp = (
                b"HTTP/1.1 404 Not Found\r\n"
                b"Content-Type: text/plain\r\n"
                + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
                + body
            )
            writer.write(resp)
            await writer.drain()
            writer.close()

    async def _serve_web_studio(self, writer: asyncio.StreamWriter) -> None:
        """Serve the single-file Web Telemetry Studio HTML dashboard."""
        html_path = _WEB_DIR / "index.html"
        if html_path.exists():
            body = html_path.read_bytes()
            status = b"HTTP/1.1 200 OK\r\n"
        else:
            body = b"<h1>ChronoCRDT Web Studio not built yet.</h1>"
            status = b"HTTP/1.1 200 OK\r\n"

        resp = (
            status
            + b"Content-Type: text/html; charset=utf-8\r\n"
            + f"Content-Length: {len(body)}\r\n\r\n".encode("ascii")
            + body
        )
        writer.write(resp)
        await writer.drain()
        writer.close()

    async def _handle_websocket(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        headers: dict[str, str],
        query_string: str,
    ) -> None:
        """Perform WebSocket handshake and process Thick/Thin client messages."""
        ws_key = headers.get("sec-websocket-key")
        if not ws_key:
            writer.close()
            return

        params = parse_qs(query_string)
        topic = params.get("topic", ["default-doc"])[0]
        mode = params.get("mode", ["thin_index"])[0]
        site_id = params.get("site", [f"peer-{uuid.uuid4().hex[:5]}"])[0]

        accept_key = compute_accept_key(ws_key)
        handshake = (
            b"HTTP/1.1 101 Switching Protocols\r\n"
            b"Upgrade: websocket\r\n"
            b"Connection: Upgrade\r\n"
            + f"Sec-WebSocket-Accept: {accept_key}\r\n\r\n".encode("ascii")
        )
        writer.write(handshake)
        await writer.drain()

        try:
            session = await self.get_session(topic)
        except Exception as exc:
            err = json.dumps({"type": "error", "message": f"Broker unavailable: {exc}"})
            writer.write(encode_ws_text(err))
            await writer.drain()
            writer.close()
            return

        client = ClientSession(writer=writer, site_id=site_id, mode=mode)
        session.clients.add(client)

        # Send immediate initial state snapshot to newly connected client
        snapshot = {
            "type": "snapshot",
            "topic": topic,
            "mode": mode,
            "site_id": site_id,
            "text": session.doc.render(),
            "clock": session.doc.clock,
            "last_offset": session.last_offset,
            "nodes": [
                {
                    "id": n.node_id.to_list(),
                    "origin": n.origin_id.to_list(),
                    "val": n.value,
                    "deleted": n.is_deleted,
                }
                for n in session.doc._nodes[1:]
            ],
        }
        writer.write(encode_ws_text(json.dumps(snapshot)))
        await writer.drain()

        try:
            while not reader.at_eof():
                opcode, payload = await read_ws_frame(reader)
                if opcode == WS_OP_CLOSE:
                    writer.write(encode_ws_close())
                    await writer.drain()
                    break
                if opcode == WS_OP_PING:
                    writer.write(encode_ws_pong(payload))
                    await writer.drain()
                    continue
                if opcode != WS_OP_TEXT:
                    continue

                msg = json.loads(payload.decode("utf-8"))
                await self._dispatch_client_message(session, client, msg)

        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        except Exception as exc:
            logger.warning("WebSocket error for %s: %s", site_id, exc)
        finally:
            session.clients.discard(client)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _dispatch_client_message(
        self,
        session: TopicSession,
        client: ClientSession,
        msg: dict,
    ) -> None:
        """Translate Thick (crdt_native) or Thin (thin_index) message and publish to broker."""
        try:
            if client.mode == "crdt_native" and "crdt_op" in msg:
                # Option A: Thick client already generated the CRDT operation locally
                raw_op = json.dumps(msg["crdt_op"]).encode("utf-8")
                op = CRDTOperation.from_bytes(raw_op)
                await session.publish_operation(op)

            elif msg.get("action") == "insert":
                # Option B: Thin client sends cursor index + single character
                pos = int(msg["pos"])
                char = str(msg["char"])
                origin_id = session.doc._origin_for_insert_pos(pos)
                session.doc.clock += 1
                node_id = NodeID(clock=session.doc.clock, site_id=client.site_id)
                op = CRDTOperation(
                    op_type=OpType.INSERT,
                    node_id=node_id,
                    origin_id=origin_id,
                    value=char,
                )
                await session.publish_operation(op)

            elif msg.get("action") == "delete":
                # Option B: Thin client sends cursor index to delete
                pos = int(msg["pos"])
                internal_idx = session.doc._visible_to_internal_index(pos)
                target_id = session.doc._nodes[internal_idx].node_id
                op = CRDTOperation(op_type=OpType.DELETE, node_id=target_id)
                await session.publish_operation(op)

        except ChronoCRDTError as exc:
            err = json.dumps({"type": "error", "message": str(exc)})
            client.writer.write(encode_ws_text(err))
            await client.writer.drain()

def main() -> None:
    """CLI entrypoint for launching the ChronoCRDT Hybrid Gateway."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    gateway = HybridGatewayServer()
    try:
        asyncio.run(gateway.serve_forever())
    except KeyboardInterrupt:
        logger.info("ChronoCRDT Hybrid Gateway stopped by user.")

if __name__ == "__main__":
    main()
