"""Asynchronous TCP Pub/Sub Message Broker server for ChronoLog.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import logging
import struct
from pathlib import Path

from chronocrdt.broker.storage import LogRecord, SegmentLog
from chronocrdt.exceptions import ChronoCRDTError
from chronocrdt.protocol.constants import Command
from chronocrdt.protocol.frame import Frame

logger = logging.getLogger("chronolog.broker")


class TopicPartition:
    """Manages a single topic's durable SegmentLog and live subscriber queues."""

    def __init__(self, topic: str, data_dir: Path) -> None:
        self.topic: str = topic
        self.log: SegmentLog = SegmentLog(topic=topic, data_dir=data_dir)
        self._write_lock: asyncio.Lock = asyncio.Lock()
        self._subscribers: set[asyncio.Queue[LogRecord]] = set()

    async def publish(self, payload: bytes) -> LogRecord:
        """Persist a payload to disk and fan out the committed record to subscribers."""
        async with self._write_lock:
            record = await asyncio.to_thread(self.log.append, payload)

        # Fan out to active subscribers with bounded backpressure protection
        stale_queues: list[asyncio.Queue[LogRecord]] = []
        for queue in list(self._subscribers):
            try:
                queue.put_nowait(record)
            except asyncio.QueueFull:
                logger.warning(
                    "Subscriber queue full on topic %r; dropping slow consumer",
                    self.topic,
                )
                stale_queues.append(queue)

        for queue in stale_queues:
            self._subscribers.discard(queue)

        return record

    def register_subscriber(self, maxsize: int = 1024) -> asyncio.Queue[LogRecord]:
        """Create and register a bounded live delivery queue for a subscriber."""
        queue: asyncio.Queue[LogRecord] = asyncio.Queue(maxsize=maxsize)
        self._subscribers.add(queue)
        return queue

    def unregister_subscriber(self, queue: asyncio.Queue[LogRecord]) -> None:
        """Remove a subscriber queue on disconnect."""
        self._subscribers.discard(queue)

    def close(self) -> None:
        """Close the underlying segment log."""
        self.log.close()


class ChronoLogBroker:
    """High-concurrency TCP Pub/Sub broker backed by append-only segment logs."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9092,
        data_dir: Path | str = "data",
    ) -> None:
        self.host: str = host
        self.port: int = port
        self.data_dir: Path = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self._topics: dict[str, TopicPartition] = {}
        self._server: asyncio.AbstractServer | None = None

    def get_or_create_topic(self, topic: str) -> TopicPartition:
        """Return an existing TopicPartition or initialize one from disk."""
        partition = self._topics.get(topic)
        if partition is None:
            partition = TopicPartition(topic=topic, data_dir=self.data_dir)
            self._topics[topic] = partition
        return partition

    async def start(self) -> None:
        """Start listening for incoming binary TCP connections."""
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        addrs = ", ".join(str(sock.getsockname()) for sock in self._server.sockets)
        logger.info("ChronoLog Broker listening on %s (data_dir=%s)", addrs, self.data_dir)

    async def serve_forever(self) -> None:
        """Start the server and run until cancelled."""
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        """Shut down the TCP server and flush all topic logs cleanly."""
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for partition in self._topics.values():
            partition.close()
        self._topics.clear()

    async def _send_frame(self, writer: asyncio.StreamWriter, frame: Frame) -> None:
        """Encode and flush a binary frame over a TCP writer."""
        writer.write(frame.encode())
        await writer.drain()

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        """Handle a single client TCP connection lifecycle."""
        peer = writer.get_extra_info("peername")
        logger.debug("Client connected: %s", peer)
        stream_tasks: list[asyncio.Task[None]] = []

        try:
            while not reader.at_eof():
                try:
                    frame = await Frame.read_from_stream(reader)
                except asyncio.IncompleteReadError:
                    break
                except ChronoCRDTError as exc:
                    logger.warning("Protocol error from %s: %s", peer, exc)
                    err_frame = Frame(
                        command=Command.ERROR,
                        topic="",
                        payload=str(exc).encode("utf-8"),
                    )
                    await self._send_frame(writer, err_frame)
                    break

                if frame.command == Command.PING:
                    await self._send_frame(writer, Frame(command=Command.PONG))

                elif frame.command == Command.PUBLISH:
                    try:
                        partition = self.get_or_create_topic(frame.topic)
                        record = await partition.publish(frame.payload)
                        ack = Frame(
                            command=Command.ACK,
                            topic=frame.topic,
                            payload=struct.pack("!Q", record.offset),
                        )
                        await self._send_frame(writer, ack)
                    except ChronoCRDTError as exc:
                        err_frame = Frame(
                            command=Command.ERROR,
                            topic=frame.topic,
                            payload=str(exc).encode("utf-8"),
                        )
                        await self._send_frame(writer, err_frame)

                elif frame.command == Command.SUBSCRIBE:
                    start_offset = 0
                    if len(frame.payload) == 8:
                        (start_offset,) = struct.unpack("!Q", frame.payload)
                    elif len(frame.payload) != 0:
                        err_frame = Frame(
                            command=Command.ERROR,
                            topic=frame.topic,
                            payload=b"SUBSCRIBE payload must be empty or 8-byte uint64 offset",
                        )
                        await self._send_frame(writer, err_frame)
                        continue

                    try:
                        partition = self.get_or_create_topic(frame.topic)
                    except ChronoCRDTError as exc:
                        err_frame = Frame(
                            command=Command.ERROR,
                            topic=frame.topic,
                            payload=str(exc).encode("utf-8"),
                        )
                        await self._send_frame(writer, err_frame)
                        continue

                    task = asyncio.create_task(
                        self._stream_subscription(writer, partition, start_offset)
                    )
                    stream_tasks.append(task)

                elif frame.command == Command.ACK:
                    # Client offset acknowledgment received (extensible for consumer groups)
                    logger.debug("Received ACK on topic %r from %s", frame.topic, peer)

                else:
                    err_frame = Frame(
                        command=Command.ERROR,
                        topic=frame.topic,
                        payload=f"Unsupported command {frame.command}".encode("utf-8"),
                    )
                    await self._send_frame(writer, err_frame)

        except (ConnectionResetError, BrokenPipeError):
            logger.debug("Client disconnected abruptly: %s", peer)
        finally:
            for task in stream_tasks:
                task.cancel()
            if stream_tasks:
                await asyncio.gather(*stream_tasks, return_exceptions=True)
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
            logger.debug("Connection closed: %s", peer)

    async def _stream_subscription(
        self,
        writer: asyncio.StreamWriter,
        partition: TopicPartition,
        start_offset: int,
    ) -> None:
        """Replay historical records from `start_offset`, then stream live messages."""
        queue = partition.register_subscriber()
        last_sent_offset = start_offset - 1

        try:
            # Phase 1: Catch up from disk log
            cursor = max(0, start_offset)
            while True:
                batch = await asyncio.to_thread(partition.log.read_from, cursor, 500)
                if not batch:
                    break
                for record in batch:
                    deliver_payload = struct.pack("!Q", record.offset) + record.payload
                    frame = Frame(
                        command=Command.DELIVER,
                        topic=partition.topic,
                        payload=deliver_payload,
                    )
                    await self._send_frame(writer, frame)
                    last_sent_offset = record.offset
                cursor = last_sent_offset + 1

            # Phase 2: Stream live records from subscriber queue (deduplicating overlap)
            while True:
                record = await queue.get()
                if record.offset <= last_sent_offset:
                    continue
                deliver_payload = struct.pack("!Q", record.offset) + record.payload
                frame = Frame(
                    command=Command.DELIVER,
                    topic=partition.topic,
                    payload=deliver_payload,
                )
                await self._send_frame(writer, frame)
                last_sent_offset = record.offset

        except asyncio.CancelledError:
            raise
        except (ConnectionResetError, BrokenPipeError):
            pass
        finally:
            partition.unregister_subscriber(queue)


def main() -> None:
    """CLI entrypoint for launching the ChronoLog TCP Broker."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    broker = ChronoLogBroker()
    try:
        asyncio.run(broker.serve_forever())
    except KeyboardInterrupt:
        logger.info("ChronoLog Broker stopped by user.")


if __name__ == "__main__":
    main()
