"""Zero-dependency Pure Python Terminal UI (TUI) Thin Client for ChronoCRDT.

Created by Osayande Collins Avan.
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import struct
import sys
import uuid

from chronocrdt.gateway.ws_protocol import (
    WS_OP_CLOSE,
    WS_OP_TEXT,
    read_ws_frame,
)

def _encode_masked_ws_text(message: str) -> bytes:
    """Encode a UTF-8 string into a masked RFC 6455 client-to-server text frame."""
    payload = message.encode("utf-8")
    length = len(payload)
    mask_key = os.urandom(4)
    first_byte = 0x80 | WS_OP_TEXT

    if length <= 125:
        header = struct.pack("!BB", first_byte, 0x80 | length)
    elif length <= 65535:
        header = struct.pack("!BBH", first_byte, 0x80 | 126, length)
    else:
        header = struct.pack("!BBQ", first_byte, 0x80 | 127, length)

    masked = bytes(payload[i] ^ mask_key[i % 4] for i in range(length))
    return header + mask_key + masked

class TerminalEditorClient:
    """Interactive ANSI terminal editor running as a Thin Client over WebSockets."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 8080,
        topic: str = "default-doc",
        site_id: str | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.topic = topic
        self.site_id = site_id or f"tui-{uuid.uuid4().hex[:4]}"

        self.text: str = ""
        self.cursor: int = 0
        self.clock: int = 0
        self.last_offset: int = -1
        self.status: str = "Connecting..."
        self._writer: asyncio.StreamWriter | None = None
        self._running: bool = True

    def _render_screen(self) -> None:
        """Draw the TUI header, live document view, and status footer in place."""
        if os.name == "nt":
            os.system("")

        # Clear scrollback + viewport, move home, and hide native cursor to prevent flicker
        sys.stdout.write("\033[?25l\033[3J\033[2J\033[H")
        sys.stdout.write(
            "\033[1;36m=== ChronoCRDT Terminal Studio (Thin Client) ===\033[0m\r\n"
        )
        sys.stdout.write(
            f"Author: Osayande Collins Avan | Site: \033[1;33m{self.site_id}\033[0m | "
            f"Topic: \033[1;32m{self.topic}\033[0m\r\n"
        )
        sys.stdout.write(
            f"Broker Offset: \033[1;35m{self.last_offset}\033[0m | "
            f"Lamport Clock: \033[1;35m{self.clock}\033[0m | "
            f"Status: {self.status}\r\n"
        )
        sys.stdout.write("-" * 72 + "\r\n\r\n")

        # Render document text with visible block cursor
        pos = max(0, min(self.cursor, len(self.text)))
        before = self.text[:pos]
        after = self.text[pos:]
        rendered_doc = f"{before}\033[7m \033[0m{after}"
        sys.stdout.write(rendered_doc + "\r\n\r\n")

        sys.stdout.write("-" * 72 + "\r\n")
        sys.stdout.write(
            "\033[90mType to insert | Backspace to delete | Left/Right arrows move cursor | Ctrl+C to quit\033[0m\r\n"
        )
        sys.stdout.flush()

    async def _send_json(self, data: dict) -> None:
        """Send a JSON command frame to the Hybrid Gateway."""
        if self._writer is None:
            return
        frame = _encode_masked_ws_text(json.dumps(data))
        self._writer.write(frame)
        await self._writer.drain()

    async def _receive_loop(self, reader: asyncio.StreamReader) -> None:
        """Listen for snapshot and commit events from the Gateway."""
        try:
            while self._running and not reader.at_eof():
                opcode, payload = await read_ws_frame(reader)
                if opcode == WS_OP_CLOSE:
                    self.status = "Disconnected by server"
                    self._running = False
                    self._render_screen()
                    break
                if opcode != WS_OP_TEXT:
                    continue

                event = json.loads(payload.decode("utf-8"))
                etype = event.get("type")

                if etype == "snapshot":
                    self.text = event.get("text", "")
                    self.clock = event.get("clock", 0)
                    self.last_offset = event.get("last_offset", -1)
                    self.cursor = len(self.text)
                    self.status = "Synced (Snapshot)"
                    self._render_screen()

                elif etype == "commit":
                    old_len = len(self.text)
                    self.text = event.get("text", "")
                    self.clock = event.get("clock", self.clock)
                    self.last_offset = event.get("offset", self.last_offset)
                    delta = len(self.text) - old_len
                    self.cursor = max(0, min(len(self.text), self.cursor + delta))
                    self.status = f"Committed @ offset {self.last_offset}"
                    self._render_screen()

                elif etype == "error":
                    self.status = f"Error: {event.get('message')}"
                    self._render_screen()
        except Exception as exc:
            if self._running:
                self.status = f"Connection lost: {exc}"
                self._running = False
                self._render_screen()

    async def _keyboard_loop(self) -> None:
        """Read non-blocking keystrokes on Windows (msvcrt) or POSIX."""
        if os.name == "nt":
            import msvcrt

            while self._running:
                if msvcrt.kbhit():
                    ch = msvcrt.getwch()
                    if ch == "\x03":  # Ctrl+C
                        self._running = False
                        break
                    elif ch in ("\x00", "\xe0"):  # Extended arrow key prefix
                        ext = msvcrt.getwch()
                        if ext == "K":  # Left arrow
                            self.cursor = max(0, self.cursor - 1)
                            self._render_screen()
                        elif ext == "M":  # Right arrow
                            self.cursor = min(len(self.text), self.cursor + 1)
                            self._render_screen()
                    elif ch == "\x08":  # Backspace
                        if self.cursor > 0:
                            del_pos = self.cursor - 1
                            self.cursor = del_pos
                            await self._send_json({"action": "delete", "pos": del_pos})
                    elif ch == "\r":  # Enter -> newline
                        await self._send_json(
                            {"action": "insert", "pos": self.cursor, "char": "\n"}
                        )
                    elif ch.isprintable():
                        await self._send_json(
                            {"action": "insert", "pos": self.cursor, "char": ch}
                        )
                await asyncio.sleep(0.015)
        else:
            import termios
            import tty

            fd = sys.stdin.fileno()
            old_settings = termios.tcgetattr(fd)
            try:
                tty.setraw(fd)
                loop = asyncio.get_running_loop()
                while self._running:
                    ch = await loop.run_in_executor(None, sys.stdin.read, 1)
                    if ch == "\x03":
                        self._running = False
                        break
                    elif ch == "\x7f":  # Backspace
                        if self.cursor > 0:
                            del_pos = self.cursor - 1
                            self.cursor = del_pos
                            await self._send_json({"action": "delete", "pos": del_pos})
                    elif ch == "\r":
                        await self._send_json(
                            {"action": "insert", "pos": self.cursor, "char": "\n"}
                        )
                    elif ch.isprintable():
                        await self._send_json(
                            {"action": "insert", "pos": self.cursor, "char": ch}
                        )
            finally:
                termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)

    async def run(self) -> None:
        """Connect to the Hybrid Gateway over WebSocket and start interactive loops."""
        reader, writer = await asyncio.open_connection(self.host, self.port)
        self._writer = writer

        ws_key = base64.b64encode(os.urandom(16)).decode("ascii")
        path = f"/ws?topic={self.topic}&mode=thin_index&site={self.site_id}"
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {self.host}:{self.port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {ws_key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        ).encode("ascii")
        writer.write(req)
        await writer.drain()

        resp = await reader.readuntil(b"\r\n\r\n")
        if b"101 Switching Protocols" not in resp:
            raise RuntimeError(f"WebSocket handshake failed: {resp!r}")

        self._render_screen()
        await asyncio.gather(
            self._receive_loop(reader),
            self._keyboard_loop(),
        )
        writer.close()
        await writer.wait_closed()

def main() -> None:
    """CLI entrypoint for launching the ChronoCRDT Terminal UI."""
    topic = sys.argv[1] if len(sys.argv) > 1 else "default-doc"
    client = TerminalEditorClient(topic=topic)
    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        pass
    finally:
        # Restore native terminal cursor on exit
        sys.stdout.write("\033[?25h\r\nExited ChronoCRDT TUI.\r\n")
        sys.stdout.flush()

if __name__ == "__main__":
    main()
