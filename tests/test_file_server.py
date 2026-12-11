from __future__ import annotations

import json
import socket
import struct
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

from client import execute, save_download
from protocol import ProtocolError, read_response_header, recv_exact
from server import FileServer


class RunningServer:
    def __init__(self, folder: Path, workers: int = 3, capacity: int = 8):
        self.server = FileServer(
            "127.0.0.1", 0, folder, workers, capacity, socket_timeout=1.5
        )
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self) -> FileServer:
        self.thread.start()
        if not self.server.ready.wait(3):
            raise RuntimeError("server did not start")
        return self.server

    def __exit__(self, *_args: object) -> None:
        self.server.shutdown()
        self.thread.join(4)


def request(server: FileServer, command: str) -> tuple[str, int | str, bytes]:
    with socket.create_connection(("127.0.0.1", server.bound_port), timeout=2) as sock:
        sock.settimeout(3)
        sock.sendall(command.encode("utf-8") + b"\n")
        status, detail = read_response_header(sock)
        payload = recv_exact(sock, int(detail)) if status == "OK" else b""
        return status, detail, payload


class FileServerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.shared = Path(self.temporary.name)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_binary_download_integrity_and_statistics(self) -> None:
        content = bytes(range(256)) * 1025 + b"\x00\xfftail"
        (self.shared / "binary file.dat").write_bytes(content)
        with RunningServer(self.shared) as server:
            status, length, payload = request(server, "GET binary file.dat")
            self.assertEqual((status, length, payload), ("OK", len(content), content))
            _, _, stats_payload = request(server, "STATS")
            stats = json.loads(stats_payload)
            self.assertEqual(stats["completed_requests"], 1)
            self.assertEqual(stats["bytes_transferred"], len(content))
            self.assertEqual(stats["active_transfers"], 0)

    def test_client_saves_long_filename_and_refuses_overwrite(self) -> None:
        name = "x" * 245 + ".bin"
        content = bytes(range(256)) * 300
        (self.shared / name).write_bytes(content)
        with RunningServer(self.shared) as server:
            args = SimpleNamespace(host="127.0.0.1", port=server.bound_port,
                                   timeout=3, destination=self.shared / "out")
            execute(args, f"GET {name}")
            with self.assertRaises(FileExistsError):
                execute(args, f"GET {name}")
            target = args.destination / name
            self.assertEqual(target.read_bytes(), content)
            self.assertEqual(list(args.destination.iterdir()), [target])

    def test_incomplete_download_removes_partial_file(self) -> None:
        receiver, sender = socket.socketpair()
        target = self.shared / "download.bin"
        with receiver, sender:
            sender.sendall(b"abc")
            sender.shutdown(socket.SHUT_WR)
            with self.assertRaises(ProtocolError):
                save_download(receiver, 5, target)
        self.assertEqual(list(self.shared.iterdir()), [])

    def test_fragmented_request_and_list_eligibility(self) -> None:
        (self.shared / "hello world.txt").write_text("hello", encoding="utf-8")
        (self.shared / "folder").mkdir()
        with RunningServer(self.shared) as server:
            with socket.create_connection(("127.0.0.1", server.bound_port)) as sock:
                for byte in b"LIST\n":
                    sock.sendall(bytes([byte]))
                status, length = read_response_header(sock)
                payload = recv_exact(sock, int(length))
            self.assertEqual(status, "OK")
            self.assertEqual(payload.decode(), "hello world.txt\n")

    def test_coalesced_header_does_not_consume_payload(self) -> None:
        left, right = socket.socketpair()
        try:
            right.sendall(b"OK 5\nhello")
            status, length = read_response_header(left)
            self.assertEqual((status, length), ("OK", 5))
            self.assertEqual(recv_exact(left, int(length)), b"hello")
        finally:
            left.close()
            right.close()

    def test_invalid_filenames_are_rejected(self) -> None:
        (self.shared / "safe.txt").write_text("safe", encoding="utf-8")
        with RunningServer(self.shared) as server:
            for name in ("../safe.txt", "sub/safe.txt", r"sub\safe.txt", ""):
                status, detail, _ = request(server, f"GET {name}")
                self.assertEqual(status, "ERROR")
                self.assertIn("filename", str(detail))

    def test_concurrent_requests(self) -> None:
        for number in range(6):
            (self.shared / f"file-{number}.txt").write_text(str(number) * 1000)
        with RunningServer(self.shared, workers=4, capacity=12) as server:
            commands = [f"GET file-{n % 6}.txt" for n in range(18)]
            with ThreadPoolExecutor(max_workers=8) as pool:
                results = list(pool.map(lambda command: request(server, command), commands))
            self.assertTrue(all(status == "OK" for status, _, _ in results))
            self.assertEqual(server.statistics.snapshot()["completed_requests"], 18)

    def test_queue_full_connection_receives_busy(self) -> None:
        with RunningServer(self.shared, workers=1, capacity=1) as server:
            first = socket.create_connection(("127.0.0.1", server.bound_port))
            first.sendall(b"LI")  # Occupy the only worker with an incomplete line.
            deadline = time.monotonic() + 2
            while server.connections.qsize() != 0 and time.monotonic() < deadline:
                time.sleep(0.01)
            second = socket.create_connection(("127.0.0.1", server.bound_port))
            second.sendall(b"ST")  # Fill the single queue slot.
            deadline = time.monotonic() + 2
            while server.connections.qsize() != 1 and time.monotonic() < deadline:
                time.sleep(0.01)
            with socket.create_connection(("127.0.0.1", server.bound_port)) as third:
                third.settimeout(2)
                self.assertEqual(third.recv(16), b"BUSY\n")
            first.close()
            second.close()

    def test_active_transfer_is_cleaned_up_after_failed_send(self) -> None:
        (self.shared / "large.bin").write_bytes(b"x" * (16 * 1024 * 1024))
        with RunningServer(self.shared, workers=1) as server:
            sock = socket.create_connection(("127.0.0.1", server.bound_port))
            sock.sendall(b"GET large.bin\n")
            status, _ = read_response_header(sock)
            self.assertEqual(status, "OK")
            # SO_LINGER with zero sends a TCP reset, forcing sendall() to fail.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            sock.close()
            deadline = time.monotonic() + 3
            snapshot = server.statistics.snapshot()
            while snapshot["active_transfers"] != 0 and time.monotonic() < deadline:
                time.sleep(0.02)
                snapshot = server.statistics.snapshot()
            self.assertEqual(snapshot["active_transfers"], 0)
            self.assertEqual(snapshot["completed_requests"], 0)


if __name__ == "__main__":
    unittest.main()
