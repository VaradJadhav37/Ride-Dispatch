"""Serve files over TCP with a fixed pool of workers."""

import argparse
import json
import math
import os
import queue
import socket
import threading
from contextlib import suppress
from pathlib import Path

from protocol import CHUNK_SIZE, ProtocolError, read_line, valid_filename


class Statistics:
    def __init__(self):
        self.lock = threading.Lock()
        self.counters = dict(active_transfers=0, completed_requests=0, bytes_transferred=0)

    def update(self, *, active=0, completed=0, sent=0):
        with self.lock:
            self.counters["active_transfers"] += active
            self.counters["completed_requests"] += completed
            self.counters["bytes_transferred"] += sent

    def snapshot(self):
        with self.lock:
            return self.counters.copy()


class FileServer:
    def __init__(self, host, port, shared_folder, worker_count=4,
                 queue_capacity=16, socket_timeout=10.0):
        self.folder = shared_folder.resolve(strict=True)
        if not self.folder.is_dir():
            raise ValueError("shared folder must be a directory")
        if worker_count < 1 or queue_capacity < 1:
            raise ValueError("workers and queue capacity must be positive")
        if not math.isfinite(socket_timeout) or socket_timeout <= 0:
            raise ValueError("timeout must be positive and finite")
        self.host, self.port = host, port
        self.bound_port = port
        self.worker_count = worker_count
        self.timeout = socket_timeout
        self.connections = queue.Queue(maxsize=queue_capacity)
        self.statistics = Statistics()
        self.ready = threading.Event()
        self.stopping = threading.Event()

    def serve_forever(self):
        workers = []
        try:
            with socket.socket() as listener:
                listener.bind((self.host, self.port))
                listener.listen()
                listener.settimeout(0.25)
                self.bound_port = listener.getsockname()[1]
                for number in range(self.worker_count):
                    worker = threading.Thread(
                        target=self.work, name=f"worker-{number + 1}", daemon=True
                    )
                    worker.start()
                    workers.append(worker)
                print(f"Serving {self.folder} on {self.host}:{self.bound_port}")
                self.ready.set()
                while not self.stopping.is_set():
                    try:
                        connection, _ = listener.accept()
                    except socket.timeout:
                        continue
                    try:
                        self.connections.put_nowait(connection)
                    except queue.Full:
                        with connection, suppress(OSError):
                            connection.settimeout(0.1)
                            connection.sendall(b"BUSY\n")
        finally:
            self.shutdown()
            # Drop waiting connections when stopping. Workers own active sockets.
            with suppress(queue.Empty):
                while True:
                    self.connections.get_nowait().close()
                    self.connections.task_done()
            for worker in workers:
                worker.join(timeout=self.timeout)

    def shutdown(self):
        self.stopping.set()

    def work(self):
        while not self.stopping.is_set():
            try:
                connection = self.connections.get(timeout=0.25)
            except queue.Empty:
                continue
            try:
                with connection:
                    connection.settimeout(self.timeout)
                    try:
                        self.handle(connection)
                    except ProtocolError as error:
                        # These errors occur before a success header is sent.
                        connection.sendall(f"ERROR {error}\n".encode())
            except OSError as error:
                print(f"{threading.current_thread().name}: {error}")
            finally:
                self.connections.task_done()

    def shared_file(self, name):
        if not valid_filename(name):
            return None
        try:
            path = (self.folder / name).resolve(strict=True)
            if path.is_relative_to(self.folder) and path.is_file():
                return path
        except (OSError, RuntimeError, ValueError):
            pass
        return None

    def handle(self, connection):
        try:
            command = read_line(connection)
        except socket.timeout as error:
            raise ProtocolError("request timed out") from error

        if command.startswith("GET "):
            self.send_file(connection, command[4:])
        elif command == "LIST":
            try:
                names = sorted(entry.name for entry in self.folder.iterdir()
                               if self.shared_file(entry.name) is not None)
            except OSError as error:
                raise ProtocolError("could not list shared folder") from error
            self.reply(connection, "".join(name + "\n" for name in names))
        elif command == "STATS":
            self.reply(connection, json.dumps(self.statistics.snapshot()) + "\n")
        else:
            raise ProtocolError("expected LIST, GET filename, or STATS")
        self.statistics.update(completed=1)

    @staticmethod
    def reply(connection, text):
        payload = text.encode()
        connection.sendall(f"OK {len(payload)}\n".encode() + payload)

    def send_file(self, connection, name):
        path = self.shared_file(name)
        if path is None:
            raise ProtocolError("invalid or unavailable filename")
        try:
            source = path.open("rb")
        except OSError as error:
            raise ProtocolError("file could not be opened") from error

        with source:
            remaining = os.fstat(source.fileno()).st_size
            connection.sendall(f"OK {remaining}\n".encode())
            if remaining == 0:
                return
            self.statistics.update(active=1)
            try:
                while remaining and not self.stopping.is_set():
                    chunk = source.read(min(CHUNK_SIZE, remaining))
                    if not chunk:
                        raise OSError("file ended during transfer")
                    connection.sendall(chunk)
                    self.statistics.update(sent=len(chunk))
                    remaining -= len(chunk)
            finally:
                self.statistics.update(active=-1)
        if remaining:
            raise OSError("transfer stopped during shutdown")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("shared_folder", type=Path)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--queue-capacity", type=int, default=16)
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()
    try:
        server = FileServer(args.host, args.port, args.shared_folder,
                            args.workers, args.queue_capacity, args.timeout)
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down.")
    except (OSError, ValueError) as error:
        parser.exit(1, f"Server: {error}\n")


if __name__ == "__main__":
    main()
