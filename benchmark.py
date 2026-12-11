"""Repeatable localhost comparison of server worker counts."""

from __future__ import annotations

import argparse
import socket
import statistics
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from protocol import CHUNK_SIZE, read_response_header
from server import FileServer


def download_once(port: int, filename: str, expected_size: int) -> None:
    with socket.create_connection(("127.0.0.1", port), timeout=10) as connection:
        connection.settimeout(10)
        connection.sendall(f"GET {filename}\n".encode())
        status, detail = read_response_header(connection)
        if status != "OK" or detail != expected_size:
            raise RuntimeError(f"unexpected response: {status} {detail}")
        received = 0
        while received < expected_size:
            chunk = connection.recv(min(CHUNK_SIZE, expected_size - received))
            if not chunk:
                raise RuntimeError("incomplete benchmark download")
            received += len(chunk)


def measure(folder: Path, workers: int, clients: int, trials: int) -> list[float]:
    server = FileServer("127.0.0.1", 0, folder, workers, clients + 2, 10)
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()
    if not server.ready.wait(3):
        raise RuntimeError("server did not start")
    size = (folder / "benchmark.bin").stat().st_size
    results: list[float] = []
    try:
        download_once(server.bound_port, "benchmark.bin", size)  # Warm the file cache.
        for _ in range(trials):
            started = time.perf_counter()
            with ThreadPoolExecutor(max_workers=clients) as pool:
                futures = [
                    pool.submit(download_once, server.bound_port, "benchmark.bin", size)
                    for _ in range(clients)
                ]
                for future in futures:
                    future.result()
            results.append(time.perf_counter() - started)
    finally:
        server.shutdown()
        server_thread.join(3)
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--clients", type=int, default=16)
    parser.add_argument("--file-mib", type=int, default=8)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--worker-counts", type=int, nargs="+", default=[1, 4])
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temporary:
        folder = Path(temporary)
        block = bytes(range(256)) * 4096  # One MiB of deterministic binary data.
        (folder / "benchmark.bin").write_bytes(block * args.file_mib)
        print(f"Workload: {args.clients} clients x {args.file_mib} MiB, {args.trials} trials")
        for workers in args.worker_counts:
            samples = measure(folder, workers, args.clients, args.trials)
            formatted = ", ".join(f"{sample:.3f}s" for sample in samples)
            print(f"{workers} worker(s): {formatted}; median {statistics.median(samples):.3f}s")


if __name__ == "__main__":
    main()
