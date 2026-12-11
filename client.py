"""Run LIST, GET filename, or STATS against the file server."""

import argparse
import os
import socket
import tempfile
from pathlib import Path

from protocol import ProtocolError, payload_chunks, read_response_header, recv_exact, valid_filename


def save_download(connection, length, target):
    target.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=".download-", suffix=".part", dir=target.parent)
    try:
        with os.fdopen(descriptor, "wb") as output:
            for chunk in payload_chunks(connection, length):
                output.write(chunk)
        # Linking publishes the complete file without replacing an existing target.
        os.link(temporary, target)
    finally:
        Path(temporary).unlink()
    print(f"Saved {length} bytes to {target}")


def execute(args, command):
    target = None
    if command.startswith("GET "):
        name = command[4:]
        if not valid_filename(name):
            raise ProtocolError("invalid filename")
        target = args.destination / name
        if target.exists() or target.is_symlink():
            raise FileExistsError(f"refusing to overwrite {target}")
    elif command not in {"LIST", "STATS"}:
        raise ProtocolError("use LIST, GET filename, or STATS")

    with socket.create_connection((args.host, args.port), timeout=args.timeout) as connection:
        connection.sendall(command.encode() + b"\n")
        status, detail = read_response_header(connection)
        if status != "OK":
            raise ProtocolError(f"{status} {detail}".rstrip())
        if target is None:
            print(recv_exact(connection, detail).decode("utf-8"), end="")
        else:
            save_download(connection, detail, target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", nargs="*", help="optional one-shot command")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--destination", type=Path, default=Path("downloads"))
    parser.add_argument("--timeout", type=float, default=10.0)
    args = parser.parse_args()

    if args.command:
        try:
            execute(args, " ".join(args.command))
        except (OSError, ProtocolError, ValueError) as error:
            parser.exit(1, f"Failed: {error}\n")
        return

    try:
        while (command := input("file-server> ")).strip():
            try:
                execute(args, command.lstrip())
            except (OSError, ProtocolError, ValueError) as error:
                print(f"Failed: {error}")
    except (EOFError, KeyboardInterrupt):
        print()


if __name__ == "__main__":
    main()
