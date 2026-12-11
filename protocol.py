"""Request lines and length-prefixed responses."""

from pathlib import Path

MAX_REQUEST_BYTES = 4096
CHUNK_SIZE = 64 * 1024


class ProtocolError(Exception):
    pass


def valid_filename(name):
    if name in {"", ".", ".."} or any(char in name for char in "/\\:\r\n\0"):
        return False
    try:
        return Path(name).name == name and len(name.encode()) <= MAX_REQUEST_BYTES - 4
    except UnicodeEncodeError:
        return False


def read_line(sock):
    # Read only the line. The next byte may already be part of a binary payload.
    line = bytearray()
    while True:
        byte = sock.recv(1)
        if byte == b"\n":
            try:
                return line.removesuffix(b"\r").decode("utf-8")
            except UnicodeDecodeError as error:
                raise ProtocolError("line is not valid UTF-8") from error
        if not byte:
            raise ProtocolError("connection closed before newline")
        line.extend(byte)
        if len(line) > MAX_REQUEST_BYTES:
            raise ProtocolError("request line too long")


def read_response_header(sock):
    header = read_line(sock)
    status, _, detail = header.partition(" ")
    if header == "BUSY" or (status == "ERROR" and detail):
        return status, detail
    if status == "OK" and detail.isascii() and detail.isdecimal():
        return status, int(detail)
    raise ProtocolError("invalid response header")


def payload_chunks(sock, length):
    remaining = length
    while remaining:
        chunk = sock.recv(min(CHUNK_SIZE, remaining))
        if not chunk:
            raise ProtocolError(f"incomplete payload: received {length - remaining} of {length} bytes")
        remaining -= len(chunk)
        yield chunk


def recv_exact(sock, length):
    return b"".join(payload_chunks(sock, length))
