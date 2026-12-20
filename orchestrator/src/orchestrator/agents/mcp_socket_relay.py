"""A stdio <-> unix-socket byte relay, run as ``python -I <this file> <socket>``.

ZCode launches this as a per-invocation MCP server's stdio entry; the real
server was already started by orchestrator.agents.mcp_prestart and listens
on *socket*. See plans/zcode-harness-probe-2026-11.md §"MCP startup window".

It runs inside the agent's sandbox under ``-I``, so it imports only the
standard library and is never imported by orchestrator code. It pumps bytes
and never parses them.
"""

import contextlib
import os
import socket
import sys
import threading

CHUNK = 65536


def _pump_stdin(sock: socket.socket) -> None:
    try:
        while True:
            data = os.read(0, CHUNK)
            if not data:
                break
            sock.sendall(data)
    except OSError:
        pass
    finally:
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_WR)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        sys.stderr.write('usage: mcp_socket_relay.py <socket>\n')
        return 2
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.connect(argv[1])
    except OSError as exc:
        sys.stderr.write(f'mcp_socket_relay: cannot connect to {argv[1]}: {exc}\n')
        return 1
    threading.Thread(target=_pump_stdin, args=(sock,), daemon=True).start()
    try:
        while True:
            data = sock.recv(CHUNK)
            if not data:
                break
            _write_all(1, data)
    except OSError as exc:
        sys.stderr.write(f'mcp_socket_relay: {exc}\n')
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main(sys.argv))
