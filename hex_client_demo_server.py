#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Демо-сервер для проверки hex_client.py: слушает два порта и эхо-отвечает.

    python hex_client_demo_server.py                 # порты 7001 и 7002
    python hex_client_demo_server.py --port1 7501 --port2 7502
"""

from __future__ import annotations

import argparse
import socket
import threading


def serve(host: str, port: int) -> None:
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(5)
    print(f"[demo] слушаю {host}:{port}", flush=True)
    while True:
        conn, addr = srv.accept()
        threading.Thread(target=handle, args=(conn, port), daemon=True).start()


def handle(conn: socket.socket, port: int) -> None:
    with conn:
        conn.sendall(f"HELLO port {port}\r\n".encode("ascii"))
        while True:
            data = conn.recv(4096)
            if not data:
                break
            conn.sendall(b"ECHO:" + data)


def main() -> None:
    p = argparse.ArgumentParser(description="демо-сервер на двух портах")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port1", type=int, default=7001)
    p.add_argument("--port2", type=int, default=7002)
    args = p.parse_args()

    threading.Thread(target=serve, args=(args.host, args.port1), daemon=True).start()
    serve(args.host, args.port2)


if __name__ == "__main__":
    main()
