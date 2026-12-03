#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""hex_client.py — TCP-клиент к одному адресу на двух портах с hex-журналом.

Скрипт подключается одновременно к двум портам одного хоста (адрес и порты
задаются заранее — константами ниже или через командную строку/JSON-конфиг)
и пишет в лог весь трафик: что отправлено и что получено, в виде hex-дампа
со смещениями и ASCII-колонкой.

Примеры:
    python hex_client.py
    python hex_client.py --host 192.168.1.50 --port1 7001 --port2 7002
    python hex_client.py --send1 50494e47 --duration 10
    python hex_client.py --config my_hex_client.json

Команды в консоли (когда stdin — терминал):
    1 <hex>   отправить байты в порт 1   (пример: 1 48 65 6c 6c 6f)
    2 <hex>   отправить байты в порт 2
    q         завершить работу
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import threading
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional

# ---------------------------------------------------------------------------
# Настройки по умолчанию — здесь «заранее» задаются адрес и два порта.
# При необходимости переопределяются флагами --host/--port1/--port2
# или JSON-конфигом (--config).
# ---------------------------------------------------------------------------
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT1 = 7001
DEFAULT_PORT2 = 7002
DEFAULT_LOG = "hex_client.log"
DEFAULT_CONFIG = "hex_client.json"

RECV_SIZE = 65536          # размер одного чтения из сокета
STOP = threading.Event()   # общий флаг завершения


# ---------------------------------------------------------------------------
# Hex-дамп
# ---------------------------------------------------------------------------
def hexdump(data: bytes, base_offset: int = 0, width: int = 16) -> str:
    """Классический hex-дамп: смещение, байты (по 8 в группе), ASCII."""
    lines = []
    for off in range(0, len(data), width):
        chunk = data[off:off + width]
        left = " ".join(f"{b:02x}" for b in chunk[:8])
        right = " ".join(f"{b:02x}" for b in chunk[8:])
        hexpart = f"{left:<23}  {right:<23}"
        ascii_part = "".join(chr(b) if 32 <= b < 127 else "." for b in chunk)
        lines.append(f"{base_offset + off:08x}  {hexpart}  |{ascii_part}|")
    return "\n".join(lines)


def parse_hex(text: str) -> bytes:
    """Разбирает hex-строку, допуская пробелы, запятые и 0x-префиксы."""
    cleaned = text.replace("0x", "").replace("0X", "")
    cleaned = "".join(cleaned.split()).replace(",", "")
    if len(cleaned) % 2:
        raise ValueError("нечётное количество hex-символов")
    return bytes.fromhex(cleaned)


# ---------------------------------------------------------------------------
# Журнал
# ---------------------------------------------------------------------------
class HexLog:
    """Потокобезопасный лог: файл + (опционально) консоль и приёмник строк.

    ``sink`` — колбэк для графического интерфейса: получает уже
    отформатированную строку с меткой времени.
    """

    def __init__(
        self,
        path: Optional[Path],
        console: bool,
        max_dump: int,
        sink: Optional[Callable[[str], None]] = None,
    ) -> None:
        self._lock = threading.Lock()
        self._fh = None
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._fh = open(path, "a", encoding="utf-8", newline="\n")
        self.console = console
        self.max_dump = max_dump
        self.sink = sink

    def line(self, text: str) -> None:
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        out = f"{stamp} {text}"
        with self._lock:
            if self._fh is not None:
                self._fh.write(out + "\n")
                self._fh.flush()
            if self.console:
                try:
                    print(out, flush=True)
                except OSError:
                    # консоль может быть перенаправлена/закрыта — не падаем
                    self.console = False
            if self.sink is not None:
                try:
                    self.sink(out)
                except Exception:  # приёмник не должен ронять обмен
                    self.sink = None

    def chunk(self, tag: str, arrow: str, data: bytes, offset: int) -> None:
        """Пишет заголовок порции и её hex-дамп."""
        visible = data[: self.max_dump]
        dump = hexdump(visible, offset)
        if len(visible) < len(data):
            dump += f"\n           ... ещё {len(data) - len(visible)} байт не показано"
        self.line(f"[{tag}] {arrow} {len(data)} байт (смещение {offset})\n{dump}")

    def close(self) -> None:
        with self._lock:
            if self._fh is not None:
                self._fh.close()
                self._fh = None


# ---------------------------------------------------------------------------
# Одно подключение (один порт)
# ---------------------------------------------------------------------------
@dataclass
class Stats:
    rx_bytes: int = 0
    rx_chunks: int = 0
    tx_bytes: int = 0
    tx_chunks: int = 0


class PortLink:
    """Подключение к одному порту: приём, отправка, переподключение."""

    def __init__(
        self,
        idx: int,
        host: str,
        port: int,
        log: HexLog,
        *,
        hello: bytes = b"",
        connect_timeout: float = 10.0,
        reconnect: float = 0.0,
        raw_dir: Optional[Path] = None,
    ) -> None:
        self.idx = idx
        self.host = host
        self.port = port
        self.tag = f"P{idx} {host}:{port}"
        self.log = log
        self.hello = hello
        self.connect_timeout = connect_timeout
        self.reconnect = reconnect
        self.stats = Stats()

        self._sock: Optional[socket.socket] = None
        self._sock_lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None
        self._rx_off = 0
        self._tx_off = 0

        self._raw_rx = None
        self._raw_tx = None
        if raw_dir is not None:
            raw_dir.mkdir(parents=True, exist_ok=True)
            self._raw_rx = open(raw_dir / f"p{idx}_rx.bin", "ab")
            self._raw_tx = open(raw_dir / f"p{idx}_tx.bin", "ab")

    # -- управление ---------------------------------------------------------
    @property
    def connected(self) -> bool:
        with self._sock_lock:
            return self._sock is not None

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self._run, name=f"port{self.idx}", daemon=True
        )
        self._thread.start()

    def close(self) -> None:
        with self._sock_lock:
            sock, self._sock = self._sock, None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        for fh in (self._raw_rx, self._raw_tx):
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass

    def join(self, timeout: float = 2.0) -> None:
        """Дожидается завершения рабочего потока (чтобы лог был дописан)."""
        if self._thread is not None:
            self._thread.join(timeout)

    # -- отправка -----------------------------------------------------------
    def send(self, data: bytes, note: str = "") -> bool:
        with self._sock_lock:
            sock = self._sock
        if sock is None:
            self.log.line(f"[{self.tag}] отправка невозможна: нет соединения")
            return False
        try:
            sock.sendall(data)
        except OSError as exc:
            self.log.line(f"[{self.tag}] ошибка отправки: {exc}")
            return False

        self.stats.tx_bytes += len(data)
        self.stats.tx_chunks += 1
        if note:
            self.log.line(f"[{self.tag}] -> {note}")
        self.log.chunk(self.tag, "->", data, self._tx_off)
        self._tx_off += len(data)
        if self._raw_tx is not None:
            self._raw_tx.write(data)
            self._raw_tx.flush()
        return True

    # -- цикл работы --------------------------------------------------------
    def _run(self) -> None:
        attempt = 0
        while not STOP.is_set():
            attempt += 1
            if attempt > 1:
                self.log.line(f"[{self.tag}] попытка подключения №{attempt}")
            try:
                self._session()
            except OSError as exc:
                if not STOP.is_set():
                    self.log.line(f"[{self.tag}] ошибка соединения: {exc}")
            finally:
                with self._sock_lock:
                    self._sock = None

            if STOP.is_set() or self.reconnect <= 0:
                break
            self.log.line(f"[{self.tag}] переподключение через {self.reconnect:g} с")
            if STOP.wait(self.reconnect):
                break

    def _session(self) -> None:
        sock = socket.create_connection(
            (self.host, self.port), timeout=self.connect_timeout
        )
        sock.settimeout(None)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass

        with self._sock_lock:
            self._sock = sock
        local = sock.getsockname()
        peer = sock.getpeername()
        self.log.line(
            f"[{self.tag}] ПОДКЛЮЧЕНО {local[0]}:{local[1]} -> {peer[0]}:{peer[1]}"
        )

        if self.hello:
            self.send(self.hello, "приветствие при подключении")

        try:
            while not STOP.is_set():
                data = sock.recv(RECV_SIZE)
                if not data:
                    self.log.line(f"[{self.tag}] соединение закрыто удалённой стороной")
                    break
                self.stats.rx_bytes += len(data)
                self.stats.rx_chunks += 1
                self.log.chunk(self.tag, "<-", data, self._rx_off)
                self._rx_off += len(data)
                if self._raw_rx is not None:
                    self._raw_rx.write(data)
                    self._raw_rx.flush()
        finally:
            with self._sock_lock:
                if self._sock is sock:
                    self._sock = None
            try:
                sock.close()
            except OSError:
                pass
            self.log.line(f"[{self.tag}] ОТКЛЮЧЕНО")


# ---------------------------------------------------------------------------
# Консольные команды
# ---------------------------------------------------------------------------
CONSOLE_HELP = (
    "Команды: '1 <hex>' / '2 <hex>' — отправить байты, 'q' — выход.\n"
    "Пример: 1 48 65 6c 6c 6f 0d 0a"
)


def console_loop(links: dict[int, PortLink]) -> None:
    print(CONSOLE_HELP, flush=True)
    for raw in sys.stdin:
        if STOP.is_set():
            break
        cmd = raw.strip()
        if not cmd:
            continue
        low = cmd.lower()
        if low in ("q", "quit", "exit", "выход"):
            STOP.set()
            break
        parts = cmd.split(None, 1)
        if len(parts) != 2 or parts[0] not in ("1", "2"):
            print(f"не понял команду: {cmd!r}", flush=True)
            continue
        link = links[int(parts[0])]
        try:
            payload = parse_hex(parts[1])
        except ValueError as exc:
            print(f"некорректный hex: {exc}", flush=True)
            continue
        if not payload:
            print("пустой пакет — пропущено", flush=True)
            continue
        link.send(payload, "отправлено из консоли")


# ---------------------------------------------------------------------------
# Настройки и точка входа
# ---------------------------------------------------------------------------
def load_config(path: Optional[Path]) -> dict:
    if path is None or not path.exists():
        return {}
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        print(f"не удалось прочитать конфиг {path}: {exc}", file=sys.stderr)
        return {}
    return data if isinstance(data, dict) else {}


def pick(value, cfg: dict, key: str, default):
    if value is not None:
        return value
    if cfg.get(key) is not None:
        return cfg[key]
    return default


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="TCP-клиент к одному адресу на двух портах с hex-логом",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--config", default=DEFAULT_CONFIG,
                   help="JSON-конфиг (host, port1, port2, log)")
    p.add_argument("--host", default=None, help="адрес сервера")
    p.add_argument("--port1", type=int, default=None, help="первый порт")
    p.add_argument("--port2", type=int, default=None, help="второй порт")
    p.add_argument("--log", default=None, help="файл журнала")
    p.add_argument("--send1", default="", help="hex-пакет в порт 1 сразу после подключения")
    p.add_argument("--send2", default="", help="hex-пакет в порт 2 сразу после подключения")
    p.add_argument("--raw-dir", default="", help="каталог для сырых дампов *.bin")
    p.add_argument("--max-dump", type=int, default=4096,
                   help="сколько байт печатать в одном дампе")
    p.add_argument("--reconnect", type=float, default=0.0,
                   help="пауза перед переподключением, с (0 — не переподключаться)")
    p.add_argument("--connect-timeout", type=float, default=10.0,
                   help="таймаут установки соединения, с")
    p.add_argument("--duration", type=float, default=0.0,
                   help="работать заданное время, с (0 — до Ctrl+C)")
    p.add_argument("--quiet", action="store_true",
                   help="не дублировать журнал в консоль")
    return p


def main(argv: list[str] | None = None) -> int:
    # Единая кодировка вывода: журнал и консоль не должны «рассыпаться»
    # на кириллице (Windows по умолчанию берёт кодовую страницу консоли).
    for stream in (sys.stdout, sys.stderr):
        try:
            stream.reconfigure(encoding="utf-8", errors="replace")
        except (AttributeError, ValueError, OSError):
            pass

    args = build_parser().parse_args(argv)
    cfg_path = Path(args.config) if args.config else None
    cfg = load_config(cfg_path) if cfg_path else {}

    host = pick(args.host, cfg, "host", DEFAULT_HOST)
    port1 = int(pick(args.port1, cfg, "port1", DEFAULT_PORT1))
    port2 = int(pick(args.port2, cfg, "port2", DEFAULT_PORT2))
    log_path = Path(pick(args.log, cfg, "log", DEFAULT_LOG))
    raw_dir = Path(args.raw_dir) if args.raw_dir else None

    for name, value in (("port1", port1), ("port2", port2)):
        if not 1 <= value <= 65535:
            print(f"ошибка: {name}={value} вне диапазона 1..65535", file=sys.stderr)
            return 2

    try:
        hello1 = parse_hex(args.send1) if args.send1 else b""
        hello2 = parse_hex(args.send2) if args.send2 else b""
    except ValueError as exc:
        print(f"ошибка в --send1/--send2: {exc}", file=sys.stderr)
        return 2

    log = HexLog(log_path, console=not args.quiet, max_dump=args.max_dump)
    log.line(
        f"=== hex_client: {host}, порты {port1} и {port2}; "
        f"журнал {log_path} ==="
    )

    links = {
        1: PortLink(1, host, port1, log, hello=hello1,
                    connect_timeout=args.connect_timeout,
                    reconnect=args.reconnect, raw_dir=raw_dir),
        2: PortLink(2, host, port2, log, hello=hello2,
                    connect_timeout=args.connect_timeout,
                    reconnect=args.reconnect, raw_dir=raw_dir),
    }
    for link in links.values():
        link.start()

    if args.duration > 0:
        threading.Timer(args.duration, STOP.set).start()

    console_thread = None
    if sys.stdin.isatty():
        console_thread = threading.Thread(
            target=console_loop, args=(links,), name="console", daemon=True
        )
        console_thread.start()

    try:
        while not STOP.is_set():
            STOP.wait(0.3)
    except KeyboardInterrupt:
        STOP.set()

    for link in links.values():
        link.close()
    for link in links.values():
        link.join(2.0)

    log.line("=== Итог ===")
    for link in links.values():
        s = link.stats
        log.line(
            f"  {link.tag}: принято {s.rx_bytes} байт / {s.rx_chunks} порций, "
            f"отправлено {s.tx_bytes} байт / {s.tx_chunks} порций"
        )
    log.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
