#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""hex_client_gui.py — графический интерфейс для hex_client.py.

Окно с полями адреса и двух портов, кнопкой подключения, живым hex-дампом
трафика, панелью отправки пакетов и строкой состояния по каждому порту.

    python hex_client_gui.py
"""

from __future__ import annotations

import queue
import sys
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, ttk
from typing import Optional

import hex_client as hc

APP_TITLE = "Hex-клиент: два порта"
POLL_MS = 80          # период выборки сообщений из очереди
MAX_LINES = 6000      # после этого старые строки обрезаются

MONO = ("Consolas", 9)
MONO_BIG = ("Consolas", 10)


class HexClientApp:
    """Всё состояние GUI и мост к потокам PortLink."""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title(APP_TITLE)
        self.root.geometry("1120x760")
        self.root.minsize(860, 560)

        self.links: dict[int, hc.PortLink] = {}
        self.log: Optional[hc.HexLog] = None
        self.queue: Optional[queue.Queue] = None
        self.running = False
        self._last_status = ("", "", "")

        # --- переменные -----------------------------------------------------
        self.var_host = tk.StringVar(value=hc.DEFAULT_HOST)
        self.var_port1 = tk.StringVar(value=str(hc.DEFAULT_PORT1))
        self.var_port2 = tk.StringVar(value=str(hc.DEFAULT_PORT2))
        self.var_file_log = tk.BooleanVar(value=True)
        self.var_log_path = tk.StringVar(value="hex_client_gui.log")
        self.var_reconnect = tk.BooleanVar(value=True)
        self.var_reconnect_s = tk.StringVar(value="5")
        self.var_send = tk.StringVar()
        self.var_target = tk.IntVar(value=1)
        self.var_autoscroll = tk.BooleanVar(value=True)
        self.var_status1 = tk.StringVar(value="P1: не подключён")
        self.var_status2 = tk.StringVar(value="P2: не подключён")
        self.var_total = tk.StringVar(value="")

        self._build_connection_panel()
        self._build_log_area()
        self._build_send_panel()
        self._build_status_bar()

        self.root.protocol("WM_DELETE_WINDOW", self._on_close)
        self.root.after(POLL_MS, self._poll)

    # ------------------------------------------------------------------
    # Построение интерфейса
    # ------------------------------------------------------------------
    def _build_connection_panel(self) -> None:
        frame = ttk.LabelFrame(self.root, text="Соединение", padding=10)
        frame.pack(fill="x", padx=10, pady=(10, 6))

        ttk.Label(frame, text="Адрес:").grid(row=0, column=0, sticky="w")
        host = ttk.Entry(frame, textvariable=self.var_host, width=22, font=MONO_BIG)
        host.grid(row=0, column=1, sticky="we", padx=(4, 12))

        ttk.Label(frame, text="Порт 1:").grid(row=0, column=2, sticky="w")
        port1 = ttk.Entry(frame, textvariable=self.var_port1, width=8, font=MONO_BIG)
        port1.grid(row=0, column=3, sticky="w", padx=(4, 12))

        ttk.Label(frame, text="Порт 2:").grid(row=0, column=4, sticky="w")
        port2 = ttk.Entry(frame, textvariable=self.var_port2, width=8, font=MONO_BIG)
        port2.grid(row=0, column=5, sticky="w", padx=(4, 12))

        self.btn_toggle = ttk.Button(frame, text="Подключиться", command=self._toggle)
        self.btn_toggle.grid(row=0, column=6, sticky="e", padx=(8, 0))

        ttk.Checkbutton(
            frame, text="Переподключаться", variable=self.var_reconnect
        ).grid(row=1, column=0, sticky="w", pady=(10, 0))
        ttk.Label(frame, text="пауза, с:").grid(row=1, column=2, sticky="w", pady=(10, 0))
        ttk.Spinbox(
            frame, from_=1, to=120, width=5, textvariable=self.var_reconnect_s
        ).grid(row=1, column=3, sticky="w", pady=(10, 0), padx=(4, 12))

        ttk.Checkbutton(
            frame, text="Журнал в файл", variable=self.var_file_log
        ).grid(row=1, column=4, sticky="w", pady=(10, 0))
        ttk.Entry(frame, textvariable=self.var_log_path, width=28, font=MONO).grid(
            row=1, column=5, sticky="we", pady=(10, 0), padx=(4, 4)
        )
        ttk.Button(frame, text="...", width=3, command=self._pick_log).grid(
            row=1, column=6, sticky="e", pady=(10, 0)
        )

        frame.columnconfigure(1, weight=1)
        frame.columnconfigure(5, weight=1)

    def _build_log_area(self) -> None:
        frame = ttk.Frame(self.root)
        frame.pack(fill="both", expand=True, padx=10, pady=4)

        self.text = tk.Text(
            frame,
            wrap="none",
            font=MONO,
            bg="#0f1419",
            fg="#c9d1d9",
            insertbackground="#c9d1d9",
            selectbackground="#264f78",
            relief="flat",
            padx=8,
            pady=6,
            state="disabled",
        )
        yscroll = ttk.Scrollbar(frame, orient="vertical", command=self.text.yview)
        xscroll = ttk.Scrollbar(frame, orient="horizontal", command=self.text.xview)
        self.text.configure(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)

        self.text.grid(row=0, column=0, sticky="nsew")
        yscroll.grid(row=0, column=1, sticky="ns")
        xscroll.grid(row=1, column=0, sticky="we")
        frame.rowconfigure(0, weight=1)
        frame.columnconfigure(0, weight=1)

        self.text.tag_configure("info", foreground="#c9d1d9")
        self.text.tag_configure("ok", foreground="#6fdc8c")
        self.text.tag_configure("err", foreground="#ff7b72")
        self.text.tag_configure("tx", foreground="#79c0ff")
        self.text.tag_configure("rx", foreground="#f2cc60")

    def _build_send_panel(self) -> None:
        frame = ttk.LabelFrame(self.root, text="Отправка", padding=8)
        frame.pack(fill="x", padx=10, pady=6)

        ttk.Label(frame, text="Hex:").grid(row=0, column=0, sticky="w")
        entry = ttk.Entry(frame, textvariable=self.var_send, font=MONO_BIG)
        entry.grid(row=0, column=1, sticky="we", padx=(4, 12))
        entry.bind("<Return>", lambda _e: self._send_hex())

        ttk.Radiobutton(
            frame, text="Порт 1", value=1, variable=self.var_target
        ).grid(row=0, column=2, padx=(0, 6))
        ttk.Radiobutton(
            frame, text="Порт 2", value=2, variable=self.var_target
        ).grid(row=0, column=3, padx=(0, 12))

        ttk.Button(frame, text="Отправить", command=self._send_hex).grid(
            row=0, column=4, padx=(0, 6)
        )
        ttk.Button(frame, text="Очистить лог", command=self._clear_log).grid(
            row=0, column=5, padx=(0, 12)
        )
        ttk.Checkbutton(
            frame, text="Автопрокрутка", variable=self.var_autoscroll
        ).grid(row=0, column=6, sticky="e")

        ttk.Label(
            frame,
            text="Пример: 48 65 6c 6c 6f 0d 0a — пробелы и запятые допустимы",
            foreground="#666",
        ).grid(row=1, column=0, columnspan=7, sticky="w", pady=(6, 0))

        frame.columnconfigure(1, weight=1)

    def _build_status_bar(self) -> None:
        bar = ttk.Frame(self.root, padding=(12, 4, 12, 8))
        bar.pack(fill="x")
        ttk.Label(bar, textvariable=self.var_status1, font=MONO).pack(side="left")
        ttk.Separator(bar, orient="vertical").pack(side="left", fill="y", padx=10)
        ttk.Label(bar, textvariable=self.var_status2, font=MONO).pack(side="left")
        ttk.Label(bar, textvariable=self.var_total, font=MONO).pack(side="right")

    # ------------------------------------------------------------------
    # Действия
    # ------------------------------------------------------------------
    def _pick_log(self) -> None:
        path = filedialog.asksaveasfilename(
            title="Файл журнала",
            defaultextension=".log",
            filetypes=[("Журнал", "*.log"), ("Все файлы", "*.*")],
            initialfile=Path(self.var_log_path.get()).name or "hex_client_gui.log",
        )
        if path:
            self.var_log_path.set(path)

    def _toggle(self) -> None:
        if self.running:
            self._disconnect()
        else:
            self._connect()

    def _read_ports(self) -> Optional[tuple[str, int, int]]:
        host = self.var_host.get().strip()
        if not host:
            messagebox.showerror(APP_TITLE, "Укажите адрес сервера.")
            return None
        try:
            port1 = int(self.var_port1.get())
            port2 = int(self.var_port2.get())
        except ValueError:
            messagebox.showerror(APP_TITLE, "Порты должны быть целыми числами.")
            return None
        for port in (port1, port2):
            if not 1 <= port <= 65535:
                messagebox.showerror(APP_TITLE, "Порт должен быть в диапазоне 1..65535.")
                return None
        return host, port1, port2

    def _connect(self) -> None:
        parsed = self._read_ports()
        if parsed is None:
            return
        host, port1, port2 = parsed

        log_path: Optional[Path] = None
        if self.var_file_log.get():
            raw = self.var_log_path.get().strip() or "hex_client_gui.log"
            log_path = Path(raw)

        try:
            reconnect = float(self.var_reconnect_s.get()) if self.var_reconnect.get() else 0.0
        except ValueError:
            reconnect = 5.0
        reconnect = max(0.0, min(reconnect, 3600.0))

        self.queue = queue.Queue()
        self.log = hc.HexLog(
            log_path, console=False, max_dump=4096, sink=self.queue.put
        )
        self.log.line(f"=== подключение: {host}, порты {port1} и {port2} ===")

        hc.STOP.clear()
        self.links = {
            1: hc.PortLink(1, host, port1, self.log, reconnect=reconnect),
            2: hc.PortLink(2, host, port2, self.log, reconnect=reconnect),
        }
        for link in self.links.values():
            link.start()

        self.running = True
        self.btn_toggle.configure(text="Отключиться")
        self._refresh_status()

    def _disconnect(self) -> None:
        if not self.running:
            return
        hc.STOP.set()
        for link in self.links.values():
            link.close()
        for link in self.links.values():
            link.join(2.0)

        if self.log is not None:
            self.log.line("=== Итог ===")
            for link in self.links.values():
                s = link.stats
                self.log.line(
                    f"  {link.tag}: принято {s.rx_bytes} байт / {s.rx_chunks} порций, "
                    f"отправлено {s.tx_bytes} байт / {s.tx_chunks} порций"
                )
            self.log.close()
        self.log = None
        self.links = {}
        self.running = False
        self.btn_toggle.configure(text="Подключиться")
        self._refresh_status()

    def _send_hex(self) -> None:
        text = self.var_send.get().strip()
        if not text:
            return
        try:
            data = hc.parse_hex(text)
        except ValueError as exc:
            messagebox.showerror(APP_TITLE, f"Некорректный hex: {exc}")
            return
        if not data:
            return
        if not self.running:
            messagebox.showwarning(APP_TITLE, "Сначала подключитесь.")
            return
        link = self.links.get(self.var_target.get())
        if link is not None:
            link.send(data, "отправлено из интерфейса")
        self.var_send.set("")

    def _clear_log(self) -> None:
        self.text.configure(state="normal")
        self.text.delete("1.0", "end")
        self.text.configure(state="disabled")

    # ------------------------------------------------------------------
    # Обмен с потоками
    # ------------------------------------------------------------------
    def _append(self, line: str) -> None:
        tag = "info"
        if "ПОДКЛЮЧЕНО" in line:
            tag = "ok"
        elif "ОТКЛЮЧЕНО" in line or "ошибка" in line.lower():
            tag = "err"
        elif "->" in line:
            tag = "tx"
        elif "<-" in line:
            tag = "rx"

        self.text.configure(state="normal")
        self.text.insert("end", line + "\n", tag)

        lines = int(self.text.index("end-1c").split(".")[0])
        if lines > MAX_LINES:
            self.text.delete("1.0", f"{lines - MAX_LINES + 1000}.0")
        if self.var_autoscroll.get():
            self.text.see("end")
        self.text.configure(state="disabled")

    def _poll(self) -> None:
        if self.queue is not None:
            try:
                for _ in range(400):
                    self._append(self.queue.get_nowait())
            except queue.Empty:
                pass
        self._refresh_status()
        self.root.after(POLL_MS, self._poll)

    def _refresh_status(self) -> None:
        if not self.running or not self.links:
            s1 = f"P1 {self.var_port1.get()}: ○ не подключён"
            s2 = f"P2 {self.var_port2.get()}: ○ не подключён"
            total = ""
        else:
            parts = []
            for idx in (1, 2):
                link = self.links.get(idx)
                if link is None:
                    parts.append(f"P{idx}: ○")
                    continue
                s = link.stats
                mark = "● подключён" if link.connected else "○ нет связи"
                parts.append(
                    f"P{idx} {link.port}: {mark} | принято {s.rx_bytes} Б | отправлено {s.tx_bytes} Б"
                )
            s1, s2 = parts
            total = "всего: rx {} Б / tx {} Б".format(
                sum(l.stats.rx_bytes for l in self.links.values()),
                sum(l.stats.tx_bytes for l in self.links.values()),
            )

        if (s1, s2, total) != self._last_status:
            self.var_status1.set(s1)
            self.var_status2.set(s2)
            self.var_total.set(total)
            self._last_status = (s1, s2, total)

    # ------------------------------------------------------------------
    def _on_close(self) -> None:
        try:
            self._disconnect()
        finally:
            self.root.destroy()


def main() -> None:
    root = tk.Tk()
    try:
        style = ttk.Style(root)
        if "vista" in style.theme_names():
            style.theme_use("vista")
    except tk.TclError:
        pass
    HexClientApp(root)
    root.mainloop()


if __name__ == "__main__":
    sys.exit(main())
