"""Theo dõi heartbeat các agent qua etcd + giữ "bức tranh chung" (Lab 3, bạn B).

server/server.py tự import file này:
    monitor = HeartbeatMonitor(etcd_host, etcd_port)
    monitor.start()                                  # 1 lần khi server khởi động
    monitor.update_metric(hostname, metric, value)   # mỗi khi nhận số liệu từ agent

Cơ chế:
    - Agent giữ key /monitor/heartbeat/<HOSTNAME> gắn lease TTL 5s.
      Agent chết -> không refresh -> etcd tự xóa key -> server nhận DeleteEvent -> dead.
    - start(): get_prefix để biết ai đang sống lúc server khởi động,
      rồi add_watch_prefix_callback để nghe Put (alive) / Delete (dead).
    - Luồng nền in bảng trạng thái mỗi 10s: hostname, trạng thái, lần cuối thấy, CPU, RAM.
"""
import json
import threading
import time
from datetime import datetime

import etcd3

KEY_PREFIX = "/monitor/heartbeat/"
REPORT_EVERY = 10  # giây


class HeartbeatMonitor:
    def __init__(self, etcd_host="etcd-0", etcd_port=2379, report_every=REPORT_EVERY):
        self.etcd = etcd3.client(host=etcd_host, port=etcd_port, timeout=3)
        self.report_every = report_every
        self.lock = threading.Lock()
        # hostname -> {"status": "alive"/"dead", "last_seen": float, "metrics": {metric: value}}
        self.nodes = {}
        self._watch_id = None
        self._stop = threading.Event()

    # ------------------------------------------------------------------
    def _node(self, host):
        return self.nodes.setdefault(host, {"status": "unknown", "last_seen": None, "metrics": {}})

    def _mark_alive(self, host, value_bytes):
        ts = time.time()
        try:
            ts = float(json.loads(value_bytes.decode("utf-8")).get("ts", ts))
        except Exception:
            pass
        with self.lock:
            node = self._node(host)
            was = node["status"]
            node["status"] = "alive"
            node["last_seen"] = ts
        if was != "alive":
            print(f"\n[+] Node {host} alive")

    def _mark_dead(self, host):
        with self.lock:
            self._node(host)["status"] = "dead"
        print(f"\n[-] Node {host} dead")

    # ------------------------------------------------------------------
    def start(self):
        # 1) Ai đang sống ngay lúc server khởi động
        for value, meta in self.etcd.get_prefix(KEY_PREFIX):
            host = meta.key.decode("utf-8")[len(KEY_PREFIX):]
            self._mark_alive(host, value)
        # 2) Theo dõi tiếp
        self._watch_id = self.etcd.add_watch_prefix_callback(KEY_PREFIX, self._on_event)
        # 3) Luồng in bức tranh chung
        threading.Thread(target=self._report_loop, daemon=True, name="hb-report").start()

    def _on_event(self, response):
        if isinstance(response, Exception):   # stream watch lỗi
            print(f"[heartbeat] WARNING: watch error: {response}")
            return
        for event in response.events:
            host = event.key.decode("utf-8")[len(KEY_PREFIX):]
            if isinstance(event, etcd3.events.PutEvent):
                self._mark_alive(host, event.value)
            elif isinstance(event, etcd3.events.DeleteEvent):
                self._mark_dead(host)

    def update_metric(self, hostname, metric, value):
        with self.lock:
            node = self._node(hostname)
            node["metrics"][metric] = value

    # ------------------------------------------------------------------
    def snapshot(self):
        with self.lock:
            return {h: {"status": n["status"], "last_seen": n["last_seen"], "metrics": dict(n["metrics"])}
                    for h, n in self.nodes.items()}

    def format_table(self):
        snap = self.snapshot()
        lines = [f"=== Global view {datetime.now().strftime('%H:%M:%S')} ===",
                 f"{'HOST':<12} {'STATUS':<8} {'LAST SEEN':<10} {'CPU%':>7} {'RAM%':>7}"]
        if not snap:
            lines.append("(chưa có agent nào)")
        for h in sorted(snap):
            n = snap[h]
            seen = datetime.fromtimestamp(n["last_seen"]).strftime("%H:%M:%S") if n["last_seen"] else "-"
            cpu, ram = n["metrics"].get("cpu"), n["metrics"].get("memory")
            cpu = f"{cpu:.1f}" if cpu is not None else "-"
            ram = f"{ram:.1f}" if ram is not None else "-"
            lines.append(f"{h:<12} {n['status']:<8} {seen:<10} {cpu:>7} {ram:>7}")
        return "\n".join(lines)

    def _report_loop(self):
        while not self._stop.wait(self.report_every):
            print("\n" + self.format_table())

    def stop(self):
        self._stop.set()
        if self._watch_id is not None:
            try:
                self.etcd.cancel_watch(self._watch_id)
            except Exception:
                pass
