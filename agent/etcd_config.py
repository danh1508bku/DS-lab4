"""Config động từ etcd + heartbeat cho agent (Lab 3, bạn B).

ConfigStore
    - Đọc /monitor/config/<HOSTNAME> lúc khởi động (chưa có key -> dùng DEFAULT_CONFIG).
    - Watch key: có thay đổi thì parse JSON, trộn với mặc định, ghi dưới khóa ghi.
      JSON sai / không phải object -> giữ config cũ, in cảnh báo.
      Xóa key -> quay về mặc định.
    - get(): trả BẢN SAO config, đọc dưới khóa đọc (gọi được từ nhiều luồng).
    - on_change(fn): đăng ký hàm fn(old, new) gọi sau mỗi lần config đổi
      (agent dùng để PluginManager.reload()).

Heartbeat
    - Luồng nền: lease TTL 5s, put /monitor/heartbeat/<HOSTNAME> = {"status":"alive","ts":...},
      refresh mỗi 2.5s. stop() -> revoke lease, key bị xóa ngay.
    - Mất kết nối etcd: in cảnh báo, thử tạo lease mới, agent không chết.

Dùng:
    store = ConfigStore(etcd_client, hostname); store.start()
    hb = Heartbeat(etcd_client, hostname); hb.start()
    cfg = store.get()
    ...
    hb.stop(); store.stop()
"""
import copy
import json
import threading
import time

from agent.rwlock import ReadWriteLock

DEFAULT_CONFIG = {
    "interval": 5,
    "metrics": ["cpu", "memory", "disk read", "disk write", "net in", "net out"],
    "plugins": [],
}

CONFIG_PREFIX = "/monitor/config/"
HEARTBEAT_PREFIX = "/monitor/heartbeat/"
LEASE_TTL = 5


def merge_with_default(raw: dict) -> dict:
    """Trộn config mới với mặc định: thiếu khóa nào giữ mặc định (tương thích ngược).
    Khóa lạ (vd. "thresholds", "dedup_tolerance" cho plugin) vẫn giữ lại."""
    cfg = copy.deepcopy(DEFAULT_CONFIG)
    cfg.update(raw)
    # Kiểm tra kiểu cho 3 khóa agent tự dùng; sai kiểu thì giữ mặc định
    try:
        cfg["interval"] = float(cfg["interval"])
        if cfg["interval"] <= 0:
            raise ValueError
    except (TypeError, ValueError):
        print(f"[config] WARNING: interval không hợp lệ ({raw.get('interval')!r}) -> dùng {DEFAULT_CONFIG['interval']}")
        cfg["interval"] = DEFAULT_CONFIG["interval"]
    for key in ("metrics", "plugins"):
        if not isinstance(cfg[key], list):
            print(f"[config] WARNING: '{key}' phải là list -> dùng mặc định")
            cfg[key] = copy.deepcopy(DEFAULT_CONFIG[key])
    return cfg


class ConfigStore:
    def __init__(self, etcd, hostname):
        self.etcd = etcd
        self.key = CONFIG_PREFIX + hostname
        self._lock = ReadWriteLock()
        self._config = copy.deepcopy(DEFAULT_CONFIG)
        self._callbacks = []
        self._watch_id = None

    # ---------------- đọc ----------------
    def get(self) -> dict:
        with self._lock.read():
            return copy.deepcopy(self._config)

    def on_change(self, fn):
        self._callbacks.append(fn)

    # ---------------- ghi ----------------
    def _apply(self, raw_bytes, source):
        """Parse giá trị từ etcd và cập nhật config. raw_bytes=None nghĩa là key bị xóa/chưa có."""
        if raw_bytes is None:
            new = copy.deepcopy(DEFAULT_CONFIG)
        else:
            try:
                raw = json.loads(raw_bytes.decode("utf-8"))
                if not isinstance(raw, dict):
                    raise ValueError("config phải là JSON object")
            except (ValueError, UnicodeDecodeError) as e:
                print(f"[config] WARNING: config {source} sai JSON ({e}) -> giữ config cũ")
                return
            new = merge_with_default(raw)

        with self._lock.write():
            old = self._config
            self._config = new
        print(f"[config] {source}: interval={new['interval']}, metrics={new['metrics']}, plugins={new['plugins']}")

        for fn in list(self._callbacks):
            try:
                fn(copy.deepcopy(old), copy.deepcopy(new))
            except Exception as e:
                print(f"[config] WARNING: callback lỗi: {e}")

    def start(self):
        """Đọc config lần đầu rồi bắt đầu watch. Lỗi kết nối -> chạy bằng mặc định."""
        try:
            value, _ = self.etcd.get(self.key)
            if value is None:
                print(f"[config] chưa có key {self.key} -> dùng config mặc định")
            self._apply(value, "initial")
        except Exception as e:
            print(f"[config] WARNING: không đọc được etcd ({e}) -> dùng config mặc định")
        try:
            self._watch_id = self.etcd.add_watch_callback(self.key, self._on_watch)
            print(f"[config] watching {self.key}")
        except Exception as e:
            print(f"[config] WARNING: không watch được {self.key}: {e}")

    def _on_watch(self, response):
        # etcd3 gọi callback với WatchResponse, hoặc với Exception khi stream lỗi
        if isinstance(response, Exception):
            print(f"[config] WARNING: watch error: {response}")
            return
        import etcd3
        for event in response.events:
            if isinstance(event, etcd3.events.PutEvent):
                self._apply(event.value, "updated")
            elif isinstance(event, etcd3.events.DeleteEvent):
                self._apply(None, "deleted -> default")

    def stop(self):
        if self._watch_id is not None:
            try:
                self.etcd.cancel_watch(self._watch_id)
            except Exception:
                pass


class Heartbeat:
    def __init__(self, etcd, hostname, ttl=LEASE_TTL):
        self.etcd = etcd
        self.key = HEARTBEAT_PREFIX + hostname
        self.ttl = ttl
        self.lease = None
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True, name="heartbeat")

    def start(self):
        self._thread.start()

    def _loop(self):
        warned = False
        while not self._stop.is_set():
            try:
                if self.lease is None:
                    self.lease = self.etcd.lease(self.ttl)
                    print(f"[heartbeat] lease {self.lease.id} TTL {self.ttl}s -> {self.key}")
                data = json.dumps({"status": "alive", "ts": time.time()})
                self.etcd.put(self.key, data, lease=self.lease)
                self.lease.refresh()
                warned = False
            except Exception as e:
                if not warned:
                    print(f"[heartbeat] WARNING: etcd lỗi ({e}) -> thử lại")
                    warned = True
                self.lease = None   # lease có thể đã hết hạn -> tạo lease mới lần sau
            self._stop.wait(self.ttl / 2)

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=self.ttl)
        if self.lease is not None:
            try:
                self.lease.revoke()   # xóa key ngay, server thấy dead ngay
                print("[heartbeat] lease revoked")
            except Exception:
                pass
