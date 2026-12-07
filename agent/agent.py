"""Monitor agent (Lab 2 của bạn A + Lab 3/4 của bạn B: etcd heartbeat, config động, plugin).

Chạy từ THƯ MỤC GỐC của repo:
    python -m agent.agent
    GRPC_SERVER=master:50051 python -m agent.agent
    GRPC_SERVER=master:50051 AGENT_HOSTNAME=agent-3 python -m agent.agent

Biến môi trường:
    GRPC_SERVER     địa chỉ gRPC server (mặc định localhost:50051)
    AGENT_HOSTNAME  tên agent (mặc định socket.gethostname())
    ETCD_HOST       mặc định etcd-0
    ETCD_PORT       mặc định 2379

etcd (Lab 3):
    /monitor/config/<HOSTNAME>     config JSON {"interval", "metrics", "plugins"}; đổi là agent áp dụng ngay
    /monitor/heartbeat/<HOSTNAME>  heartbeat, lease TTL 5s, refresh mỗi 2.5s
Không nối được etcd: agent vẫn chạy với config mặc định (interval 5, đủ metric, không plugin).

Lệnh agent hiểu (server gửi xuống qua CommandStream):
    ping              -> trả "pong from <hostname>"
    pause / resume    -> tạm dừng / tiếp tục gửi số liệu
    exec <lệnh shell> -> chạy lệnh, gửi stdout/stderr về (timeout 10s)
"""
import argparse
import os
import queue
import socket
import subprocess
import threading
import time

import grpc

import monitor_pb2
import monitor_pb2_grpc
from agent.etcd_config import ConfigStore, Heartbeat, DEFAULT_CONFIG

try:
    import etcd3
except ImportError:
    etcd3 = None

# Plugin của bạn C; thiếu thì agent vẫn chạy, chỉ không có plugin
try:
    from plugin.manager import PluginManager
except ImportError as _e:
    PluginManager = None
    print(f"[plugin] plugin/manager.py không import được ({_e}) -> chạy không plugin")

ETCD_HOST = os.environ.get("ETCD_HOST", "etcd-0")
ETCD_PORT = int(os.environ.get("ETCD_PORT", "2379"))

# Tên metric thống nhất với config trong etcd (Lab 3/4)
ALL_METRICS = ["cpu", "memory", "disk read", "disk write", "net in", "net out"]


def sh(cmd, timeout=10):
    r = subprocess.run(cmd, shell=True, capture_output=True, text=True, timeout=timeout)
    return r.stdout.strip()


def to_float(s):
    try:
        return float(s.split()[0].replace(",", "."))
    except (ValueError, IndexError, AttributeError):
        return None


def default_iface():
    """Interface của default route, đọc từ /proc (không cần lệnh `ip`)."""
    with open("/proc/net/route") as f:
        for line in f.readlines()[1:]:
            parts = line.split()
            if parts[1] == "00000000":
                return parts[0]
    return "lo"


# =========================== COLLECT MODULE ===========================
def collect(hostname, iface, wanted=ALL_METRICS):
    """Thu thập số liệu bằng các lệnh của Lab 2, trả về list monitor_pb2.Metric."""
    now = int(time.time())
    v = {}
    if "memory" in wanted:
        v["memory"] = to_float(sh("free | awk '/^Mem:/ { printf(\"%.2f\\n\", $3/$2 * 100) }'"))
    if "cpu" in wanted:
        # Lệnh gốc của lab (awk '{print 100 - $8}') trả sai 100 khi idle = 100.0
        # (vì "ni,100.0 id" dính liền) -> tách theo dấu phẩy, lấy trường "id".
        v["cpu"] = to_float(sh(
            "top -bn2 -d 0.5 | awk -F',' '/Cpu\\(s\\)/ {for(i=1;i<=NF;i++) if($i ~ / id/) "
            "{gsub(/[^0-9.]/,\"\",$i); print 100-$i}}' | tail -1"))
    if "disk read" in wanted or "disk write" in wanted:
        # -y bỏ báo cáo "từ lúc boot"; đọc theo dòng tiêu đề Device thay vì NR>7
        io = sh("iostat -d -k -y 1 1 | awk '/^Device/ {f=1; next} f && NF {r+=$3; w+=$4} END {print r+0, w+0}'")
        if io:
            r, w = io.split()
            v["disk read"], v["disk write"] = float(r), float(w)
    if "net in" in wanted or "net out" in wanted:
        net = sh(f"ifstat -i {iface} 1 1 | awk 'NR>2 {{print $1, $2}}'")
        if net and len(net.split()) == 2:
            v["net in"], v["net out"] = (to_float(x) for x in net.split())
    return [monitor_pb2.Metric(time=now, hostname=hostname, metric=k, value=val)
            for k, val in v.items() if k in wanted and val is not None]


# =========================== AGENT ===========================
class Agent:
    def __init__(self, server, hostname, iface, config_store=None, plugins=None):
        self.server = server
        self.hostname = hostname
        self.iface = iface
        self.paused = False
        self.config = config_store   # ConfigStore (None = không có etcd -> dùng mặc định)
        self.plugins = plugins       # PluginManager (None = không plugin)

    def current_config(self):
        return self.config.get() if self.config else dict(DEFAULT_CONFIG)

    def apply_plugins(self, metrics):
        """Cho từng bản ghi qua PluginManager; bản ghi bị chặn (None) thì bỏ."""
        if not self.plugins:
            return metrics, 0
        out, blocked = [], 0
        for m in metrics:
            record = {"time": m.time, "hostname": m.hostname, "metric": m.metric, "value": m.value}
            record = self.plugins.process(record)
            if record is None:
                blocked += 1
            else:
                out.append(monitor_pb2.Metric(**record))
        return out, blocked

    # ---------- Vòng lặp gửi số liệu (chạy trên thread riêng) ----------
    def metrics_loop(self, stub, stop):
        while not stop.is_set():
            start = time.time()
            cfg = self.current_config()            # đọc dưới khóa đọc, lấy bản sao
            interval = cfg["interval"]
            if not self.paused:
                try:
                    metrics = collect(self.hostname, self.iface, cfg["metrics"])
                    metrics, blocked = self.apply_plugins(metrics)
                    note = f", {blocked} blocked by plugin" if blocked else ""
                    if metrics:
                        stub.SendMetrics(monitor_pb2.MetricBatch(metrics=metrics), timeout=5)
                        names = ",".join(m.metric for m in metrics)
                        print(f"[{time.strftime('%H:%M:%S')}] sent {len(metrics)} metrics ({names}){note}, interval={interval:g}s")
                    else:
                        print(f"[{time.strftime('%H:%M:%S')}] nothing to send{note}, interval={interval:g}s")
                except grpc.RpcError as e:
                    print("SendMetrics failed:", e.code())
                except Exception as e:  # lỗi khi chạy lệnh thu thập
                    print("collect failed:", e)
            stop.wait(max(0.5, interval - (time.time() - start)))

    # ---------- Thực thi một lệnh nhận từ server ----------
    def execute(self, req):
        parts = req.command.strip().split(maxsplit=1)
        if not parts:
            return False, "empty command"
        name, arg = parts[0], (parts[1] if len(parts) > 1 else "")
        try:
            if name == "ping":
                return True, f"pong from {self.hostname}"
            if name == "pause":
                self.paused = True
                return True, "metrics paused"
            if name == "resume":
                self.paused = False
                return True, "metrics resumed"
            if name == "exec":
                r = subprocess.run(arg, shell=True, capture_output=True, text=True, timeout=10)
                return r.returncode == 0, (r.stdout + r.stderr) or "(no output)"
            return False, f"unknown command: {name}"
        except Exception as e:
            return False, str(e)

    # ---------- Nhận lệnh từ server qua bidirectional stream ----------
    def command_loop(self, stub):
        outbox = queue.Queue()
        # Tin đầu tiên: đăng ký hostname với server
        outbox.put(monitor_pb2.CommandResponse(hostname=self.hostname))

        def requests():  # generator: mỗi yield là một message gửi LÊN server
            while True:
                item = outbox.get()
                if item is None:
                    return
                yield item

        try:
            for req in stub.CommandStream(requests()):  # mỗi vòng = một lệnh server gửi XUỐNG
                print(f"<- received command {req.id[:8]}: {req.command}")
                ok, out = self.execute(req)
                outbox.put(monitor_pb2.CommandResponse(
                    hostname=self.hostname, id=req.id, success=ok, output=out))
        finally:
            outbox.put(None)

    # ---------- Kết nối, chạy 2 luồng, tự kết nối lại khi mất server ----------
    def run(self):
        while True:
            conn_stop = threading.Event()
            try:
                with grpc.insecure_channel(self.server) as channel:
                    grpc.channel_ready_future(channel).result(timeout=5)
                    stub = monitor_pb2_grpc.MonitorStub(channel)
                    print(f"connected to {self.server} as '{self.hostname}' (iface {self.iface})")
                    t = threading.Thread(target=self.metrics_loop, args=(stub, conn_stop), daemon=True)
                    t.start()
                    try:
                        self.command_loop(stub)  # chặn tới khi stream đứt
                    finally:
                        conn_stop.set()
                        t.join(timeout=self.current_config()["interval"] + 5)
            except grpc.FutureTimeoutError:
                print(f"server {self.server} unavailable")
            except grpc.RpcError as e:
                print("connection lost:", e.code())
            print("reconnecting in 3s...")
            time.sleep(3)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--server", default=os.environ.get("GRPC_SERVER", "localhost:50051"))
    ap.add_argument("--name", default=os.environ.get("AGENT_HOSTNAME") or socket.gethostname())
    ap.add_argument("--iface", default=None)
    args = ap.parse_args()

    # ---- etcd: config động + heartbeat (Lab 3) ----
    store = heartbeat = None
    if etcd3 is None:
        print("[etcd] chưa cài etcd3 -> chạy config mặc định, không heartbeat")
    else:
        try:
            etcd = etcd3.client(host=ETCD_HOST, port=ETCD_PORT, timeout=3)
            etcd.status()   # thử kết nối
            print(f"[etcd] connected {ETCD_HOST}:{ETCD_PORT}")
            store = ConfigStore(etcd, args.name)
            store.start()
            heartbeat = Heartbeat(etcd, args.name)
            heartbeat.start()
        except Exception as e:
            print(f"[etcd] WARNING: không nối được {ETCD_HOST}:{ETCD_PORT} ({e}) -> config mặc định, không heartbeat")
            store = heartbeat = None

    # ---- plugin (Lab 4, code của bạn C) ----
    manager = None
    if PluginManager is not None:
        manager = PluginManager()
        cfg = store.get() if store else dict(DEFAULT_CONFIG)
        manager.load(cfg["plugins"], cfg)
        if store:
            def on_config_change(old, new):
                if old.get("plugins") != new.get("plugins"):
                    manager.reload(new["plugins"], new)
            store.on_change(on_config_change)

    agent = Agent(args.server, args.name, args.iface or default_iface(), store, manager)
    try:
        agent.run()
    except KeyboardInterrupt:
        print("stopping agent...")
    finally:
        if heartbeat:
            heartbeat.stop()
        if store:
            store.stop()
        if manager:
            manager.finalize_all()
        print("bye")


if __name__ == "__main__":
    main()
