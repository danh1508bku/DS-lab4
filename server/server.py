"""Centralized gRPC server (Lab 2 + Lab 4): broker giữa các agent và Kafka.

Chạy từ THƯ MỤC GỐC của repo:
    python -m server.server

Biến môi trường:
    KAFKA_BOOTSTRAP   mặc định kafka-0:9092,kafka-1:9092
    ETCD_HOST         mặc định etcd-0      (truyền cho HeartbeatMonitor của bạn B)
    ETCD_PORT         mặc định 2379

Luồng:
    agent --gRPC SendMetrics--> server --produce--> Kafka "monitor-data"
    Kafka "monitor-commands" --consume--> server --gRPC CommandStream--> agent

Console (gõ khi server đang chạy, để debug khi chưa có app phân tích):
    list                         agent đang nối + số liệu mới nhất
    <hostname|all> <lệnh>        gửi lệnh trực tiếp, ví dụ:  master ping
    quiet                        bật/tắt in số liệu
    quit                         tắt server
"""
import os
import queue
import threading
import time
import uuid
from concurrent import futures
from datetime import datetime

import grpc

import monitor_pb2
import monitor_pb2_grpc
from server.kafka_bridge import KafkaBridge

# HeartbeatMonitor do bạn B viết (server/heartbeat_monitor.py).
# Chưa có file thì server vẫn chạy, chỉ không theo dõi heartbeat.
try:
    from server.heartbeat_monitor import HeartbeatMonitor
except ImportError as _e:
    HeartbeatMonitor = None
    _HB_IMPORT_ERROR = _e

GRPC_PORT = 50051
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-0:9092,kafka-1:9092")
ETCD_HOST = os.environ.get("ETCD_HOST", "etcd-0")
ETCD_PORT = int(os.environ.get("ETCD_PORT", "2379"))


class MonitorServicer(monitor_pb2_grpc.MonitorServicer):
    def __init__(self):
        self.lock = threading.Lock()
        self.queues = {}   # hostname -> queue.Queue[CommandRequest]: mỗi agent một hàng đợi lệnh
        self.latest = {}   # hostname -> {metric: (time, value)}
        self.verbose = True
        self.bridge = None      # KafkaBridge, gán trong main()
        self.heartbeat = None   # HeartbeatMonitor của bạn B, gán trong main()

    # ------------------------------------------------------------------
    # Unary: agent gửi số liệu lên -> Kafka + HeartbeatMonitor
    # ------------------------------------------------------------------
    def SendMetrics(self, request, context):
        for m in request.metrics:
            record = {"time": m.time, "hostname": m.hostname, "metric": m.metric, "value": m.value}
            if self.bridge:
                self.bridge.publish(record)
            if self.heartbeat:
                try:
                    self.heartbeat.update_metric(m.hostname, m.metric, m.value)
                except Exception as e:
                    print(f"[heartbeat] update_metric error: {e}")
            with self.lock:
                self.latest.setdefault(m.hostname, {})[m.metric] = (m.time, m.value)
        if self.verbose and request.metrics:
            m0 = request.metrics[0]
            ts = datetime.fromtimestamp(m0.time).strftime("%H:%M:%S")
            vals = " ".join(f"{m.metric.replace(' ', '_')}={m.value:.2f}" for m in request.metrics)
            print(f"[{ts}] {m0.hostname:<10} {vals}")
        return monitor_pb2.Ack(ok=True, message=f"received {len(request.metrics)} metrics")

    # ------------------------------------------------------------------
    # Bidirectional stream: mỗi agent giữ 1 stream; server đẩy lệnh xuống qua queue
    # ------------------------------------------------------------------
    def CommandStream(self, request_iterator, context):
        # Tin đầu tiên agent gửi là tin đăng ký, chứa hostname
        try:
            first = next(request_iterator)
        except StopIteration:
            return
        host = first.hostname
        q = queue.Queue()
        with self.lock:
            self.queues[host] = q
        print(f"\n[+] agent '{host}' connected ({context.peer()})")

        # Thread phụ: đọc kết quả thực thi lệnh mà agent gửi lên
        def read_responses():
            try:
                for resp in request_iterator:
                    status = "OK" if resp.success else "FAIL"
                    print(f"\n[{resp.hostname}] result of {resp.id[:8]} ({status}): {resp.output.rstrip()}")
            except grpc.RpcError:
                pass

        threading.Thread(target=read_responses, daemon=True).start()

        # Thread của RPC: lấy lệnh từ queue và yield xuống agent ngay khi có
        try:
            while context.is_active():
                try:
                    cmd = q.get(timeout=1.0)
                except queue.Empty:
                    continue
                yield cmd
        finally:
            with self.lock:
                if self.queues.get(host) is q:
                    del self.queues[host]
            print(f"\n[-] agent '{host}' disconnected")

    # ------------------------------------------------------------------
    # Đẩy lệnh vào queue của agent (dùng chung cho Kafka bridge và console)
    # ------------------------------------------------------------------
    def dispatch(self, hostname, command):
        """Trả về list "host(id)" đã gửi; list rỗng nếu không có agent nào khớp."""
        with self.lock:
            hosts = list(self.queues) if hostname == "all" else [hostname]
            sent = []
            for h in hosts:
                q = self.queues.get(h)
                if q is not None:
                    req = monitor_pb2.CommandRequest(id=uuid.uuid4().hex, command=command)
                    q.put(req)
                    sent.append(f"{h}({req.id[:8]})")
        return sent

    def list_agents(self):
        with self.lock:
            hosts = sorted(set(self.latest) | set(self.queues))
            if not hosts:
                print("No agents yet.")
            for h in hosts:
                state = "online" if h in self.queues else "offline"
                vals = " ".join(f"{k.replace(' ', '_')}={v[1]:.2f}" for k, v in sorted(self.latest.get(h, {}).items()))
                print(f"  {h:<12} {state:<8} {vals}")


def console(servicer, server):
    print(__doc__.split("Console (gõ khi server đang chạy, để debug khi chưa có app phân tích):")[1])
    while True:
        try:
            line = input("> ").strip()
        except (EOFError, KeyboardInterrupt):
            line = "quit"
        if not line:
            continue
        if line == "quit":
            server.stop(grace=1)
            break
        if line == "list":
            servicer.list_agents()
        elif line == "quiet":
            servicer.verbose = not servicer.verbose
            print("metric printing:", "on" if servicer.verbose else "off")
        else:
            parts = line.split(maxsplit=1)
            if len(parts) < 2:
                print("Usage: <hostname|all> <command>")
                continue
            sent = servicer.dispatch(parts[0], parts[1])
            print("sent to:", ", ".join(sent) if sent else "(no such online agent)")


def main():
    servicer = MonitorServicer()

    # 1) HeartbeatMonitor (bạn B): tạo và start() một lần khi server khởi động
    if HeartbeatMonitor is None:
        print(f"[heartbeat] server/heartbeat_monitor.py chưa có ({_HB_IMPORT_ERROR}) -> chạy không theo dõi heartbeat")
    else:
        try:
            servicer.heartbeat = HeartbeatMonitor(ETCD_HOST, ETCD_PORT)
            servicer.heartbeat.start()
            print(f"[heartbeat] monitor started (etcd {ETCD_HOST}:{ETCD_PORT})")
        except Exception as e:
            servicer.heartbeat = None
            print(f"[heartbeat] WARNING: cannot start HeartbeatMonitor: {e}")

    # 2) Kafka bridge: produce số liệu, consume lệnh
    bridge = KafkaBridge(KAFKA_BOOTSTRAP, servicer.dispatch)
    bridge.start()
    servicer.bridge = bridge

    # 3) gRPC server
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
    monitor_pb2_grpc.add_MonitorServicer_to_server(servicer, server)
    server.add_insecure_port(f"[::]:{GRPC_PORT}")
    server.start()
    print(f"gRPC server running on :{GRPC_PORT}")

    try:
        console(servicer, server)
    finally:
        bridge.stop()
        print("Server stopped.")


if __name__ == "__main__":
    main()
