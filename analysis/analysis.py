"""App phân tích (Lab 4, bạn C).

Đứng ở cuối hệ thống:
    Kafka "monitor-data"      --(đọc)-->  in số liệu ra màn hình
    gõ lệnh trên bàn phím      --(ghi)-->  Kafka "monitor-commands" --> server --> agent

Chạy từ THƯ MỤC GỐC repo (trên master, sau khi /etc/hosts có kafka-0, kafka-1):
    python -m analysis.analysis
    python -m analysis.analysis --from-beginning     # đọc cả dữ liệu cũ trong topic
    KAFKA_BOOTSTRAP=localhost:9092 python -m analysis.analysis   # test với Kafka local

Lệnh gõ khi app đang chạy:
    <hostname|all> <lệnh>    gửi lệnh cho agent, vd:  master ping   |  all pause  |  worker exec uptime
    table                    bảng số liệu mới nhất của từng máy
    quiet                    bật/tắt in từng bản ghi (bảng vẫn cập nhật)
    help                     xem lại hướng dẫn
    quit                     thoát (hoặc Ctrl+C)

Kết quả lệnh (vd. "pong from master") hiện ở console của SERVER, không hiện ở đây,
vì server không đẩy kết quả lệnh vào Kafka.
"""
import argparse
import json
import logging
import os
import threading
import time
from datetime import datetime

from confluent_kafka import Consumer, KafkaError, Producer

DATA_TOPIC = "monitor-data"
COMMAND_TOPIC = "monitor-commands"
GROUP_ID = "analysis-group"
STALE_AFTER = 15  # giây không nhận số liệu thì coi máy là "stale" trong bảng
METRIC_ORDER = ["cpu", "memory", "disk read", "disk write", "net in", "net out"]


# ----------------------------------------------------------------------
# Kafka chết / /etc/hosts sai thì librdkafka in lỗi liên tục.
# Handler này chỉ in mỗi loại lỗi tối đa 1 lần / 30 giây.
# ----------------------------------------------------------------------
class _ThrottledHandler(logging.Handler):
    def __init__(self, interval=30):
        super().__init__(logging.WARNING)
        self.interval = interval
        self.last = {}

    def emit(self, record):
        msg = record.getMessage()
        key = msg.split(":")[0][:60]
        now = time.time()
        if now - self.last.get(key, 0) >= self.interval:
            self.last[key] = now
            print(f"[kafka] {msg[:200]} (lặp lại sẽ ẩn trong {self.interval}s)")


_logger = logging.getLogger("analysis.librdkafka")
_logger.setLevel(logging.WARNING)
_logger.addHandler(_ThrottledHandler())
_logger.propagate = False


class AnalysisApp:
    def __init__(self, bootstrap, from_beginning=False):
        self.bootstrap = bootstrap
        self.offset_reset = "earliest" if from_beginning else "latest"
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.latest = {}   # hostname -> {metric: value}
        self.last_seen = {}  # hostname -> thời điểm nhận bản ghi gần nhất (giờ máy này)
        self.count = {}    # hostname -> số bản ghi đã nhận
        self.verbose = True
        self.producer = Producer({"bootstrap.servers": bootstrap, "client.id": "analysis-app",
                                  "message.timeout.ms": 10000}, logger=_logger)

    # ==================================================================
    # Chiều 1: đọc số liệu từ Kafka (chạy trên thread riêng)
    # ==================================================================
    def consume_loop(self):
        consumer = Consumer({
            "bootstrap.servers": self.bootstrap,
            "group.id": GROUP_ID,
            # latest: chỉ đọc số liệu mới; earliest: đọc lại từ đầu topic
            "auto.offset.reset": self.offset_reset,
        }, logger=_logger)
        consumer.subscribe([DATA_TOPIC])
        try:
            while not self.stop.is_set():
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"[kafka] consumer error: {msg.error()}")
                    continue
                self.handle_record(msg.value())
        except Exception as e:
            print(f"[kafka] consumer thread crashed: {e}")
        finally:
            consumer.close()

    def handle_record(self, raw):
        try:
            r = json.loads(raw)
            host, metric, value = r["hostname"], r["metric"], float(r["value"])
            ts = datetime.fromtimestamp(r.get("time", time.time())).strftime("%H:%M:%S")
        except (ValueError, KeyError, TypeError) as e:
            print(f"[analysis] WARNING: bad record {raw!r}: {e} -> skipped")
            return
        with self.lock:
            self.latest.setdefault(host, {})[metric] = value
            self.last_seen[host] = time.time()
            self.count[host] = self.count.get(host, 0) + 1
        if self.verbose:
            print(f"[{ts}] {host:<10} {metric:<10} = {value:.2f}")

    def print_table(self):
        with self.lock:
            if not self.latest:
                print("Chưa nhận được số liệu nào.")
                return
            header = f"{'hostname':<10} {'state':<6} {'records':>7}  " + \
                     "  ".join(f"{m:>10}" for m in METRIC_ORDER)
            print(header)
            print("-" * len(header))
            now = time.time()
            for host in sorted(self.latest):
                state = "stale" if now - self.last_seen[host] > STALE_AFTER else "ok"
                vals = "  ".join(
                    f"{self.latest[host][m]:>10.2f}" if m in self.latest[host] else f"{'-':>10}"
                    for m in METRIC_ORDER)
                print(f"{host:<10} {state:<6} {self.count[host]:>7}  {vals}")

    # ==================================================================
    # Chiều 2: gửi lệnh vào Kafka -> server -> agent
    # ==================================================================
    def send_command(self, hostname, command):
        payload = json.dumps({"hostname": hostname, "command": command}).encode()

        def on_delivery(err, msg):
            if err is not None:
                print(f"[analysis] gửi lệnh thất bại: {err}")
            else:
                print(f"[analysis] đã đưa lệnh '{command}' cho '{hostname}' vào '{COMMAND_TOPIC}'")

        self.producer.produce(COMMAND_TOPIC, value=payload, key=hostname.encode(),
                              on_delivery=on_delivery)
        self.producer.flush(5)  # chờ Kafka xác nhận, lệnh ít nên chờ luôn cho chắc

    # ==================================================================
    def run(self):
        print(__doc__.split("Lệnh gõ khi app đang chạy:")[1].split("Kết quả lệnh")[0])
        print(f"Kafka: {self.bootstrap} | đọc '{DATA_TOPIC}' ({self.offset_reset}) | "
              f"ghi '{COMMAND_TOPIC}'\n")
        t = threading.Thread(target=self.consume_loop, daemon=True)
        t.start()
        try:
            while True:
                try:
                    line = input().strip()
                except EOFError:
                    break
                if not line:
                    continue
                if line == "quit":
                    break
                if line == "help":
                    print(__doc__)
                elif line == "table":
                    self.print_table()
                elif line == "quiet":
                    self.verbose = not self.verbose
                    print("in từng bản ghi:", "BẬT" if self.verbose else "TẮT")
                else:
                    parts = line.split(maxsplit=1)
                    if len(parts) < 2:
                        print("Cú pháp: <hostname|all> <lệnh>   (vd: master ping)")
                        continue
                    self.send_command(parts[0], parts[1])
        except KeyboardInterrupt:
            pass
        finally:
            print("\nĐang thoát...")
            self.stop.set()
            t.join(timeout=5)
            self.producer.flush(5)
            self.print_table()
            print("Bye.")


def main():
    ap = argparse.ArgumentParser(description="App phân tích: đọc monitor-data, gửi lệnh vào monitor-commands")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka-0:9092,kafka-1:9092"))
    ap.add_argument("--from-beginning", action="store_true", help="đọc cả dữ liệu cũ trong topic")
    args = ap.parse_args()
    AnalysisApp(args.bootstrap, args.from_beginning).run()


if __name__ == "__main__":
    main()
