"""Cầu nối giữa gRPC server và Kafka (Lab 4).

Hai chiều:
  - publish(record):  mỗi bản ghi agent gửi lên -> produce JSON vào topic "monitor-data"
                      {"time": 1765000000, "hostname": "master", "metric": "cpu", "value": 12.5}
  - luồng consumer:   đọc topic "monitor-commands" (group.id=server-group, offset=latest)
                      {"hostname": "master", "command": "ping"}
                      -> gọi dispatch(hostname, command) để đẩy xuống đúng agent.

Kafka lỗi / chưa sẵn sàng thì chỉ in cảnh báo, không làm server chết.
"""
import json
import logging
import threading
import time

from confluent_kafka import Consumer, KafkaError, Producer

DATA_TOPIC = "monitor-data"
COMMAND_TOPIC = "monitor-commands"
GROUP_ID = "server-group"


class _ThrottledHandler(logging.Handler):
    """librdkafka in log lỗi kết nối hàng chục lần/giây khi Kafka chết hoặc /etc/hosts sai.
    Handler này in mỗi loại log tối đa 1 lần / 30 giây để console của server vẫn đọc được."""

    def __init__(self, interval=30):
        super().__init__(logging.WARNING)
        self.interval = interval
        self.last = {}

    def emit(self, record):
        msg = record.getMessage()
        key = msg.split(":")[0][:60]  # gom theo phần đầu thông điệp
        now = time.time()
        if now - self.last.get(key, 0) >= self.interval:
            self.last[key] = now
            print(f"[kafka] librdkafka: {msg[:200]} (lặp lại sẽ ẩn trong {self.interval}s)")


_kafka_logger = logging.getLogger("kafka_bridge.librdkafka")
_kafka_logger.setLevel(logging.WARNING)
_kafka_logger.addHandler(_ThrottledHandler())
_kafka_logger.propagate = False

_COMMON_CONF = {
    "reconnect.backoff.ms": 1000,      # Kafka chết: thử lại sau 1s, tăng dần tới 10s
    "reconnect.backoff.max.ms": 10000,
}


class KafkaBridge:
    def __init__(self, bootstrap, dispatch):
        """
        bootstrap: chuỗi "kafka-0:9092,kafka-1:9092"
        dispatch:  hàm dispatch(hostname, command) -> list hostname đã gửi được
                   (do server.py cung cấp, đẩy lệnh vào queue của agent)
        """
        self.bootstrap = bootstrap
        self.dispatch = dispatch
        self.stop_event = threading.Event()
        self.producer = None
        self.consumer_thread = None
        self._warned = set()  # tránh in cùng một cảnh báo liên tục
        self._delivery_failing = False

    # ------------------------------------------------------------------
    def start(self):
        self.producer = Producer({
            **_COMMON_CONF,
            "bootstrap.servers": self.bootstrap,
            "client.id": "monitor-server",
            "message.timeout.ms": 10000,   # quá 10s không gửi được thì báo lỗi qua callback
        }, logger=_kafka_logger)
        self.consumer_thread = threading.Thread(target=self._consume_commands, daemon=True)
        self.consumer_thread.start()
        print(f"[kafka] bridge started: produce -> '{DATA_TOPIC}', consume <- '{COMMAND_TOPIC}' ({self.bootstrap})")

    def stop(self):
        self.stop_event.set()
        if self.consumer_thread:
            self.consumer_thread.join(timeout=5)
        if self.producer:
            left = self.producer.flush(5)
            if left:
                print(f"[kafka] {left} message(s) not delivered before shutdown")

    def _warn_once(self, key, msg):
        if key not in self._warned:
            self._warned.add(key)
            print(f"[kafka] WARNING: {msg}")

    # ------------------------------------------------------------------
    # Chiều 1: agent -> server -> Kafka
    # ------------------------------------------------------------------
    def _on_delivery(self, err, msg):
        # Chỉ in khi trạng thái đổi (lỗi <-> bình thường) để không bị spam mỗi bản ghi
        if err is not None:
            if not self._delivery_failing:
                self._delivery_failing = True
                print(f"[kafka] WARNING: delivery to '{DATA_TOPIC}' failed: {err}")
        elif self._delivery_failing:
            self._delivery_failing = False
            print(f"[kafka] delivery to '{DATA_TOPIC}' recovered")

    def publish(self, record):
        """record: dict {"time", "hostname", "metric", "value"}"""
        if self.producer is None:
            return
        data = json.dumps(record).encode()
        try:
            # key = hostname: các bản ghi của cùng một máy vào cùng partition -> giữ đúng thứ tự
            self.producer.produce(DATA_TOPIC, value=data, key=record["hostname"].encode(),
                                  on_delivery=self._on_delivery)
        except BufferError:  # hàng đợi nội bộ đầy (Kafka chậm/chết) -> chờ một chút rồi thử lại
            self.producer.poll(0.5)
            try:
                self.producer.produce(DATA_TOPIC, value=data, key=record["hostname"].encode(),
                                      on_delivery=self._on_delivery)
            except BufferError:
                self._warn_once("buffer", "producer queue full, dropping records")
        except Exception as e:
            self._warn_once(f"produce:{type(e).__name__}", f"produce error: {e}")
        self.producer.poll(0)  # kích hoạt các callback giao nhận

    # ------------------------------------------------------------------
    # Chiều 2: Kafka -> server -> agent
    # ------------------------------------------------------------------
    def _consume_commands(self):
        consumer = Consumer({
            **_COMMON_CONF,
            "bootstrap.servers": self.bootstrap,
            "group.id": GROUP_ID,
            "auto.offset.reset": "latest",   # chỉ nhận lệnh mới, bỏ lệnh cũ tồn đọng
        }, logger=_kafka_logger)
        consumer.subscribe([COMMAND_TOPIC])
        try:
            while not self.stop_event.is_set():
                msg = consumer.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        self._warn_once(f"consume:{msg.error().code()}", f"consumer error: {msg.error()}")
                    continue
                self._handle_command(msg.value())
        except Exception as e:
            print(f"[kafka] consumer thread crashed: {e}")
        finally:
            consumer.close()

    def _handle_command(self, raw):
        try:
            cmd = json.loads(raw)
            hostname = cmd["hostname"]
            command = cmd["command"]
            if not isinstance(hostname, str) or not isinstance(command, str) or not command.strip():
                raise ValueError("hostname/command must be non-empty strings")
        except (ValueError, KeyError, TypeError) as e:
            print(f"[kafka] WARNING: bad command message {raw!r}: {e} -> skipped")
            return
        sent = self.dispatch(hostname, command)
        ts = time.strftime("%H:%M:%S")
        if sent:
            print(f"[{ts}] [kafka->agent] '{command}' -> {', '.join(sent)}")
        else:
            print(f"[{ts}] [kafka] WARNING: no connected agent '{hostname}', command '{command}' skipped")
