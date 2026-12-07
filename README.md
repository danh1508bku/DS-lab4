# Monitor tool – Hệ phân bố (CO3072), Lab 1–4

```
Agent --gRPC--> Server --Kafka "monitor-data"-----> App phân tích
Agent <--gRPC-- Server <--Kafka "monitor-commands"-- App phân tích
Agent <--etcd-- config /monitor/config/<HOSTNAME>, heartbeat /monitor/heartbeat/<HOSTNAME>
```

## Cấu trúc repo

| Đường dẫn | Ai viết | Nội dung |
|---|---|---|
| `monitor.proto`, `monitor_pb2.py`, `monitor_pb2_grpc.py` | A | Hợp đồng gRPC (Lab 2). 2 file pb2 đã sinh sẵn bằng grpcio-tools 1.48.2, **không sửa tay** |
| `server/server.py` | A | gRPC server, giữ stream của từng agent, gọi Kafka bridge và HeartbeatMonitor |
| `server/kafka_bridge.py` | A | Produce số liệu vào `monitor-data`, consume lệnh từ `monitor-commands` |
| `server/heartbeat_monitor.py` | B | `HeartbeatMonitor` (server tự import nếu file tồn tại) |
| `agent/agent.py` | A (Lab 2) → B mở rộng | Agent: thu thập, gửi số liệu, nhận lệnh |
| `agent/etcd_config.py`, `agent/rwlock.py` | B | Config động + khóa đọc-ghi |
| `plugin/`, `analysis/` | C | Khung plugin, các plugin, app phân tích |
| `deploy/` | A | `kafka.yaml`, `etcd.yaml`, `configs/*.json`, các script hỗ trợ |

**Mọi chương trình chạy từ THƯ MỤC GỐC repo bằng `python -m ...`** để `import monitor_pb2`, `import plugin.*` không lỗi.

## Cài đặt (trong venv Python 3.10)

```bash
source ~/dissys/bin/activate
pip install -r requirements.txt
sudo apt install -y sysstat ifstat          # iostat, ifstat cho agent
```

Sửa `monitor.proto` thì sinh lại pb2 (rồi commit cả 2 file pb2):
```bash
python -m grpc_tools.protoc -I . --python_out=. --grpc_python_out=. monitor.proto
```

## Hạ tầng (máy master, bạn A)

```bash
kubectl apply -f https://raw.githubusercontent.com/rancher/local-path-provisioner/master/deploy/local-path-storage.yaml   # nếu chưa có
kubectl create namespace kafka                      # nếu chưa có
kubectl apply -f deploy/kafka.yaml
kubectl apply -f deploy/etcd.yaml
bash deploy/create_topics.sh                        # tạo monitor-data, monitor-commands
sudo bash deploy/update_hosts.sh                    # ghi IP kafka-0, kafka-1, etcd-0 vào /etc/hosts
bash deploy/load_configs.sh                         # nạp deploy/configs/<HOST>.json vào /monitor/config/<HOST>
```
Worker không có `kubectl`: chép 3 dòng mà `update_hosts.sh` in ra vào `/etc/hosts` của worker.
Pod khởi động lại sẽ đổi IP → chạy lại `update_hosts.sh`.

## Chạy

```bash
# master, terminal 1
python -m server.server

# master, terminal 2
python -m agent.agent

# worker
GRPC_SERVER=master:50051 python -m agent.agent

# agent thứ 3 (trên master)
AGENT_HOSTNAME=agent-3 python -m agent.agent
```

| Biến môi trường | Mặc định | Dùng ở |
|---|---|---|
| `GRPC_SERVER` | `localhost:50051` | agent |
| `AGENT_HOSTNAME` | `socket.gethostname()` | agent |
| `KAFKA_BOOTSTRAP` | `kafka-0:9092,kafka-1:9092` | server, app phân tích |
| `ETCD_HOST` / `ETCD_PORT` | `etcd-0` / `2379` | server, agent |

Console của server (debug khi chưa có app phân tích): `list`, `<hostname|all> <lệnh>` (vd `master ping`), `quiet`, `quit`.

## Định dạng trên Kafka (hợp đồng chung)

`monitor-data` (server produce, key = hostname, mỗi metric một bản ghi):
```json
{"time": 1765000000, "hostname": "master", "metric": "cpu", "value": 12.5}
```
`monitor-commands` (app phân tích produce, server consume với `group.id=server-group`, `auto.offset.reset=latest`):
```json
{"hostname": "master", "command": "ping"}
```
`hostname` = `"all"` gửi cho mọi agent đang nối. Hostname không có agent nào nối, JSON sai, thiếu field → server in cảnh báo và bỏ qua.

Lệnh agent hiểu: `ping` (trả `pong from <host>`), `pause`, `resume`, `exec <lệnh shell>`.
Kết quả lệnh hiện ở console của server (`[master] result of ... (OK): pong from master`).

Tên metric thống nhất với config etcd: `cpu`, `memory`, `disk read`, `disk write`, `net in`, `net out`.

---

## Đọc code cho bạn B và bạn C (thay cho buổi giải thích)

### Agent (`agent/agent.py`)

- **Hostname lấy ở đâu:** hàm `main()`, dòng 178:
  `--name` mặc định = biến môi trường `AGENT_HOSTNAME`, không có thì `socket.gethostname()`.
  Giá trị lưu ở `self.hostname` (dòng 87), dùng cho mọi `Metric.hostname` và tin đăng ký stream.
- **Thu thập số liệu:** hàm `collect(hostname, iface, wanted)` dòng 57. Tham số `wanted` là danh sách
  metric cần lấy → chỗ để nối `config["metrics"]` từ etcd.
- **Vòng lặp gửi số liệu:** `Agent.metrics_loop()` dòng 93–105, chạy trên thread riêng.
  `collect()` → `stub.SendMetrics()` (dòng 99) → chờ `self.interval` giây.
  → Chỗ bạn B đọc `interval`/`metrics` từ config (dưới read lock) và chỗ gọi `PluginManager.process(record)` trước khi gửi.
- **Nhận lệnh từ server:** `Agent.command_loop()` dòng 130–149. Agent mở bidirectional stream
  `stub.CommandStream(requests())` (dòng 143): generator `requests()` gửi LÊN (tin đầu là đăng ký hostname,
  sau đó là kết quả lệnh), vòng `for req in ...` nhận lệnh XUỐNG rồi gọi `execute()` (dòng 108).
  Thêm lệnh mới thì sửa `execute()`.
- **Kết nối / tự nối lại:** `Agent.run()` dòng 152: mở channel, chạy `metrics_loop` trên thread,
  `command_loop` trên thread chính; stream đứt → đợi 3s rồi nối lại.

### Server (`server/server.py`)

- **Giữ stream của từng agent:** `MonitorServicer.CommandStream()` dòng 83.
  Đọc tin đầu tiên để biết hostname, tạo `queue.Queue()` riêng và lưu `self.queues[hostname] = q` (dòng 92).
  Thread của RPC lặp `q.get()` rồi `yield` lệnh xuống agent (dòng 113). Một thread phụ đọc kết quả agent gửi lên.
  Stream đứt → xóa hostname khỏi `self.queues`.
- **Gửi lệnh cho agent:** `MonitorServicer.dispatch(hostname, command)` dòng 123: bỏ `CommandRequest` vào queue
  của agent (`"all"` = mọi agent). Kafka bridge và console đều gọi hàm này.
- **Nhận số liệu:** `MonitorServicer.SendMetrics()` dòng 61: mỗi `Metric` → `bridge.publish(record)` (Kafka)
  và `heartbeat.update_metric(hostname, metric, value)` (HeartbeatMonitor của bạn B).
- **Khởi động:** `main()` dòng 173: tạo + `start()` HeartbeatMonitor (nếu `server/heartbeat_monitor.py` có),
  start Kafka bridge, start gRPC server cổng 50051.

### Kafka bridge (`server/kafka_bridge.py`)

- `publish(record)` (dòng 107): produce JSON vào `monitor-data`, key = hostname.
- `_consume_commands()` (dòng 130): thread đọc `monitor-commands`, `_handle_command()` (dòng 153) kiểm tra JSON rồi gọi `dispatch()`.
- Kafka chết / `/etc/hosts` sai: server vẫn chạy, chỉ in cảnh báo (log của librdkafka được gom, tối đa 1 dòng / 30s mỗi loại).

## Kiểm tra nhanh Kafka (máy master)

```bash
# xem dữ liệu vào topic
kubectl exec -it kafka-0 -n kafka -- /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic monitor-data
# gửi lệnh tay: dán {"hostname": "master", "command": "ping"} rồi Enter
kubectl exec -it kafka-0 -n kafka -- /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic monitor-commands
```
Lưu ý: consumer của server dùng `auto.offset.reset=latest` → lệnh gửi **trước** khi server khởi động xong (khoảng 5s đầu) sẽ bị bỏ qua.

---

## Plugin và app phân tích (bạn C)

### Plugin (`plugin/`)

| File | Nội dung |
|---|---|
| `plugin/base.py` | `BasePlugin`: `initialize(config)`, `run(record) -> dict \| None` (None = chặn), `finalize()` |
| `plugin/manager.py` | `PluginManager`: `load(paths, config)`, `reload(paths, config)`, `process(record)`, `finalize_all()`. Plugin lỗi chỉ bị bỏ qua, agent không chết |
| `plugin/dedup.py` | `DedupPlugin`: số liệu giống hệt lần gửi trước (theo hostname + metric) thì không gửi |
| `plugin/threshold.py` | `ThresholdPlugin`: in cảnh báo khi `cpu > 80`, `memory > 90` (đổi bằng khóa `"thresholds"` trong config) |
| `plugin/hello.py` | `HelloPlugin`: plugin đơn giản nhất theo đề, chỉ đếm bản ghi |
| `plugin/test_plugins.py` | Test không cần gRPC/etcd/Kafka: `python -m plugin.test_plugins` |

Khóa tùy chọn trong config etcd: `"dedup_tolerance"` (mặc định 0), `"dedup_max_skip"` (mặc định 0 = chặn mãi), `"thresholds"`.

**Gắn vào agent (bạn B), trong `metrics_loop()` trước `stub.SendMetrics()`:**
```python
from plugin.manager import PluginManager
manager = PluginManager()
manager.load(config["plugins"], config)          # lúc agent khởi động

metrics = []
for m in collect(self.hostname, self.iface, config["metrics"]):
    record = {"time": m.time, "hostname": m.hostname, "metric": m.metric, "value": m.value}
    record = manager.process(record)             # None = bị plugin chặn
    if record is not None:
        metrics.append(monitor_pb2.Metric(**record))
# metrics rỗng thì bỏ qua SendMetrics

manager.reload(new_config["plugins"], new_config)  # trong callback khi config etcd đổi
manager.finalize_all()                             # khi agent tắt
```

### App phân tích (`analysis/analysis.py`)

```bash
python -m analysis.analysis                    # trên master, sau khi update_hosts.sh
python -m analysis.analysis --from-beginning   # đọc cả dữ liệu cũ
```
Đọc `monitor-data` (`group.id=analysis-group`, `latest`), in mỗi bản ghi một dòng.
Gõ `<hostname|all> <lệnh>` (vd `master ping`) để gửi lệnh vào `monitor-commands`; `table` xem bảng số liệu mới nhất từng máy; `quiet` tắt in từng dòng; `quit` thoát.
Kết quả lệnh (vd `pong from master`) hiện ở console của server.

---

## etcd: config động + heartbeat (bạn B, Lab 3)

| File | Nội dung |
|---|---|
| `agent/rwlock.py` | `ReadWriteLock`: nhiều luồng đọc cùng lúc, ghi độc quyền (`with lock.read()` / `with lock.write()`) |
| `agent/etcd_config.py` | `ConfigStore` (đọc + watch `/monitor/config/<HOST>`, trộn mặc định, JSON sai thì giữ cũ) và `Heartbeat` (lease TTL 5s, refresh 2.5s) |
| `agent/agent.py` | Mỗi vòng gửi đọc `interval`/`metrics` từ config, cho bản ghi qua `PluginManager`; config đổi `plugins` thì `reload` |
| `server/heartbeat_monitor.py` | `HeartbeatMonitor`: Put = alive, Delete = dead; in bảng "Global view" mỗi 10s |

Không nối được etcd: agent vẫn chạy với mặc định (interval 5, đủ metric, không plugin).
Config thiếu khóa nào thì giữ mặc định của khóa đó (thiếu `plugins` = không plugin).

Demo (trên master):
```bash
# bước 4: đổi interval
kubectl exec -it etcd-0 -n etcd -- etcdctl put /monitor/config/master '{"interval": 10, "plugins": ["plugin.dedup.DedupPlugin"]}'
# bước 5: đổi plugin
kubectl exec -it etcd-0 -n etcd -- etcdctl put /monitor/config/master '{"interval": 5, "plugins": ["plugin.dedup.DedupPlugin", "plugin.threshold.ThresholdPlugin"]}'
# bước 6: Ctrl+C agent -> lease bị revoke, server báo dead NGAY
#         kill -9 <pid agent> (hoặc đóng terminal) -> không ai revoke, ~5s sau lease hết hạn, server báo dead
kubectl exec -it etcd-0 -n etcd -- etcdctl get --prefix /monitor/heartbeat/ --keys-only
```
