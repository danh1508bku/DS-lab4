"""Chạy thử PluginManager với bản ghi giả, không cần gRPC, etcd hay Kafka (bạn C).

Chạy từ THƯ MỤC GỐC repo:
    python -m plugin.test_plugins
"""
from plugin.manager import PluginManager


def rec(host, metric, value, t=0):
    return {"time": 1765000000 + t, "hostname": host, "metric": metric, "value": value}


def send_all(manager, records):
    sent = 0
    for r in records:
        out = manager.process(r)
        mark = "SEND " if out is not None else "BLOCK"
        print(f"  {mark} {r['hostname']:<8} {r['metric']:<6} {r['value']}")
        sent += out is not None
    print(f"  -> gửi {sent}/{len(records)} bản ghi\n")
    return sent


def main():
    config = {"plugins": ["plugin.dedup.DedupPlugin"], "thresholds": {"cpu": 80}}
    m = PluginManager()

    print("== 1. Chỉ DedupPlugin: số liệu lặp lại bị chặn")
    m.load(config["plugins"], config)
    data = [rec("master", "cpu", 12.5, 0), rec("master", "cpu", 12.5, 5),
            rec("master", "cpu", 30.0, 10), rec("worker", "cpu", 12.5, 0),
            rec("master", "memory", 40.0, 0), rec("master", "memory", 40.0, 5)]
    assert send_all(m, data) == 4

    print("== 2. Đổi config: thêm ThresholdPlugin + một plugin không tồn tại")
    config["plugins"] = ["plugin.dedup.DedupPlugin", "plugin.threshold.ThresholdPlugin",
                         "plugin.khong_co.FakePlugin"]
    m.reload(config["plugins"], config)
    # Dedup được giữ lại nên vẫn nhớ master cpu = 30.0 -> bản ghi đầu bị chặn
    assert send_all(m, [rec("master", "cpu", 30.0, 15), rec("master", "cpu", 95.0, 20)]) == 1

    print("== 3. Bỏ hết plugin: mọi bản ghi đều được gửi")
    m.reload([], config)
    assert send_all(m, [rec("master", "cpu", 95.0, 25), rec("master", "cpu", 95.0, 30)]) == 2

    print("== 4. Plugin lỗi trong run() không làm hỏng các plugin khác")
    m.reload(["plugin.test_plugins.BrokenPlugin", "plugin.hello.HelloPlugin"], config)
    assert send_all(m, [rec("master", "cpu", 1.0)]) == 1

    m.finalize_all()
    print("\nTẤT CẢ TEST ĐỀU ĐẠT")


# Plugin cố tình lỗi, chỉ dùng cho test số 4
from plugin.base import BasePlugin  # noqa: E402


class BrokenPlugin(BasePlugin):
    def initialize(self, config=None):
        pass

    def run(self, record):
        raise RuntimeError("plugin hỏng")

    def finalize(self):
        pass


if __name__ == "__main__":
    main()
