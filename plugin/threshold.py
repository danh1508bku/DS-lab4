"""ThresholdPlugin: in cảnh báo khi số liệu vượt ngưỡng (Lab 4, bạn C).

Không chặn gì, chỉ in cảnh báo ở agent và trả bản ghi nguyên vẹn.

Tham số trong config etcd (không bắt buộc):
    "thresholds": {"cpu": 80, "memory": 90}     (đây cũng là mặc định)
"""
from plugin.base import BasePlugin

DEFAULT_THRESHOLDS = {"cpu": 80.0, "memory": 90.0}


class ThresholdPlugin(BasePlugin):
    def initialize(self, config=None):
        config = config or {}
        self.thresholds = {**DEFAULT_THRESHOLDS, **(config.get("thresholds") or {})}
        self.alerts = 0
        print(f"[ThresholdPlugin] initialized: {self.thresholds}")

    def run(self, record):
        limit = self.thresholds.get(record.get("metric"))
        value = record.get("value")
        if limit is not None and value is not None and value > limit:
            self.alerts += 1
            print(f"[ThresholdPlugin] ALERT {record.get('hostname')}: "
                  f"{record['metric']} = {value:.2f} > {limit}")
        return record

    def finalize(self):
        print(f"[ThresholdPlugin] finalized: {self.alerts} alert(s)")
