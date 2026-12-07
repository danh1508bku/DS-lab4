"""DedupPlugin: không gửi số liệu nếu giống hệt lần gửi trước (Lab 4, bạn C).

Đây là ví dụ đề Lab 4 gợi ý: giảm băng thông mạng khi số liệu không đổi.

Nhớ giá trị đã gửi gần nhất theo cặp (hostname, metric). Lần sau:
    |giá trị mới - giá trị cũ| <= tolerance  -> chặn (trả None)
    khác đi                                   -> gửi, nhớ giá trị mới

Tham số trong config etcd (không bắt buộc):
    "dedup_tolerance": 0      chênh lệch tối đa coi là "giống" (mặc định 0 = giống hệt)
    "dedup_max_skip": 0       chặn liên tiếp quá N lần thì vẫn gửi 1 lần
                              (0 = chặn mãi; vd. 10 để app phân tích vẫn thấy máy còn số liệu)
"""
from plugin.base import BasePlugin


class DedupPlugin(BasePlugin):
    def initialize(self, config=None):
        config = config or {}
        self.tolerance = float(config.get("dedup_tolerance", 0))
        self.max_skip = int(config.get("dedup_max_skip", 0))
        self.last = {}       # (hostname, metric) -> giá trị đã gửi gần nhất
        self.skipped = {}    # (hostname, metric) -> số lần chặn liên tiếp
        self.total_seen = 0
        self.total_blocked = 0
        print(f"[DedupPlugin] initialized (tolerance={self.tolerance}, max_skip={self.max_skip})")

    def run(self, record):
        self.total_seen += 1
        key = (record.get("hostname"), record.get("metric"))
        value = record.get("value")
        prev = self.last.get(key)

        same = prev is not None and value is not None and abs(value - prev) <= self.tolerance
        too_many = self.max_skip > 0 and self.skipped.get(key, 0) >= self.max_skip
        if same and not too_many:
            self.skipped[key] = self.skipped.get(key, 0) + 1
            self.total_blocked += 1
            return None

        self.last[key] = value
        self.skipped[key] = 0
        return record

    def finalize(self):
        print(f"[DedupPlugin] finalized: blocked {self.total_blocked}/{self.total_seen} records")
