"""HelloPlugin: plugin đơn giản nhất, theo ví dụ trong đề Lab 4 (bạn C).

Không sửa, không chặn gì: chỉ đếm số bản ghi đi qua. Dùng để giải thích
vòng đời initialize -> run -> finalize khi demo.
"""
from plugin.base import BasePlugin


class HelloPlugin(BasePlugin):
    def initialize(self, config=None):
        self.count = 0
        print("[HelloPlugin] initialized")

    def run(self, record):
        self.count += 1
        return record

    def finalize(self):
        print(f"[HelloPlugin] finalized: saw {self.count} records")
