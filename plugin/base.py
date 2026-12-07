"""Lớp cơ sở mà mọi plugin phải kế thừa (Lab 4, bạn C).

Một plugin có 3 hàm, đúng như đề Lab 4:
    initialize(config)  chuẩn bị tài nguyên, đọc tham số (phải có giá trị mặc định)
    run(record)         xử lý MỘT bản ghi số liệu
    finalize()          dọn dẹp, in thống kê khi plugin bị gỡ hoặc agent tắt

Bản ghi (record) là dict, cùng dạng với bản ghi trên Kafka:
    {"time": 1765000000, "hostname": "master", "metric": "cpu", "value": 12.5}

run() trả về:
    dict  -> bản ghi (có thể đã sửa) đi tiếp sang plugin sau, cuối cùng được gửi lên server
    None  -> chặn bản ghi này, KHÔNG gửi
"""
from abc import ABC, abstractmethod


class BasePlugin(ABC):
    # Tên hiển thị trong log, mặc định là tên class
    @property
    def name(self) -> str:
        return type(self).__name__

    @abstractmethod
    def initialize(self, config: dict | None = None) -> None:
        """config: toàn bộ config của agent lấy từ etcd (có thể None).
        Plugin tự lấy khóa mình cần, thiếu thì dùng mặc định."""

    @abstractmethod
    def run(self, record: dict) -> dict | None:
        """Xử lý một bản ghi. Trả dict để gửi tiếp, None để chặn."""

    @abstractmethod
    def finalize(self) -> None:
        """Dọn dẹp khi plugin bị gỡ hoặc agent tắt."""
