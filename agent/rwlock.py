"""Khóa đọc-ghi (reader-writer lock) cho config của agent (Lab 3, bạn B).

Nhiều luồng được ĐỌC cùng lúc; GHI thì độc quyền (không ai đọc/ghi khác lúc đó).
Ưu tiên người ghi: khi đã có luồng chờ ghi thì luồng đọc mới phải đợi,
để luồng watch etcd không bị "đói" khi vòng lặp gửi đọc liên tục.

Cách dùng:
    lock = ReadWriteLock()
    with lock.read():      # nhiều luồng cùng vào được
        ...
    with lock.write():     # chỉ một luồng
        ...
"""
import threading
from contextlib import contextmanager


class ReadWriteLock:
    def __init__(self):
        self._cond = threading.Condition(threading.Lock())
        self._readers = 0           # số luồng đang đọc
        self._writer = False        # có luồng đang ghi không
        self._writers_waiting = 0   # số luồng đang chờ ghi

    def acquire_read(self):
        with self._cond:
            while self._writer or self._writers_waiting > 0:
                self._cond.wait()
            self._readers += 1

    def release_read(self):
        with self._cond:
            self._readers -= 1
            if self._readers == 0:
                self._cond.notify_all()   # đánh thức luồng đang chờ ghi

    def acquire_write(self):
        with self._cond:
            self._writers_waiting += 1
            while self._writer or self._readers > 0:
                self._cond.wait()
            self._writers_waiting -= 1
            self._writer = True

    def release_write(self):
        with self._cond:
            self._writer = False
            self._cond.notify_all()

    @contextmanager
    def read(self):
        self.acquire_read()
        try:
            yield
        finally:
            self.release_read()

    @contextmanager
    def write(self):
        self.acquire_write()
        try:
            yield
        finally:
            self.release_write()
