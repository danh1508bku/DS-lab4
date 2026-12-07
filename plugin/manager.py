"""PluginManager: nạp, nạp lại và chạy các plugin (Lab 4, bạn C).

Cách agent dùng (phần bạn B gắn vào agent/agent.py):

    from plugin.manager import PluginManager

    manager = PluginManager()
    manager.load(config["plugins"], config)        # lúc agent khởi động

    # trong vòng lặp gửi số liệu, với mỗi bản ghi:
    record = manager.process(record)               # None = bị plugin chặn, không gửi

    # khi config trong etcd đổi:
    manager.reload(new_config["plugins"], new_config)

    # khi agent tắt:
    manager.finalize_all()

Nguyên tắc an toàn: một plugin lỗi (nạp không được, run() ném lỗi) chỉ bị bỏ qua
và in cảnh báo, KHÔNG làm agent chết.
"""
import importlib
import threading

from plugin.base import BasePlugin


class PluginManager:
    def __init__(self):
        # path -> instance, giữ đúng thứ tự trong config (dict giữ thứ tự chèn)
        self.plugins: dict[str, BasePlugin] = {}
        # process() chạy ở luồng gửi số liệu, reload() chạy ở luồng watch etcd
        # -> cần khóa để không chạy plugin đang bị gỡ dở
        self.lock = threading.Lock()

    # ------------------------------------------------------------------
    # Nạp plugin theo tên "module.ClassName", giống _resolve_class trong đề
    # ------------------------------------------------------------------
    @staticmethod
    def _resolve_class(path: str):
        module_name, class_name = path.rsplit(".", 1)
        module = importlib.import_module(module_name)
        cls = getattr(module, class_name)
        if not (isinstance(cls, type) and issubclass(cls, BasePlugin)):
            raise TypeError(f"{path} không kế thừa BasePlugin")
        return cls

    def _create(self, path: str, config: dict | None):
        """Tạo + initialize một plugin. Lỗi thì trả None."""
        try:
            plugin = self._resolve_class(path)()
            plugin.initialize(config)
            print(f"[plugin] loaded {path}")
            return plugin
        except Exception as e:
            print(f"[plugin] WARNING: cannot load '{path}': {e} -> skipped")
            return None

    @staticmethod
    def _finalize(path: str, plugin: BasePlugin):
        try:
            plugin.finalize()
        except Exception as e:
            print(f"[plugin] WARNING: {path}.finalize() error: {e}")
        print(f"[plugin] unloaded {path}")

    # ------------------------------------------------------------------
    def load(self, paths: list[str] | None, config: dict | None = None):
        """Nạp danh sách plugin lần đầu (gọi khi agent khởi động)."""
        self.reload(paths, config)

    def reload(self, paths: list[str] | None, config: dict | None = None):
        """So danh sách mới với danh sách đang chạy:
            - plugin bị bỏ   -> finalize()
            - plugin mới     -> tạo + initialize()
            - plugin giữ lại -> không đụng (giữ trạng thái, vd. giá trị đã nhớ của Dedup)
        """
        paths = [p for p in (paths or []) if isinstance(p, str) and p.strip()]
        with self.lock:
            old = self.plugins
            new = {}
            for path in paths:
                if path in new:
                    continue  # trùng tên trong config -> chỉ nạp 1 lần
                if path in old:
                    new[path] = old[path]
                else:
                    plugin = self._create(path, config)
                    if plugin is not None:
                        new[path] = plugin
            for path, plugin in old.items():
                if path not in new:
                    self._finalize(path, plugin)
            self.plugins = new
        print(f"[plugin] active: {self.names() or '(none)'}")

    def process(self, record: dict) -> dict | None:
        """Cho bản ghi đi lần lượt qua từng plugin. Plugin nào trả None thì dừng, trả None."""
        with self.lock:
            for path, plugin in list(self.plugins.items()):
                try:
                    result = plugin.run(record)
                except Exception as e:
                    print(f"[plugin] WARNING: {path}.run() error: {e} -> bỏ qua plugin này")
                    continue
                if result is None:
                    return None
                record = result
        return record

    def finalize_all(self):
        """Gọi khi agent tắt."""
        with self.lock:
            for path, plugin in self.plugins.items():
                self._finalize(path, plugin)
            self.plugins = {}

    def names(self) -> list[str]:
        return list(self.plugins)
