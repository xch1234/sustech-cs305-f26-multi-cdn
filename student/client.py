"""Client configuration and the single-task interface used by the runtime."""

import threading
import time

from framework.client_runtime import main
from framework.common import Events, ProjectError, base_url, integer, resolve_path, valid_id
from student.download import run_download
from student.protocol import positive_setting, timeouts


class Client:
    mode = "student"

    def __init__(self, config, base):
        self.config = config
        self.base = base
        self.node_id = valid_id(config.get("client_id", "client"))
        self.strategy = config.get("strategy", "adaptive")
        if self.strategy != "adaptive":
            raise ProjectError("INVALID_CONFIG", "only the adaptive strategy is implemented")
        self.origin_url = base_url(config["origin_url"])
        entries = config["cdns"]
        if not isinstance(entries, list) or not 1 <= len(entries) <= 8:
            raise ProjectError("INVALID_CONFIG", "expected 1 to 8 CDNs")
        self.cdns = {}
        for entry in entries:
            if not isinstance(entry, dict):
                raise ProjectError("INVALID_CONFIG", "expected a CDN object")
            node = valid_id(entry["id"])
            if node in self.cdns:
                raise ProjectError("INVALID_CONFIG", "duplicate CDN ID")
            self.cdns[node] = base_url(entry["url"])

        def count(name, default, upper, lower=1):
            return integer(config.get(name, default), name, lower, upper)

        def seconds(name, default):
            return positive_setting(config, name, default)

        self.max_inflight = count("max_inflight_chunks", 4, 32)
        self.per_cdn = count("max_inflight_per_cdn", 2, 8)
        self.max_size = count("max_file_size_bytes", 1024**3, 1024**4, 0)
        self.attempt_limit = count("max_attempts_per_chunk", 4, 16)
        self.exploration = count("exploration_every", 8, 64, 2)
        self.interval = seconds("probe_interval_s", 0.5)
        self.alpha = seconds("measurement_alpha", 0.25)
        self.timeouts = timeouts(config)
        self.duration = seconds("download_timeout_s", 180)
        self.backoff = seconds("retry_backoff_s", 0.15)
        self.backoff_max = seconds("retry_backoff_max_s", 2)
        self.cooldown = seconds("node_cooldown_s", 0.5)
        self.cooldown_max = seconds("node_cooldown_max_s", 4)
        if self.interval < 0.1 or self.alpha > 1:
            raise ProjectError("INVALID_CONFIG", "invalid measurement interval or weight")
        if self.backoff > self.backoff_max or self.cooldown > self.cooldown_max:
            raise ProjectError("INVALID_CONFIG", "retry or cooldown cap below initial value")
        root = config.get("output_root", "output")
        if not isinstance(root, str) or not root:
            raise ProjectError("INVALID_CONFIG", "invalid output_root")
        self.output_root = resolve_path(base, root)
        self.output_root.mkdir(parents=True, exist_ok=True)
        self.events = Events("client", self.node_id)
        self.busy = threading.Event()
        self.cancelled = threading.Event()

    def download(self, command):
        self.deadline = time.monotonic() + self.duration
        fields = {"request_id": command["request_id"], "file_id": command.get("file_id")}
        self.events.emit("download_started", **fields)
        try:
            ok = run_download(self, command)
        except (ProjectError, OSError, ValueError, KeyError, TypeError, RuntimeError,
                OverflowError, KeyboardInterrupt) as exc:
            ok = False
            fields["code"] = exc.code if isinstance(exc, ProjectError) else "LOCAL_ERROR"
            fields["message"] = str(exc)[:240]
        # All workers and file handles have stopped before the terminal event.
        # A command sent in response to it must not be rejected as BUSY.
        self.busy.clear()
        self.events.emit("download_complete" if ok else "download_failed", **fields)
        return ok


if __name__ == "__main__":
    raise SystemExit(main(Client))
