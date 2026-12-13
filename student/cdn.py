"""Serve immutable chunks, with trusted metadata kept alongside cached data."""

import threading
from functools import lru_cache

from framework.cdn_runtime import main
from framework.common import Events, ProjectError, base_url, get_bytes, integer, valid_id
from student.cache import LRUCache
from student.protocol import fetch_manifest, matches_chunk, timeouts


class CDN:
    def __init__(self, config):
        self.config = config
        self.node_id = valid_id(config["cdn_id"])
        self.origin_url = base_url(config["origin_url"])
        self.token = config["origin_chunk_token"]
        if (not isinstance(self.token, str) or not self.token.isascii()
                or len(self.token) < 16 or not self.token.isprintable()):
            raise ProjectError("INVALID_CONFIG", "invalid origin_chunk_token")
        self.cache = LRUCache(config["cache_capacity_chunks"])
        self.limit = integer(config.get("max_active_requests", 8), "max_active_requests", 1, 64)
        self.slots = threading.BoundedSemaphore(self.limit)
        self.lock = threading.Lock()
        self.active = 0
        self.events = Events("cdn", self.node_id)
        self.timeouts = timeouts(config)
        # File IDs are immutable. Retain only successful lookups, independently
        # of the chunk LRU. A warm hit needs no connection to Origin.
        self.manifest = lru_cache(maxsize=4)(self._manifest)
        self._log_budget = 96

    def _manifest(self, file_id):
        return fetch_manifest(self.origin_url, file_id, **self.timeouts)

    def _log(self, event, key, request_id):
        with self.lock:
            if not self._log_budget:
                return
            self._log_budget -= 1
        self.events.emit(event, request_id=request_id, file_id=key[0], chunk_id=key[1])

    def get_chunk(self, file_id, chunk_id, request_id):
        key = (file_id, chunk_id)
        cached = self.cache.get(key)
        if cached is not None:
            self._log("cache_hit", key, request_id)
            data, digest = cached
            return data, "HIT", digest

        self._log("cache_miss", key, request_id)
        try:
            chunks = self.manifest(file_id)["chunks"]
            if not 0 <= chunk_id < len(chunks):
                raise ProjectError("CHUNK_NOT_FOUND", "unknown chunk_id", 404)
            descriptor = chunks[chunk_id]
            response = get_bytes(self.origin_url, f"/chunk/{file_id}/{chunk_id}",
                                 headers={"X-Origin-Token": self.token,
                                          "X-Request-ID": request_id}, **self.timeouts)
        except ProjectError as exc:
            if exc.status == 404:
                raise
            raise ProjectError("ORIGIN_ERROR", f"origin fetch failed ({exc.code})", 502) from exc
        if response.status == 404:
            raise ProjectError("CHUNK_NOT_FOUND", "unknown chunk_id", 404)
        if response.status != 200:
            raise ProjectError("ORIGIN_ERROR", f"origin HTTP {response.status}", 502)
        if not matches_chunk(response.body, descriptor):
            raise ProjectError("UPSTREAM_INTEGRITY_ERROR", "invalid origin content", 502)

        digest = descriptor["sha256"]
        evicted = self.cache.put(key, (response.body, digest))
        if evicted is not None:
            self._log("cache_evict", evicted, request_id)
        return response.body, "MISS", digest


if __name__ == "__main__":
    raise SystemExit(main(CDN))
