"""Per-download estimates updated by the coordinator from completed requests."""

import time
from collections import defaultdict

from framework.common import ProjectError


class Measurements:
    def __init__(self, alpha=0.25, node_ids=(), interval=0.5):
        self.alpha = alpha
        self.ttl = max(2.0, 6 * interval)
        self.values = {node: {} for node in node_ids}
        self.timestamps = {}
        self.counts = defaultdict(int)

    def _observe(self, node_id, field, sample):
        values = self.values.setdefault(node_id, {})
        previous = values.get(field)
        key = (node_id, field)
        now = time.monotonic()
        if previous is None or now - self.timestamps[key] > self.ttl:
            estimate = sample
        else:
            # Reflect a slowdown quickly. One unusually fast cache hit should
            # be weaker evidence for moving all work to this node.
            alpha = max(self.alpha, 0.75) if field == "goodput" and sample < previous else self.alpha
            estimate = previous + alpha * (sample - previous)
        values[field] = estimate
        self.timestamps[key] = now
        self.counts[key] += 1
        return estimate

    def observe_probe(self, node_id, elapsed_ms):
        self.values.setdefault(node_id, {})["reachable"] = True
        return self._observe(node_id, "latency", elapsed_ms)

    def probe_failed(self, node_id):
        self.values.setdefault(node_id, {})["reachable"] = False

    def observe_chunk(self, node_id, byte_count, elapsed_ms):
        # Only the caller that verified the complete body records a sample.
        return self._observe(node_id, "goodput", byte_count * 8 / (max(elapsed_ms, 1e-6) * 1000))

    def observe_status(self, node_id, status):
        if not isinstance(status, dict):
            raise ProjectError("BAD_STATUS", "expected status object")
        active = status.get("active_requests")
        limit = status.get("max_active_requests")
        if type(active) is not int or type(limit) is not int or not 0 <= active <= limit or limit < 1:
            raise ProjectError("BAD_STATUS", "invalid service load")
        return self._observe(node_id, "load", active / limit)

    def snapshot(self):
        now = time.monotonic()
        result = {}
        for node, values in self.values.items():
            row = {"reachable": values.get("reachable")}
            for field in ("latency", "goodput", "load"):
                updated = self.timestamps.get((node, field))
                row[field] = (values[field] if updated is not None and now - updated <= self.ttl
                              else None)
            result[node] = row
        return result
