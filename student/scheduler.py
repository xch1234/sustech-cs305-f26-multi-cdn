"""Adaptive source choice and per-node recovery state, owned by the dispatcher."""

from dataclasses import dataclass
import random
import time


@dataclass
class Source:
    node_id: str
    url: str
    limit: int
    quarantine: bool = False
    cooldown_until: float = 0.0
    failures: int = 0
    trial: str | None = None
    last_assignment: int = 0
    completed: int = 0

    def available(self, now, active):
        return (not self.quarantine and self.cooldown_until <= now
                and self.trial is None and active < self.limit)

    def failed(self, now, initial, maximum, retry_after, corrupt):
        self.quarantine |= corrupt
        self.trial = None
        self.failures += 1
        delay = min(maximum, initial * 2 ** min(self.failures - 1, 30))
        self.cooldown_until = max(self.cooldown_until, now + max(delay, retry_after))

    def succeeded(self, attempt_id):
        self.completed += 1
        # An older request completing late cannot clear a more recent failure.
        if self.trial == attempt_id and not self.quarantine:
            self.failures = 0
            self.trial = None
            self.cooldown_until = 0.0


def select_chunk_source(chunk, candidates, inflight, measurements):
    """Choose a Source. The dispatcher supplies retry-eligible candidates and
    marks exploration intervals in the chunk context. No node order is preferred.
    """
    now = time.monotonic()
    usable = [n for n in candidates if n.available(now, inflight[n.node_id])]
    if not usable:
        return None
    unknown = [n for n in usable if measurements[n.node_id]["goodput"] is None
               and not inflight[n.node_id]]
    if unknown or chunk["explore"]:
        pool = unknown or usable
        return min(pool, key=lambda n: (n.last_assignment, random.random()))

    # If a much less loaded node is already working, an extra request can
    # compete with background traffic. Leave some slots idle, while still
    # sampling busy nodes and always allowing recovery to make progress.
    if not chunk["retry"] and any(inflight.values()):
        lightest = min((measurements[n.node_id]["load"] for n in candidates
                        if measurements[n.node_id]["load"] is not None), default=0.0)
        usable = [n for n in usable if (measurements[n.node_id]["load"] or 0) < lightest + 0.5
                  or chunk["sequence"] - n.last_assignment >= 4]
        if not usable:
            return None

    def cost(source):
        sample = measurements[source.node_id]
        active = inflight[source.node_id]
        rate = sample["goodput"]
        if rate is None:
            return float("inf"), active, random.random()
        # A measured transfer already includes connection latency. Give the
        # probe a small weight to distinguish paths after a change in latency.
        transfer_ms = chunk["size"] * 8 / (rate * 1000)
        delay = 0.20 * (sample["latency"] or 0)
        load = sample["load"] or 0
        cost_ms = (transfer_ms + delay) * (1 + 0.5 * active) * (1 + 3 * load * load)
        return cost_ms, active, random.random()

    return min(usable, key=cost)
