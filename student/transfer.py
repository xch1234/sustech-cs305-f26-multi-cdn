"""Bounded multi-source transfer. Only the coordinator changes scheduling state."""

from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
import json
import threading
import time
import uuid

from framework.common import ProjectError, get_bytes
from student.measurement import Measurements
from student.protocol import matches_chunk
from student.scheduler import Source, select_chunk_source


@dataclass
class Chunk:
    meta: dict
    attempted: set = field(default_factory=set)
    previous: str | None = None
    attempts: int = 0
    ready: float = 0.0


def retry_after(value):
    if value is not None:
        value = value.strip()
        if value.isascii() and value.isdecimal():
            digits = value.lstrip("0") or "0"
            if len(digits) <= 2 and int(digits) <= 60:
                return int(digits)
    return 0


class Transfer:
    def __init__(self, client, request_id, manifest):
        self.client = client
        self.request_id = request_id
        self.file_id = manifest["file_id"]
        self.chunks = manifest["chunks"]
        self.size = manifest["chunk_size"]
        self.nodes = [Source(node, url, client.per_cdn) for node, url in client.cdns.items()]
        self.metrics = Measurements(client.alpha, client.cdns, client.interval)
        self.active = Counter()
        self.pending = {}
        self.measuring = {}
        self.next_round = 0.0
        self.retries = []
        self.next_chunk = 0
        self.attempts = self.failed = self.verified = 0
        self.stop = threading.Event()
        self.log_left = 220
        # Each outstanding GET may also need a framework cancellation thread.
        # Leave room for measurement threads and the runtime in the 64-task limit.
        self.limit = min(client.max_inflight, client.per_cdn * len(self.nodes),
                         len(self.chunks), 20, (64 * 1024**2) // self.size)

    def log(self, event, **fields):
        if self.log_left:
            self.log_left -= 1
            self.client.events.emit(event, request_id=self.request_id, file_id=self.file_id, **fields)

    def check(self):
        if self.client.cancelled.is_set() or self.stop.is_set():
            raise ProjectError("CANCELLED", "download cancelled")
        if time.monotonic() >= self.client.deadline:
            raise ProjectError("DOWNLOAD_DEADLINE", "download deadline exceeded")

    def get(self, node, path, attempt_id):
        self.check()
        return get_bytes(node.url, path, headers={"X-Request-ID": attempt_id},
                         **self.client.timeouts, absolute_deadline=self.client.deadline,
                         stop_event=self.stop)

    def measure(self, node):
        # Sequential requests within a node. The dispatcher waits for every
        # node to finish this round before allowing the next round.
        for kind in ("probe", "status"):
            if self.stop.is_set():
                return
            attempt_id = uuid.uuid4().hex
            try:
                response = self.get(node, "/" + kind, attempt_id)
                if response.status != 200 or (kind == "probe" and response.body != b"OK"):
                    raise ProjectError("BAD_MEASUREMENT", f"invalid {kind} response")
                value = response.elapsed_ms if kind == "probe" else json.loads(response.body)
            except (ProjectError, ValueError, RecursionError) as exc:
                yield kind, attempt_id, None, getattr(exc, "code", "BAD_MEASUREMENT")
            else:
                yield kind, attempt_id, value, None

    def start_round(self, pool):
        now = time.monotonic()
        if self.measuring or now < self.next_round:
            return
        self.next_round = now + self.client.interval
        for node in self.nodes:
            if not node.quarantine:
                self.measuring[pool.submit(list, self.measure(node))] = node

    def record_round(self, future):
        node = self.measuring.pop(future).node_id
        for kind, attempt_id, value, error in future.result():
            if not error:
                try:
                    if kind == "probe":
                        estimate = self.metrics.observe_probe(node, value)
                    else:
                        estimate = self.metrics.observe_status(node, value)
                except ProjectError as exc:
                    error = exc.code
            if error:
                if kind == "probe":
                    self.metrics.probe_failed(node)
                self.log("measurement_error", cdn_id=node, attempt_id=attempt_id,
                         sample_kind=kind, code=error)
            else:
                metric = "latency" if kind == "probe" else "load"
                self.log("measurement", cdn_id=node, attempt_id=attempt_id, sample_kind=kind,
                         estimate=round(estimate, 4), unit="ms" if kind == "probe" else "ratio",
                         samples=self.metrics.counts[node, metric])

    def choose(self, chunk, now):
        candidates = [n for n in self.nodes if not n.quarantine and n.cooldown_until <= now]
        if chunk.attempts:
            # Keep priority for an untried source even when all its slots are busy.
            fresh = [n for n in candidates if n.node_id not in chunk.attempted]
            others = [n for n in candidates if n.node_id != chunk.previous]
            candidates = fresh or others or candidates
        explore = (self.attempts + 1) % self.client.exploration == 0
        context = {"size": chunk.meta["size"], "explore": explore,
                   "retry": bool(chunk.attempts), "sequence": self.attempts + 1}
        return select_chunk_source(context, candidates, self.active, self.metrics.snapshot())

    def dispatch(self, pool):
        while len(self.pending) < self.limit:
            self.check()
            if any(f.done() for f in self.pending):
                return
            now = time.monotonic()
            if not any(n.available(now, self.active[n.node_id]) for n in self.nodes):
                return
            for chunk in self.retries:
                if chunk.ready <= now and (node := self.choose(chunk, now)) is not None:
                    self.retries.remove(chunk)
                    break
            else:
                if self.next_chunk == len(self.chunks):
                    return
                chunk = Chunk(self.chunks[self.next_chunk])
                node = self.choose(chunk, now)
                if node is None:
                    return
                self.next_chunk += 1

            attempt = uuid.uuid4().hex
            key = node.node_id
            chunk.attempts += 1
            chunk.attempted.add(key)
            self.attempts += 1
            node.last_assignment = self.attempts
            if node.failures:
                node.trial = attempt
            self.active[key] += 1
            fields = dict(chunk_id=chunk.meta["id"], cdn_id=key, attempt_id=attempt,
                          attempt_number=chunk.attempts)
            self.log("schedule", **fields, reason="retry" if chunk.previous else "adaptive")
            if chunk.previous:
                self.log("chunk_reassign", **fields, from_cdn=chunk.previous, to_cdn=key)
            path = f"/chunk/{self.file_id}/{chunk.meta['id']}"
            future = pool.submit(self.get, node, path, attempt)
            self.pending[future] = (node, chunk, fields)

    def recover(self, node, chunk, fields, code, retry=0):
        self.check()
        self.failed += 1
        now = time.monotonic()
        node.failed(now, self.client.cooldown, self.client.cooldown_max, retry,
                    code in ("CHUNK_INTEGRITY_ERROR", "RESPONSE_TOO_LARGE"))
        self.log("attempt_failed", **fields, code=code)
        self.log("node_state", cdn_id=node.node_id, reason=code,
                 state="quarantined" if node.quarantine else "cooldown")
        if all(n.quarantine for n in self.nodes):
            raise ProjectError("NO_VALID_SOURCE", "all CDNs returned invalid content")
        if chunk.attempts >= self.client.attempt_limit:
            raise ProjectError("RETRY_EXHAUSTED", "chunk attempt limit reached")
        delay = min(self.client.backoff_max, self.client.backoff * 2 ** (chunk.attempts - 1))
        chunk.previous = node.node_id
        chunk.ready = now + delay
        self.retries.append(chunk)
        self.log("chunk_retry", chunk_id=chunk.meta["id"], previous_cdn=node.node_id,
                 retry_after_s=retry, backoff_s=delay, cause=code)

    def receive(self, future, stream):
        node, chunk, fields = self.pending.pop(future)
        key = node.node_id
        self.active[key] -= 1
        try:
            response = future.result()
        except ProjectError as exc:
            self.recover(node, chunk, fields, exc.code)
            return
        if response.status != 200:
            self.recover(node, chunk, fields, f"HTTP_{response.status}",
                         retry_after(response.headers.get("retry-after")))
            return
        if not matches_chunk(response.body, chunk.meta):
            self.recover(node, chunk, fields, "CHUNK_INTEGRITY_ERROR")
            return

        self.check()
        stream.seek(chunk.meta["id"] * self.size)
        stream.write(response.body)
        self.verified += 1
        trial = node.trial == fields["attempt_id"]
        node.succeeded(fields["attempt_id"])
        if trial:
            self.log("node_state", cdn_id=key, state="healthy", reason="trial_verified")
        estimate = self.metrics.observe_chunk(key, len(response.body), response.elapsed_ms)
        self.log("chunk_verified", **fields, body_bytes=len(response.body),
                 duration_ms=round(response.elapsed_ms, 3), goodput_mbps=round(estimate, 4))
        self.log("measurement", cdn_id=key, attempt_id=fields["attempt_id"], sample_kind="chunk",
                 estimate=round(estimate, 4), unit="Mbps", samples=self.metrics.counts[key, "goodput"])

    def pause(self):
        now = time.monotonic()
        wake = [self.client.deadline, now + 0.1]
        if not self.measuring:
            wake.append(self.next_round)
        wake.extend(n.cooldown_until for n in self.nodes
                    if not n.quarantine and n.cooldown_until > now)
        wake.extend(c.ready for c in self.retries if c.ready > now)
        timeout = max(0, min(wake) - now)
        futures = [*self.pending, *self.measuring]
        if futures:
            wait(futures, timeout=timeout, return_when=FIRST_COMPLETED)
        else:
            self.client.cancelled.wait(timeout)

    def run(self, stream):
        with ThreadPoolExecutor(max_workers=self.limit + len(self.nodes)) as pool:
            try:
                while self.verified < len(self.chunks):
                    self.check()
                    for future in list(self.pending):
                        if future.done():
                            self.receive(future, stream)
                    for future in list(self.measuring):
                        if future.done():
                            self.record_round(future)
                    if self.verified == len(self.chunks):
                        break
                    self.start_round(pool)
                    self.dispatch(pool)
                    self.pause()
            finally:
                self.stop.set()
                for future in (*self.pending, *self.measuring):
                    future.cancel()
                self.client.events.emit("recovery_summary", request_id=self.request_id,
                                        attempts=self.attempts, failed_attempts=self.failed,
                                        verified_chunks=self.verified,
                                        retry_budget_per_chunk=self.client.attempt_limit,
                                        quarantined_cdns=[n.node_id for n in self.nodes if n.quarantine])
                self.client.events.emit("measurement_summary", request_id=self.request_id,
                                        estimates=self.metrics.snapshot(),
                                        completed={n.node_id: n.completed for n in self.nodes})
