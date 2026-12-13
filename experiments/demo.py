"""Run the course services locally, preserve proxy logs and report real assignments."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from framework.common import get_bytes
from framework.data import make_file
from tools.public_tests import Lab, body_overlap_ms, chunk_rows, events, peak


def replace_rules(lab, name, rules):
    path = lab.root / f"{name}-faults.json"
    temporary = path.with_suffix(".next")
    temporary.write_text(json.dumps(rules), encoding="utf-8")
    temporary.replace(path)


def prepare(lab):
    lab.token = secrets.token_hex(24)
    data = lab.root / "data"
    lab.manifests["demo"] = make_file(data, "demo", 72 * 32768, 32768)
    make_file(data, "load", 3 * 16384, 16384)
    _, _, lab.origin_url = lab.service("framework.origin", "origin", {
        "data_root": str(data), "audit_path": str(lab.root / "audit.jsonl"),
        "chunk_access_token": lab.token})
    lab.cdn_a = lab.cdn("A")


def summarize(lab, code, output, trace, logs):
    if code != 0 or not lab.file_ok(output, "demo"):
        raise RuntimeError(f"download failed, see {trace}")
    chunks = [chunk_rows(path) for path in logs]
    rows = sorted(((row["received"], label, row) for label, data in zip("AB", chunks)
                   for row in data), key=lambda entry: entry[0])
    records = events(trace)
    started = next(e for e in records if e["event"] == "download_started")
    ended = next(e for e in records if e["event"] == "download_complete")
    result = {"duration_s": round((ended["elapsed_ms"] - started["elapsed_ms"]) / 1000, 3),
              "attempts": len(rows), "verified_sha256": lab.manifests["demo"]["file_sha256"],
              "peak": peak(chunks[0] + chunks[1]),
              "overlap_ms": round(body_overlap_ms(*chunks), 2)}
    return rows, result


def switching(lab, reverse):
    rates = [2, 12] if reverse else [12, 2]
    def rules(rate):
        return {"latency_ms": 7, "rate_mbps": rate}

    a, log_a = lab.proxy("a", lab.cdn_a, rules(rates[0]))
    b, log_b = lab.proxy("b", lab.cdn_b, rules(rates[1]))
    with ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(lab.download, "switch", "demo", [("A", a), ("B", b)],
                          max_inflight_chunks=2, max_inflight_per_cdn=2,
                          probe_interval_s=0.2, download_timeout_s=35)
        for threshold in (22, 46):
            while not job.done():
                total = sum(len(chunk_rows(p)) for p in (log_a, log_b) if p.exists())
                if total >= threshold:
                    break
                time.sleep(0.01)
            if job.done():
                raise RuntimeError("speed swap did not run during the download")
            rates.reverse()
            for name, rate in zip("ab", rates):
                replace_rules(lab, name, rules(rate))
        rows, result = summarize(lab, *job.result(), [log_a, log_b])
    if len(rows) != 72 or result["peak"] > 2:
        raise RuntimeError("unexpected request count or concurrency")
    # Equal-sized windows make the allocation shares comparable. Two prior
    # assignments may still be in flight when the proxy changes its rate.
    counts = [sum(node == "A" for _, node, _ in rows[i:i + 24]) for i in (0, 24, 48)]
    adapted = counts[0] < counts[1] > counts[2] if reverse else counts[0] > counts[1] < counts[2]
    return dict(result, initially_fast="B" if reverse else "A", A=counts,
                B=[24 - n for n in counts], adapted=adapted)


def recovery(lab):
    a, log_a = lab.proxy("a", lab.cdn_a, {"rate_mbps": 6, "rules": [
        {"action": "corrupt", "count": 1}]})
    b, log_b = lab.proxy("b", lab.cdn_b, {"rate_mbps": 8})
    download = lab.download("recovery", "demo", [("A", a), ("B", b)], existing=b"old")
    rows, result = summarize(lab, *download, [log_a, log_b])
    bad = [row for _, node, row in rows if node == "A"]
    if len(bad) != 1 or bad[0]["fault"] != "corrupt":
        raise RuntimeError("quarantine failed or fault did not trigger")
    retried = [row for _, node, row in rows if node == "B" and row["path"] == bad[0]["path"]]
    if len(retried) != 1 or retried[0]["request_id"] == bad[0]["request_id"]:
        raise RuntimeError("incorrect reassignment")
    return dict(result, corrupt_path=bad[0]["path"], A=len(bad), B=len(rows) - len(bad),
                recovered_on="B", attempts_for_bad_chunk=2)


def load_response(lab, inflight):
    upstream, _ = lab.proxy("origin-delay", lab.origin_url, {"rules": [
        {"file": "load", "action": "stall", "seconds": 35}]})
    _, _, loaded = lab.service("student.cdn", "loaded", {
        "cdn_id": "loaded", "origin_url": upstream, "origin_chunk_token": lab.token,
        "cache_capacity_chunks": 2, "max_active_requests": 4, "read_idle_timeout_s": 40})
    shaping = {"rate_mbps": 6, "latency_ms": 12}
    a, log_a = lab.proxy("a", loaded, shaping)
    b, log_b = lab.proxy("b", lab.cdn_b, shaping)
    stop = threading.Event()
    with ThreadPoolExecutor(max_workers=3) as workers:
        background = [workers.submit(get_bytes, loaded, f"/chunk/load/{i}",
                                     stop_event=stop, read_idle_timeout_s=40) for i in range(3)]
        try:
            deadline = time.monotonic() + 4
            while time.monotonic() < deadline:
                status = json.loads(get_bytes(loaded, "/status").body)
                if status["active_requests"] == 3:
                    break
                time.sleep(0.05)
            else:
                raise RuntimeError("background traffic did not start")
            download = lab.download("load", "demo", [("loaded", a), ("B", b)],
                                    max_inflight_chunks=inflight, probe_interval_s=0.15)
            rows, result = summarize(lab, *download, [log_a, log_b])
            if any(job.done() for job in background):
                raise RuntimeError("background traffic ended early")
        finally:
            stop.set()
    count = sum(node == "A" for _, node, _ in rows)
    return dict(result, loaded=count, idle=len(rows) - count, background_slots="3/4",
                inflight=inflight)


def concurrency(lab):
    shaping = {"latency_ms": 10, "rate_mbps": 2}
    a, log_a = lab.proxy("a", lab.cdn_a, shaping)
    b, log_b = lab.proxy("b", lab.cdn_b, shaping)
    download = lab.download("concurrency", "demo", [("A", a), ("B", b)])
    rows, result = summarize(lab, *download, [log_a, log_b])
    peaks = [peak(chunk_rows(log)) for log in (log_a, log_b)]
    if peaks != [1, 1] or result["peak"] != 2 or result["overlap_ms"] < 20:
        raise RuntimeError("missing overlap or incorrect request limits")
    return dict(result, per_cdn_peaks=peaks, A=len(chunk_rows(log_a)), B=len(chunk_rows(log_b)))


def shared_link(lab):
    """Vary concurrency on one proxy whose bandwidth all transfers share."""
    url, log = lab.proxy("shared", lab.cdn_a, {"rate_mbps": 4, "latency_ms": 10})
    measurements = []
    for limit in (1, 2, 4):
        before = len(chunk_rows(log))
        code, out, trace = lab.download(f"shared-{limit}", "demo", [("A", url)],
                                        max_inflight_chunks=limit, max_inflight_per_cdn=limit,
                                        download_timeout_s=35)
        if code != 0 or not lab.file_ok(out, "demo"):
            raise RuntimeError(f"download failed, see {trace}")
        rows = chunk_rows(log)[before:]
        if len(rows) != 72 or peak(rows) > limit:
            raise RuntimeError("unexpected request count or peak")
        times = {r["event"]: r["elapsed_ms"] for r in events(trace)}
        seconds = (times["download_complete"] - times["download_started"]) / 1000
        measurements.append({"limit": limit, "peak": peak(rows), "duration_s": round(seconds, 3),
                             "file_mbps": round(lab.manifests["demo"]["file_size"] * 8 / seconds / 1e6, 3)})
    return {"rate_mbps": 4, "latency_ms": 10, "measurements": measurements,
            "verified_sha256": lab.manifests["demo"]["file_sha256"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scenario", choices=["recovery", "switch", "load", "concurrency", "shared"])
    parser.add_argument("--runs", type=int, default=1, help="repetitions for each starting role")
    parser.add_argument("--inflight", type=int, choices=(1, 2), default=1,
                        help="global chunk limit for the load experiment")
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    folder = ROOT / "runtime"
    folder.mkdir(exist_ok=True)
    base = Path(tempfile.mkdtemp(prefix=args.scenario + "-", dir=folder))
    print(f"Evidence directory: {base}", flush=True)
    results = []
    for i in range(args.runs * (2 if args.scenario == "switch" else 1)):
        case = base / f"run-{i + 1:02d}"
        case.mkdir()
        lab = Lab(case)
        try:
            prepare(lab)
            if args.scenario == "switch":
                result = switching(lab, bool(i % 2))
            elif args.scenario == "load":
                result = load_response(lab, args.inflight)
            elif args.scenario == "concurrency":
                result = concurrency(lab)
            elif args.scenario == "shared":
                result = shared_link(lab)
            else:
                result = recovery(lab)
            print(json.dumps(result), flush=True)
            results.append(result)
            (base / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
        finally:
            lab.stop()


if __name__ == "__main__":
    main()
