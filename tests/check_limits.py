"""Exercise all eight CDNs and sample Linux process resources during a real download."""

import argparse
import json
from pathlib import Path
import random
import secrets
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from framework.data import make_file
from tools.public_tests import Lab, check, chunk_rows, events, peak


def sample(process, maxima):
    if not sys.platform.startswith("linux"):
        return
    proc = Path("/proc") / str(process.pid)
    try:
        status = dict(line.split(":", 1) for line in (proc / "status").read_text().splitlines())
        current = {"threads": int(status["Threads"]), "fds": len(list((proc / "fd").iterdir())),
                   "rss_kib": int(status["VmHWM"].split()[0])}
    except (FileNotFoundError, ProcessLookupError, KeyError):
        return  # The process may have exited during this sample.
    for key, value in current.items():
        maxima[key] = max(value, maxima.get(key, 0))


def exercise(lab, output, seed):
    rng = random.Random(seed)
    name = "Stress." + str(rng.randrange(10**6))
    data = lab.root / "data"
    manifest = make_file(data, name, 8 * 1024**2 - rng.randrange(1, 4096), 65536)
    lab.manifests[name] = manifest
    lab.token = secrets.token_hex(20)
    _, _, lab.origin_url = lab.service("framework.origin", "origin", {
        "data_root": str(data), "audit_path": str(lab.root / "audit.jsonl"),
        "chunk_access_token": lab.token})
    nodes, logs, cdns = [], [], []
    for i in rng.sample(range(1000), 8):
        node = f"edge-{i}.test"
        url = lab.cdn(node)
        cdns.append((lab.processes[-1], lab.root / f"cdn-{node}.jsonl"))
        gateway, log = lab.proxy(node, url, {"latency_ms": 50, "rate_mbps": 12})
        logs.append(log)
        nodes.append({"id": node, "url": gateway})
    rng.shuffle(nodes)
    cfg = lab.config("stress", {"origin_url": lab.origin_url, "cdns": nodes,
                              "output_root": str(output), "max_inflight_chunks": 32,
                              "max_inflight_per_cdn": 8, "probe_interval_s": 0.15,
                              "download_timeout_s": 60})
    client, trace, _ = lab.start("client", ["-m", "student.client", "--config", str(cfg),
                                          "--download", name, "--output", "result.bin"])
    resources = {"client": {}, "cdn": {}}
    deadline = time.monotonic() + 65
    while client.poll() is None:
        check(time.monotonic() < deadline, "client did not exit")
        sample(client, resources["client"])
        for process, _ in cdns:
            sample(process, resources["cdn"])
        time.sleep(0.025)
    check(client.returncode == 0 and lab.file_ok(output, name), f"transfer failed: {events(trace)[-3:]}")
    time.sleep(0.2)
    for role, paths in (("client", [trace]), ("cdn", [log for _, log in cdns])):
        limits = resources[role]
        limits["log_bytes"] = max(p.stat().st_size + p.with_suffix(".stderr").stat().st_size
                                  for p in paths)
        check(limits["log_bytes"] <= 256 * 1024, f"{role} logs exceeded 256 KiB")
        if sys.platform.startswith("linux"):
            check(limits["threads"] <= 64 and limits["fds"] <= 128, f"{role} resource excess")
            check(limits["rss_kib"] <= 256 * 1024, f"{role} RSS exceeded 256 MiB")
    chunks, measures, counts = [], [], []
    for path in logs:
        rows = chunk_rows(path)
        samples = [e for e in events(path) if e.get("path") in ("/probe", "/status")]
        check(rows and peak(rows) <= 8, "unused node or per-CDN chunk excess")
        check(samples and peak(samples) <= 1, "missing or overlapping measurements")
        counts.append(len(rows))
        chunks.extend(rows)
        measures.extend(samples)
    check(peak(chunks) <= 32 and peak(measures) <= 8, "global concurrency exceeded")
    check(len(chunks) == len({r["path"] for r in chunks}) == len(manifest["chunks"]),
          "duplicate or missing chunks on healthy links")
    return {"seed": seed, "file_size": manifest["file_size"], "chunks_per_cdn": counts,
            "chunk_peak": peak(chunks), "measurement_peak": peak(measures),
            "observed_maxima": resources, "verified_sha256": manifest["file_sha256"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=305)
    parser.add_argument("--lab-root", type=Path, help="volume for source data, chunks and logs")
    parser.add_argument("--output-root", type=Path, help="use a separate volume from /tmp")
    args = parser.parse_args()
    with (tempfile.TemporaryDirectory(dir=args.lab_root) as base,
          tempfile.TemporaryDirectory(dir=args.output_root) as out):
        lab = Lab(Path(base))
        try:
            print(json.dumps(exercise(lab, Path(out), args.seed)))
        finally:
            lab.stop()


if __name__ == "__main__":
    main()
