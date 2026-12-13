"""Integration checks using the course's real servers and fault proxy."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import subprocess
import sys
import tempfile
import unittest

from framework.common import get_bytes, sha256
from framework.data import make_file
from tools.public_tests import Lab, chunk_rows, events, peak


class DeliveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        lab = cls.lab = Lab(Path(tmp.name))
        cls.addClassCleanup(lab.stop)
        lab.token = secrets.token_hex(20)
        data = lab.root / "data"
        for file_id, size in (("empty", 0), ("tiny", 37), ("other", 128),
                              ("parallel", 18 * 32768 + 57), ("fault", 32768)):
            lab.manifests[file_id] = make_file(data, file_id, size, 32768)
        _, _, lab.origin_url = lab.service("framework.origin", "origin", {
            "data_root": str(data), "audit_path": str(lab.root / "origin.jsonl"),
            "chunk_access_token": lab.token})
        lab.cdn_a = lab.cdn("west")

    def test_startup_rejects_invalid_settings(self):
        lab = self.lab
        client = {"origin_url": lab.origin_url, "cdns": [{"id": "west", "url": lab.cdn_a}]}
        cdn = {"cdn_id": "east", "origin_url": lab.origin_url,
               "origin_chunk_token": lab.token, "cache_capacity_chunks": 1}
        for role, cfg in (("client", dict(client, connect_timeout_s=10**350)),
                          ("cdn", dict(cdn, read_idle_timeout_s=10**350)),
                          ("client", dict(client, cdns=client["cdns"] * 2)),
                          ("client", dict(client, probe_interval_s=0.09)),
                          ("client", dict(client, node_cooldown_s=5)),
                          ("client", dict(client, strategy="other")),
                          ("cdn", dict(cdn, cache_capacity_chunks=0))):
            with self.subTest(role=role, fields=list(cfg)):
                config = lab.config("invalid", cfg)
                result = subprocess.run([sys.executable, "-m", f"student.{role}",
                                         "--config", str(config)], capture_output=True,
                                        stdin=subprocess.DEVNULL, timeout=8)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertFalse(result.stdout)
                self.assertNotIn(b"Traceback", result.stderr)

    def test_origin_failure_not_cached(self):
        lab = self.lab
        upstream, log = lab.proxy("upstream", lab.origin_url, {"rules": [
            {"action": "corrupt", "count": 1}, {"action": "status", "status": 503, "count": 1}]})
        _, _, cdn = lab.service("student.cdn", "isolated", {
            "cdn_id": "isolated", "origin_url": upstream, "origin_chunk_token": lab.token,
            "cache_capacity_chunks": 1})
        self.assertEqual(get_bytes(cdn, "/chunk/unknown/0").status, 404)
        self.assertEqual(get_bytes(cdn, "/chunk/tiny/1").status, 404)
        for expected in (502, 502, 200, 200):
            response = get_bytes(cdn, "/chunk/tiny/0")
            self.assertEqual(response.status, expected)
        self.assertEqual(response.headers["x-cache"], "HIT")
        self.assertEqual(response.headers["x-chunk-sha256"], sha256(response.body))
        self.assertEqual(len(chunk_rows(log)), 3)
        for file_id in ("other", "tiny"):
            response = get_bytes(cdn, f"/chunk/{file_id}/0")
            self.assertEqual(response.headers["x-cache"], "MISS")
            self.assertEqual(sha256(response.body), lab.manifests[file_id]["file_sha256"])

    def test_same_chunk_concurrently(self):
        lab = self.lab
        url = lab.cdn("simultaneous")
        with ThreadPoolExecutor(max_workers=6) as workers:
            results = list(workers.map(lambda _: get_bytes(url, "/chunk/fault/0"), range(6)))
        self.assertTrue(all(sha256(r.body) == lab.manifests["fault"]["file_sha256"] for r in results))
        self.assertEqual(get_bytes(url, "/chunk/fault/0").headers["x-cache"], "HIT")

    def test_retry_after_and_truncation(self):
        lab = self.lab
        url, log = lab.proxy("wait", lab.cdn_a, {"rules": [
            {"action": "status", "status": 503, "retry_after": 1, "count": 1},
            {"action": "truncate", "after_bytes": 4096, "count": 1},
            {"action": "reset", "count": 1}]})
        code, out, _ = lab.download("wait", "fault", [("west", url)], node_cooldown_s=0.03,
                                    retry_backoff_s=0.02, max_attempts_per_chunk=4)
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "fault"))
        rows = chunk_rows(log)
        self.assertEqual([r["fault"] for r in rows], ["status", "truncate", "reset", None])
        self.assertGreaterEqual(rows[1]["received"] - rows[0]["body_end"], 0.99)
        self.assertEqual(len({r["request_id"] for r in rows}), 4)

    def test_attempt_limit(self):
        lab = self.lab
        url, log = lab.proxy("attempts", lab.cdn_a, {"rules": [
            {"action": "status", "status": 429, "retry_after": "999"}]})
        code, out, trace = lab.download("attempts", "tiny", [("west", url)], existing=b"keep",
                                        node_cooldown_s=0.04, retry_backoff_s=0.02,
                                        download_timeout_s=3, max_attempts_per_chunk=3)
        self.assertEqual(code, 1)
        self.assertEqual(len(chunk_rows(log)), 3)
        self.assertEqual(events(trace)[-2]["code"], "RETRY_EXHAUSTED")
        self.assertEqual((out / "result.bin").read_bytes(), b"keep")
        self.assertEqual(len(list(out.iterdir())), 1)

    def test_other_cdn_can_continue_during_retry_after(self):
        lab = self.lab
        a, log_a = lab.proxy("busy", lab.cdn_a, {"rules": [
            {"action": "status", "status": 503, "retry_after": 15}]})
        b, log_b = lab.proxy("free", lab.cdn_b, {"latency_ms": 15})
        code, out, _ = lab.download("other", "parallel", [("west", a), ("B", b)],
                                    download_timeout_s=8)
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "parallel"))
        self.assertEqual(len(chunk_rows(log_a)), 1)
        self.assertEqual(len(chunk_rows(log_b)), 19)
        self.assertEqual(len({r["path"] for r in chunk_rows(log_b)}), 19)

    def test_final_hash_mismatch_preserves_old_file(self):
        lab = self.lab
        data = lab.root / "data"
        manifest = make_file(data, "badwhole", 49158, 32768)
        manifest["file_sha256"] = "0" * 64
        (data / "badwhole" / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
        code, out, trace = lab.download("badwhole", "badwhole", [("west", lab.cdn_a)],
                                        existing=b"unchanged")
        self.assertEqual(code, 1)
        self.assertEqual(events(trace)[-2]["code"], "FILE_INTEGRITY_ERROR")
        self.assertEqual((out / "result.bin").read_bytes(), b"unchanged")
        self.assertEqual(len(list(out.iterdir())), 1)

    def test_node_disconnects_partway_through(self):
        lab = self.lab
        a, log_a = lab.proxy("falling", lab.cdn_a, {"rate_mbps": 4, "rules": [
            {"action": "stall", "seconds": 0.01, "count": 2}, {"action": "reset"}]})
        b, log_b = lab.proxy("survivor", lab.cdn_b, {"rate_mbps": 6})
        code, out, _ = lab.download("offline", "parallel", [("west", a), ("B", b)])
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "parallel"))
        rows = chunk_rows(log_a)
        self.assertEqual([r["status"] for r in rows[:2]], [200, 200])
        self.assertTrue(any(r["fault"] == "reset" for r in rows))
        self.assertIn(rows[2]["path"], [r["path"] for r in chunk_rows(log_b)])

    def test_deadline_cancels_stalled_measurement_and_chunk(self):
        lab = self.lab
        url, log = lab.proxy("stalled", lab.cdn_a, {"rules": [
            {"action": "stall", "seconds": 10, "all_paths": True}]})
        code, out, trace = lab.download("stalled", "tiny", [("west", url)], existing=b"keep",
                                        download_timeout_s=0.65)
        self.assertEqual(code, 1)
        rows = events(trace)
        self.assertEqual(rows[-2]["code"], "DOWNLOAD_DEADLINE")
        self.assertLess(rows[-2]["elapsed_ms"] - rows[1]["elapsed_ms"], 1800)
        self.assertTrue(chunk_rows(log))
        self.assertEqual((out / "result.bin").read_bytes(), b"keep")
        self.assertEqual(len(list(out.iterdir())), 1)

    def test_multiple_sources_and_measurement_limits(self):
        lab = self.lab
        nodes, logs = [], []
        for key in ("west", "east", "north"):
            cdn = lab.cdn_a if key == "west" else lab.cdn(key)
            url, log = lab.proxy("bounded-" + key, cdn, {"rate_mbps": 3, "latency_ms": 10})
            nodes.append((key, url))
            logs.append(log)
        code, out, _ = lab.download("bounded", "parallel", nodes, max_inflight_chunks=4,
                                    max_inflight_per_cdn=2, probe_interval_s=0.15)
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "parallel"))
        chunks = []
        for log in logs:
            rows = chunk_rows(log)
            self.assertTrue(rows)
            self.assertLessEqual(peak(rows), 2)
            chunks.extend(rows)
            measures = [r for r in events(log) if r.get("path") in ("/status", "/probe")]
            self.assertLessEqual(peak(measures), 1)
            for path in ("/probe", "/status"):
                times = [r["received"] for r in measures if r["path"] == path]
                self.assertGreaterEqual(len(times), 2)
                self.assertGreaterEqual(times[-1] - times[0], 0.15 * (len(times) - 1) - 0.06)
        self.assertLessEqual(peak(chunks), 4)
        self.assertEqual(len(chunks), len({r["path"] for r in chunks}))

    def test_budget_for_slow_but_continuous_body(self):
        lab = self.lab
        url, log = lab.proxy("slowbody", lab.cdn_a, {"rate_mbps": 0.25})
        code, out, trace = lab.download("slowbody", "fault", [("west", url)],
                                        read_idle_timeout_s=1, body_deadline_s=0.37,
                                        max_attempts_per_chunk=1, existing=b"original")
        self.assertEqual(code, 1)
        self.assertEqual([r["code"] for r in events(trace) if r["event"] == "attempt_failed"],
                         ["BODY_DEADLINE"])
        self.assertEqual((out / "result.bin").read_bytes(), b"original")

    def test_idle_timeout_only_retries_the_failed_chunk(self):
        lab = self.lab
        url, log = lab.proxy("idle", lab.cdn_a, {"rules": [
            {"action": "stall", "chunk": 1, "seconds": 2, "count": 1}]})
        code, out, trace = lab.download("idle", "parallel", [("west", url)],
                                        read_idle_timeout_s=0.4, node_cooldown_s=0.08,
                                        max_inflight_per_cdn=2, retry_backoff_s=0.02)
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "parallel"))
        self.assertIn("NETWORK_TIMEOUT", [r.get("code") for r in events(trace)])
        paths = [r["path"] for r in chunk_rows(log)]
        self.assertEqual(paths.count("/chunk/parallel/1"), 2)
        self.assertEqual(len(paths), len(lab.manifests["parallel"]["chunks"]) + 1)
        estimates = [row for row in events(trace) if row.get("sample_kind") == "chunk"]
        self.assertEqual([row["samples"] for row in estimates], list(range(1, len(paths))))
        self.assertTrue(all(row["estimate"] > 0 and row["unit"] == "Mbps" for row in estimates))

    def test_interactive_task_resets_quarantine(self):
        lab = self.lab
        url, _ = lab.proxy("interactive", lab.cdn_a, {"rules": [
            {"action": "corrupt", "count": 1}]})
        output = lab.root / "interactive-out"
        config = lab.config("interactive", {"origin_url": lab.origin_url, "output_root": str(output),
            "cdns": [{"id": "west", "url": url}], "download_timeout_s": 4})
        with subprocess.Popen([sys.executable, "-u", "-m", "student.client", "--config", str(config)],
                              stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as process:
            try:
                self.assertEqual(json.loads(process.stdout.readline())["event"], "ready")
                for i, expected in enumerate(("download_failed", "download_complete")):
                    cmd = {"command": "DOWNLOAD", "file_id": "tiny", "request_id": str(i),
                           "output_path": "result.bin"}
                    print(json.dumps(cmd), file=process.stdin, flush=True)
                    rows = []
                    for line in process.stdout:
                        row = json.loads(line)
                        rows.append(row["event"])
                        if row["event"] in ("download_failed", "download_complete", "command_error"):
                            break
                    self.assertEqual(rows.count("download_started"), 1)
                    self.assertEqual(rows[-1], expected)
                    self.assertEqual(row["request_id"], str(i))
                rest, _ = process.communicate("EXIT\n", timeout=5)
                self.assertEqual([json.loads(line)["event"] for line in rest.splitlines()],
                                 ["exit_pending", "stopped"])
                self.assertTrue(lab.file_ok(output, "tiny"))
            finally:
                if process.poll() is None:
                    process.kill()

    def test_late_success_does_not_cancel_retry_after(self):
        lab = self.lab
        url, log = lab.proxy("late", lab.cdn_a, {"rules": [
            {"action": "stall", "seconds": 0.25, "chunk": 0, "count": 1},
            {"action": "status", "status": 503, "retry_after": 1, "chunk": 1, "count": 1}]})
        code, out, _ = lab.download("late", "parallel", [("west", url)], max_inflight_per_cdn=2,
                                    node_cooldown_s=0.08, retry_backoff_s=0.02)
        rows = sorted(chunk_rows(log), key=lambda r: r["received"])
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "parallel"))
        busy = next(r for r in rows if r["status"] == 503)
        self.assertGreater(rows[2]["received"] - busy["body_end"], 0.99)
        self.assertGreaterEqual(rows[3]["received"], rows[2]["body_end"])

    def test_empty_replaces_existing(self):
        lab = self.lab
        code, out, _ = lab.download("zero", "empty", [("west", lab.cdn_a)], existing=b"old")
        self.assertEqual(code, 0)
        self.assertTrue(lab.file_ok(out, "empty"))

    def test_path_and_size_limits(self):
        lab = self.lab
        output = lab.root / "paths"
        config = lab.config("paths", {"origin_url": lab.origin_url, "output_root": str(output),
            "cdns": [{"id": "west", "url": lab.cdn_a}], "max_file_size_bytes": 64})
        outside = lab.root / "outside.bin"
        outside.write_bytes(b"original")
        paths = ["../outside.bin", str(outside), str(output / "absolute.bin")]
        output.mkdir()
        try:
            (output / "link").symlink_to(lab.root, target_is_directory=True)
            paths.append("link/outside.bin")
        except OSError:
            if sys.platform != "win32":
                raise
        for path in paths + ["too-large.bin", "child/result.bin"]:
            file_id = "other" if path == "too-large.bin" else "tiny"
            result = subprocess.run([sys.executable, "-m", "student.client", "--config", str(config),
                                     "--download", file_id, "--output", path],
                                    capture_output=True, timeout=10)
            self.assertEqual(result.returncode, 0 if path == "child/result.bin" else 1, result.stdout)
        self.assertEqual(outside.read_bytes(), b"original")
        self.assertFalse((output / "too-large.bin").exists())
        self.assertFalse((output / "absolute.bin").exists())
        self.assertTrue(lab.file_ok(output / "child", "tiny"))


if __name__ == "__main__":
    unittest.main()
