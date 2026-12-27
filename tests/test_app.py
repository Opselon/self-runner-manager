"""Unit tests for the accuracy-critical logic. Stdlib only:
    python3 -m unittest discover -s tests -v
"""
import os
import re
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
os.environ.setdefault("RUNNER_STATUS_DB", "/tmp/srm-test.db")
import app  # noqa: E402


class TestCounters(unittest.TestCase):
    def test_delta_normal(self):
        self.assertEqual(app.counter_delta(150, 100), 50)

    def test_delta_reset_never_negative(self):
        self.assertEqual(app.counter_delta(10, 999999), 10)

    def test_delta_first_read(self):
        self.assertEqual(app.counter_delta(10, None), 0)

    def test_physical_iface_filter(self):
        for good in ("eth0", "ens3", "enp1s0", "wlan0"):
            self.assertTrue(app.is_physical_iface(good), good)
        for virtual in ("lo", "docker0", "veth12ab", "br-abc", "wg0",
                        "awg-sw", "tun0", "tailscale0", "virbr0"):
            self.assertFalse(app.is_physical_iface(virtual), virtual)


class TestPercentile(unittest.TestCase):
    def test_empty(self):
        self.assertEqual(app.percentile([], 95), 0)

    def test_median_and_p95(self):
        vals = list(range(1, 101))
        self.assertIn(app.percentile(vals, 50), (50, 51))
        self.assertIn(app.percentile(vals, 95), (95, 96))

    def test_single(self):
        self.assertEqual(app.percentile([7], 95), 7)


class TestSplitSegments(unittest.TestCase):
    def test_cross_midnight_tehran(self):
        # 2026-12-24 20:00 UTC = 23:30 Tehran; 60 min job crosses midnight.
        start = 1766606400  # 2025-12-24 20:00:00 UTC
        segs = list(app.split_segments(start, start + 3600))
        days = {}
        for day, _wd, _h, mins in segs:
            days[day] = days.get(day, 0) + mins
        self.assertEqual(len(days), 2)
        self.assertAlmostEqual(sum(days.values()), 60.0)
        self.assertAlmostEqual(sorted(days.values())[0], 30.0)

    def test_total_minutes_preserved(self):
        start = 1766606400
        segs = list(app.split_segments(start, start + 95 * 60))
        self.assertAlmostEqual(sum(m for *_x, m in segs), 95.0)


class TestBusyUnion(unittest.TestCase):
    def test_overlap_counted_once(self):
        rows = [{"start": 0, "end": 3600}, {"start": 1800, "end": 5400}]
        self.assertEqual(app.union_busy_minutes(rows), 90)

    def test_disjoint(self):
        rows = [{"start": 0, "end": 600}, {"start": 3600, "end": 4200}]
        self.assertEqual(app.union_busy_minutes(rows), 20)


WORKER_LOG = """[2026-12-24 10:00:00Z INFO Worker] Job message:
{
  "k": "workflow",
  "v": "CI \\"quoted\\""
}
{
  "k": "repository",
  "v": "example-org/example-repo"
}
{
  "k": "run_id",
  "v": "12345"
}
{
  "k": "run_number",
  "v": "77"
}
{
  "k": "head_ref",
  "v": "feat/x"
}
{
  "k": "event_name",
  "v": "pull_request"
}
"DisplayName": "build (ubuntu)"
refs/pull/42/merge
{
  "k": "title",
  "v": "Fix \\"thing\\" now"
}
[2026-12-24 10:12:30Z INFO Worker] Job result after all job steps finish: Succeeded
[2026-12-24 10:12:31Z INFO Worker] Job completed.
"""


class TestParseWorker(unittest.TestCase):
    def test_parse_with_escaped_quotes(self):
        j = app.parse_worker_text(WORKER_LOG, "Worker_1.log")
        self.assertEqual(j["workflow"], 'CI "quoted"')
        self.assertEqual(j["pr_title"], 'Fix "thing" now')
        self.assertEqual(j["pr_number"], 42)
        self.assertEqual(j["result"], "Succeeded")
        self.assertFalse(j["running"])
        self.assertAlmostEqual(j["duration_min"], 12.52, places=1)

    def test_running_job(self):
        text = WORKER_LOG.split("Job result")[0]
        j = app.parse_worker_text(text, "Worker_2.log")
        self.assertTrue(j["running"])
        self.assertEqual(j["result"], "Running")

    def test_garbage(self):
        self.assertIsNone(app.parse_worker_text("hello", "Worker_3.log"))


class TestLabels(unittest.TestCase):
    def test_subset_matches(self):
        self.assertTrue(app.labels_match(
            ["self-hosted", "nexus-2core"],
            ["self-hosted", "Linux", "X64", "nexus-2core"]))

    def test_missing_label_no_match(self):
        self.assertFalse(app.labels_match(
            ["self-hosted", "windows"], ["self-hosted", "Linux"]))

    def test_case_insensitive(self):
        self.assertTrue(app.labels_match(["Self-Hosted"], ["self-hosted"]))

    def test_unknown(self):
        self.assertIsNone(app.labels_match(None, ["self-hosted"]))
        self.assertIsNone(app.labels_match(["self-hosted"], None))


class TestEta(unittest.TestCase):
    def test_eta_from_same_workflow_job(self):
        rows = [{"workflow": "CI", "job": "build", "result": "Succeeded",
                 "duration_min": d} for d in (10, 12, 11, 13, 12)]
        import time
        running = {"workflow": "CI", "job": "build",
                   "start": int(time.time()) - 300}
        eta = app.eta_for(rows, running)
        self.assertEqual(eta["based_on"], 5)
        self.assertAlmostEqual(eta["expected_min"], 12, delta=1)
        self.assertAlmostEqual(eta["remaining_min"], 7, delta=1)

    def test_eta_no_history(self):
        self.assertIsNone(app.eta_for([], {"workflow": "X", "job": "y",
                                           "start": 0}))


class TestCsvSafe(unittest.TestCase):
    def test_formula_neutralised(self):
        for v in ("=cmd", "+cmd", "-cmd", "@cmd"):
            self.assertTrue(app.csv_safe(v).startswith("'"))
        self.assertEqual(app.csv_safe("CI"), "CI")
        self.assertEqual(app.csv_safe(None), "")


class TestDownsample(unittest.TestCase):
    def test_bucket_average(self):
        rows = [{"ts": 1000 + i * 20, "cpu_pct": 50.0, "ram_used": 100,
                 "rx_rate": 10, "tx_rate": 5, "rx_total": i,
                 "tx_total": i, "disk_used": 7} for i in range(5000)]
        out, bucket = app.downsample(rows, max_points=100)
        self.assertLessEqual(len(out), 101)
        self.assertGreater(bucket, 20)
        self.assertEqual(out[0]["cpu_pct"], 50.0)

    def test_small_untouched(self):
        rows = [{"ts": 1, "cpu_pct": 1.0, "ram_used": 1, "rx_rate": 1,
                 "tx_rate": 1, "rx_total": 1, "tx_total": 1, "disk_used": 1}]
        out, bucket = app.downsample(rows)
        self.assertEqual((len(out), bucket), (1, 0))


class TestI18nSync(unittest.TestCase):
    def keys(self, name):
        path = os.path.join(os.path.dirname(__file__), "..", "lang", name)
        return set(re.findall(r'"(k\d+|disk_\w+|alert_\w+|failcat_\w+)"\s*:', open(path).read()))

    def test_en_fa_keys_in_sync(self):
        self.assertEqual(self.keys("en.js"), self.keys("fa.js"))


class TestWave3(unittest.TestCase):
    def test_classify_failure(self):
        self.assertEqual(app.classify_failure("Cancelled", ""), "cancelled")
        self.assertEqual(app.classify_failure("Failed", "No space left on device"), "disk")
        self.assertEqual(app.classify_failure("Failed", "connection reset by peer"), "network")
        self.assertEqual(app.classify_failure("Failed", "error[E0308]: mismatched types"), "build")
        self.assertEqual(app.classify_failure("Failed", "something odd"), "unknown")

    def test_extract_error_hint(self):
        self.assertEqual(app.extract_error_hint("x\n##[error]Process completed with exit code 1."),
                         "Process completed with exit code 1.")
        self.assertEqual(app.extract_error_hint("all good"), "")

    def test_queue_eta(self):
        live = {"state": "busy", "queued": [{"for_this_runner": True},
                                            {"for_this_runner": False}]}
        a = {"median_min": 10, "insights": {"eta": {"remaining_min": 5}}}
        self.assertEqual(app.queue_eta_min(live, a), 15)
        self.assertEqual(app.queue_eta_min({"state": "idle", "queued": []}, a), 0.0)

    def test_auth_open_when_unconfigured(self):
        self.assertTrue(app.auth_ok({}, ""))

    def test_error_hint_strict(self):
        self.assertEqual(app.extract_error_hint('"errorMessages": [],'), "")
        self.assertEqual(app.extract_error_hint("Error: boom happened"), "boom happened")

    def test_filter_queue_stale_and_foreign(self):
        q = [{"repo": "example-org/example-repo", "wait_min": 5},
             {"repo": "example-org/other-repo", "wait_min": 24000},
             {"repo": "example-org/third", "wait_min": 3}]
        app.REPOS = ["example-org/example-repo"]
        kept, stale = app.filter_queue(q, None, None)
        self.assertEqual([x["repo"] for x in kept], ["example-org/example-repo"])
        self.assertEqual(stale, 1)

    def test_queue_eta_over_expected_not_zero(self):
        live = {"state": "busy", "queued": []}
        a = {"median_min": 10, "insights": {"eta": {
            "remaining_min": 0, "p95_min": 20, "elapsed_min": 12}}}
        self.assertEqual(app.queue_eta_min(live, a), 8)

    def test_step_seconds(self):
        st = {"started_at": "2026-12-24T10:00:00Z",
              "completed_at": "2026-12-24T10:02:30Z"}
        self.assertEqual(app._step_seconds(st), 150)
        self.assertIsNone(app._step_seconds({}))


class TestWave4(unittest.TestCase):
    def test_version_tuple(self):
        self.assertGreater(app.version_tuple("2.340.0"), app.version_tuple("2.339.1"))
        self.assertEqual(app.version_tuple(""), (0,))

    def test_disk_forecast(self):
        samples = [{"ts": 1000000 + i * 3600, "disk_used": 10**10 + i * 10**8}
                   for i in range(30)]
        f = app.disk_forecast(samples, 2 * 10**10)
        self.assertIsNotNone(f["days_until_full"])
        self.assertGreater(f["bytes_per_day"], 0)
        flat = [{"ts": 1000000 + i * 3600, "disk_used": 10**10} for i in range(30)]
        self.assertIsNone(app.disk_forecast(flat, 2 * 10**10)["days_until_full"])
        self.assertIsNone(app.disk_forecast(samples[:3], 2 * 10**10))

    def test_duration_outliers(self):
        rows = [{"workflow": "CI", "job": "build", "result": "Succeeded",
                 "duration_min": 5, "start": i, "run_id": str(i),
                 "repository": "o/r", "pr_number": None} for i in range(10)]
        rows.append({"workflow": "CI", "job": "build", "result": "Succeeded",
                     "duration_min": 60, "start": 99, "run_id": "99",
                     "repository": "o/r", "pr_number": 7})
        out = app.duration_outliers(rows)
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["duration_min"], 60)


class TestWaves5to8(unittest.TestCase):
    def test_recon_diff(self):
        self.assertEqual(app.recon_diff(10.5, 10.0), 0.5)
        self.assertIsNone(app.recon_diff(None, 1))

    def test_alert_transitions(self):
        started, cleared = app.alert_transitions(
            ["disk_high"], [{"code": "queue_wait"}, {"code": "disk_high"}])
        self.assertEqual(started, ["queue_wait"])
        self.assertEqual(cleared, [])
        started, cleared = app.alert_transitions(["disk_high"], [])
        self.assertEqual(cleared, ["disk_high"])


class TestWaves9to12(unittest.TestCase):
    def test_slo_calc(self):
        r = app.slo_calc(100, 5, 90)
        self.assertTrue(r["met"]); self.assertEqual(r["budget_left"], 5)
        self.assertEqual(r["burn_rate"], 0.5)
        self.assertFalse(app.slo_calc(100, 20, 90)["met"])
        self.assertIsNone(app.slo_calc(0, 0, 90))

    def test_capacity_model(self):
        r = app.capacity_model(80, 110, 1000, monthly_cost_usd=10)
        self.assertTrue(r["recommend_second"])
        self.assertLess(r["projected_queue_p95_min"], 110)
        self.assertEqual(r["hosted_equiv_30d_usd"], 8.0)
        self.assertFalse(app.capacity_model(10, 2, 100)["recommend_second"])

    def test_traffic_delta(self):
        samples = [{"ts": 0, "rx_total": 100, "tx_total": 50},
                   {"ts": 600, "rx_total": 1100, "tx_total": 550}]
        self.assertEqual(app.traffic_delta(samples, 10, 590),
                         {"rx_bytes": 1000, "tx_bytes": 500})
        self.assertIsNone(app.traffic_delta(samples, 5000, 5600))
        self.assertIsNone(app.traffic_delta([], 0, 1))


class TestWaves13to14(unittest.TestCase):
    def test_webhook_signature(self):
        import hashlib, hmac as h
        body = b'{"action":"queued"}'
        sig = "sha256=" + h.new(b"s3cret", body, hashlib.sha256).hexdigest()
        self.assertTrue(app.verify_webhook_signature("s3cret", body, sig))
        self.assertFalse(app.verify_webhook_signature("s3cret", body, "sha256=00"))
        self.assertFalse(app.verify_webhook_signature("", body, sig))

    def test_handle_webhook_queue_and_snapshot(self):
        import os, tempfile
        fd, path = tempfile.mkstemp(suffix=".db"); os.close(fd)
        old = app.DB; app.DB = path; app._db_ready = False
        try:
            c = app.db()
            payload = {"action": "queued",
                       "repository": {"full_name": "example-org/example-repo"},
                       "workflow_job": {
                           "id": 42, "name": "build", "workflow_name": "CI",
                           "run_id": 7, "run_number": 3, "status": "queued",
                           "head_branch": "feat/x", "labels": ["self-hosted"],
                           "pull_requests": [{"number": 317}],
                           "created_at": "2026-12-25T12:00:00Z"}}
            r = app.handle_webhook(c, "workflow_job", payload, "d1")
            self.assertEqual(r["queue_depth"], 1)
            snap = app.queue_snapshot(c)
            self.assertEqual(snap["queued"][0]["position"], 1)
            self.assertEqual(snap["prs"][0]["pr_number"], 317)
            payload["action"] = "completed"
            payload["workflow_job"]["status"] = "completed"
            payload["workflow_job"]["conclusion"] = "success"
            app.handle_webhook(c, "workflow_job", payload, "d2")
            self.assertEqual(app.queue_snapshot(c)["queue_depth"], 0)
            c.close()
        finally:
            app.DB = old; app._db_ready = False; os.unlink(path)


class TestWave16(unittest.TestCase):
    def test_classify_cache(self):
        self.assertEqual(app.classify_cache("Rust toolchains", "toolchain"), "keep")
        self.assertEqual(app.classify_cache("Trivy DB cache", "cache"), "safe_now")
        self.assertEqual(app.classify_cache("Cargo registry/git", "cache"),
                         "on_repo_switch")

    def test_cleanup_plan(self):
        inv = {"disk_free": 100, "disk_pct": 90, "items": [
            {"label": "Trivy DB cache", "path": "/x/trivy", "bytes": 50,
             "cleanup": "safe_now", "needed_for": "scans"},
            {"label": "Cargo registry/git", "path": "/x/cargo", "bytes": 70,
             "cleanup": "on_repo_switch", "needed_for": "rust"},
            {"label": "Rust toolchains", "path": "/x/rustup", "bytes": 90,
             "cleanup": "keep", "needed_for": "keep"}]}
        plan = app.cleanup_plan_from(inv, busy=True)
        self.assertEqual(plan["reclaimable_now_bytes"], 50)
        self.assertEqual(plan["reclaimable_on_switch_bytes"], 70)
        self.assertTrue(plan["busy"])


class TestWave17(unittest.TestCase):
    def test_analysis_shape(self):
        import tempfile, time as _t
        self._old_db = app.DB
        app.DB = tempfile.mktemp(suffix=".db")
        c = app.db()
        now = int(_t.time())
        c.execute("INSERT INTO jobs VALUES('1','CI','build','r','1','1',"
                  "'a','push','main',?,?,5.0,'Succeeded',NULL,'','')",
                  (now - 3600, now - 3300))
        c.commit()
        out = app.analysis(c)
        self.assertEqual(out["24h"]["jobs"], 1)
        self.assertEqual(out["24h"]["success_pct"], 100.0)
        self.assertIn("verdict", out)
        c.close()
        app.DB = self._old_db


class TestMultiApiKey(unittest.TestCase):
    def test_each_line_is_a_separate_key(self):
        import tempfile
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write("# master\nkey-master\n\nkey-arshavin\n")
            path = f.name
        old = app.API_KEY_FILE
        app.API_KEY_FILE = path
        try:
            self.assertTrue(app.api_key_ok({"X-API-Key": "key-master"}))
            self.assertTrue(app.api_key_ok(
                {"Authorization": "Bearer key-arshavin"}))
            self.assertFalse(app.api_key_ok({"X-API-Key": "nope"}))
            self.assertFalse(app.api_key_ok({}))
        finally:
            app.API_KEY_FILE = old
            os.unlink(path)


class TestBugfixes(unittest.TestCase):
    def test_disk_forecast_ignores_pre_cleanup(self):
        total = 20_000_000_000
        samples = []
        # 12h at 95% then cleanup drop, then flat 80% for 12h
        for h in range(12):
            samples.append({"ts": h * 3600, "disk_used": int(total * .95)})
        for h in range(12, 25):
            samples.append({"ts": h * 3600, "disk_used": int(total * .80)})
        out = app.disk_forecast(samples, total)
        self.assertTrue(out is None or out["days_until_full"] is None)

    def test_rate_ok(self):
        ok, left = app.rate_ok("testkey", limit=2)
        self.assertTrue(ok)
        app.rate_ok("testkey", limit=2)
        ok, left = app.rate_ok("testkey", limit=2)
        self.assertFalse(ok)
        self.assertEqual(left, 0)

    def test_disk_forecast_growth(self):
        total = 20_000_000_000
        samples = [{"ts": h * 3600,
                    "disk_used": int(total * (.5 + h * .01))}
                   for h in range(25)]
        out = app.disk_forecast(samples, total)
        self.assertIsNotNone(out["days_until_full"])
        self.assertGreater(out["days_until_full"], 0)


if __name__ == "__main__":
    unittest.main()


class TestDeriveState(unittest.TestCase):
    FLEET = [
        {"name": "geneva-runner-leadgen", "status": "online", "busy": False},
        {"name": "geneva-runner-leadgen-light", "status": "online", "busy": True},
        {"name": "geneva-runner-nse", "status": "online", "busy": True},
        {"name": "germany-runner", "status": "offline", "busy": False},
    ]

    def test_busy_when_sibling_registration_busy(self):
        me = self.FLEET[0]
        self.assertEqual(
            app.derive_state(me, self.FLEET, None, "geneva-runner-leadgen"),
            "busy")

    def test_idle_when_all_siblings_idle(self):
        fleet = [dict(r, busy=False) for r in self.FLEET]
        self.assertEqual(
            app.derive_state(fleet[0], fleet, None, "geneva-runner-leadgen"),
            "idle")

    def test_unrelated_busy_runner_ignored(self):
        fleet = [dict(r, busy=False) for r in self.FLEET] + [
            {"name": "other-host-1", "status": "online", "busy": True}]
        self.assertEqual(
            app.derive_state(fleet[0], fleet, None, "geneva-runner-leadgen"),
            "idle")
