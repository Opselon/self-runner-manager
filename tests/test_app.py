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
        # Fleet-wide queue: other repos kept, only stale dropped.
        self.assertEqual([x["repo"] for x in kept],
                         ["example-org/example-repo", "example-org/third"])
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


def _fleet():
    return [
        {"name": "geneva-runner-leadgen", "repo": "o/leadgen",
         "status": "online", "busy": True, "is_this": True,
         "labels": ["self-hosted", "linux", "geneva"]},
        {"name": "geneva-runner-leadgen-light", "repo": "o/leadgen",
         "status": "online", "busy": False, "is_this": False,
         "labels": ["self-hosted", "linux", "geneva", "light"]},
        {"name": "geneva-runner-nse", "repo": "o/nse",
         "status": "online", "busy": False, "is_this": False,
         "labels": ["self-hosted", "linux", "geneva"]},
        {"name": "hetzner-runner-leadgen", "repo": "o/leadgen",
         "status": "online", "busy": True, "is_this": False,
         "labels": ["self-hosted", "linux", "hetzner-de"]},
        {"name": "hetzner-runner-nse", "repo": "o/nse",
         "status": "online", "busy": False, "is_this": False,
         "labels": ["self-hosted", "linux", "hetzner-de"]},
    ]


class TestMultiRunnerFleet(unittest.TestCase):
    def test_host_derivation(self):
        self.assertEqual(app.host_of("geneva-runner-leadgen"), "geneva")
        self.assertEqual(app.host_of("hetzner-runner-nse"), "hetzner")
        self.assertEqual(app.host_of("geneva-runner-leadgen-light"), "geneva")
        self.assertEqual(app.host_of("anything", ["host-Frankfurt-1"]),
                         "frankfurt-1")
        self.assertEqual(app.host_of("solo-box"), "solo-box")
        self.assertEqual(app.host_of(""), "")

    def test_fleet_hosts_grouping(self):
        hosts = app.fleet_hosts(_fleet(), "geneva-runner-leadgen")
        self.assertEqual([h["host"] for h in hosts], ["geneva", "hetzner"])
        g, h = hosts
        self.assertTrue(g["is_this_host"]); self.assertFalse(h["is_this_host"])
        self.assertEqual((g["online"], g["busy"], g["idle"]), (3, 1, 2))
        self.assertEqual(g["repos"], ["o/leadgen", "o/nse"])
        self.assertIn("light", g["labels"])
        self.assertEqual(g["state"], "busy")
        summ = app.fleet_summary(_fleet(), "geneva-runner-leadgen")
        self.assertEqual((summ["online_hosts"], summ["busy_hosts"],
                          summ["idle_hosts"]), (2, 2, 0))
        self.assertEqual(summ["registrations"], 5)

    def test_sibling_light_same_host_hetzner_not(self):
        sibs = app.sibling_runner_names("geneva-runner-leadgen", _fleet())
        self.assertIn("geneva-runner-leadgen-light", sibs)
        self.assertIn("geneva-runner-nse", sibs)
        self.assertNotIn("hetzner-runner-leadgen", sibs)
        # Local idle but hetzner busy: local state idle, fleet busy.
        fleet = [dict(r, busy=(r["name"].startswith("hetzner")))
                 for r in _fleet()]
        self.assertEqual(app.derive_state(
            fleet[0], fleet, None, "geneva-runner-leadgen"), "idle")
        self.assertEqual(app.derive_fleet_state(fleet), "busy")

    def test_eligible_hosts_distinct_not_registrations(self):
        # geneva has 2 leadgen registrations but is ONE parallel slot.
        hosts = app.eligible_hosts(_fleet(), "o/leadgen",
                                   ["self-hosted", "linux"])
        self.assertEqual(hosts, ["geneva", "hetzner"])
        # Label-restricted: hetzner-de only lands on hetzner.
        self.assertEqual(app.eligible_hosts(
            _fleet(), "o/leadgen", ["self-hosted", "hetzner-de"]),
            ["hetzner"])
        # Repo-restricted + offline excluded + unknown labels.
        fleet = _fleet()
        fleet[3] = dict(fleet[3], status="offline")
        self.assertEqual(app.eligible_hosts(
            fleet, "o/leadgen", ["self-hosted", "hetzner-de"]), [])
        self.assertIsNone(app.eligible_hosts(_fleet(), "o/leadgen", None))

    def test_annotate_eligibility_keeps_for_this_runner(self):
        item = {"repo": "o/leadgen",
                "job_labels": ["self-hosted", "hetzner-de"]}
        app.annotate_eligibility(item, _fleet(), "geneva-runner-leadgen")
        self.assertFalse(item["for_this_runner"])  # not Geneva
        self.assertTrue(item["for_fleet"])
        self.assertEqual(item["eligible_hosts"], ["hetzner"])

    def _live(self, fleet, n_queued):
        queued = []
        for i in range(n_queued):
            q = {"repo": "o/leadgen",
                 "job_labels": ["self-hosted", "linux"]}
            app.annotate_eligibility(q, fleet, "geneva-runner-leadgen")
            queued.append(q)
        return {"state": "busy", "fleet": fleet, "queued": queued,
                "runner_name": "geneva-runner-leadgen"}

    def test_eta_two_hosts_beats_one(self):
        a = {"median_min": 10, "insights": {"eta": {"remaining_min": 10}}}
        two = self._live(_fleet(), 2)  # both hosts busy, 2 queued
        eta2 = app.queue_eta_min(two, a)
        self.assertEqual([q["eta_start_min"] for q in two["queued"]],
                         [10.0, 10.0])  # parallel, not serial 10/20
        self.assertEqual(eta2, 20.0)
        one_fleet = _fleet()[:3]  # geneva registrations only
        one = self._live(one_fleet, 2)
        eta1 = app.queue_eta_min(one, a)
        self.assertEqual([q["eta_start_min"] for q in one["queued"]],
                         [10.0, 20.0])
        self.assertEqual(eta1, 30.0)
        self.assertLess(eta2, eta1)

    def test_eta_no_eligible_host_is_none_not_zero(self):
        fleet = [dict(r, status="offline") for r in _fleet()]
        live = self._live(fleet, 1)
        a = {"median_min": 10, "insights": {"eta": {"remaining_min": 5}}}
        self.assertIsNone(app.queue_eta_min(live, a))

    def test_eta_label_restricted_pool(self):
        # Idle geneva cannot take a hetzner-de job: ETA waits on hetzner.
        fleet = _fleet()
        fleet[0] = dict(fleet[0], busy=False)
        q = {"repo": "o/leadgen",
             "job_labels": ["self-hosted", "hetzner-de"]}
        app.annotate_eligibility(q, fleet, "geneva-runner-leadgen")
        live = {"state": "idle", "fleet": fleet, "queued": [q],
                "runner_name": "geneva-runner-leadgen"}
        a = {"median_min": 10, "insights": {"eta": {"remaining_min": 7}}}
        app.queue_eta_min(live, a)
        self.assertEqual(q["eta_start_min"], 7.0)
        self.assertEqual(q["eta_host"], "hetzner")

    def test_capacity_second_present_flips_recommendation(self):
        r = app.capacity_model(90, 60, 1000, online_hosts=2, busy_hosts=2)
        self.assertTrue(r["second_runner_present"])
        self.assertFalse(r["recommend_second"])
        self.assertEqual(r["online_hosts"], 2)
        self.assertEqual(r["projected_hosts"], 3)
        self.assertIn("2->3", r["projection_basis"])
        self.assertIn("measured", r["projection_basis"])
        # 2->3 factor is gentler than the old fixed 0.35x.
        self.assertGreater(r["projected_queue_p95_min"], 60 * 0.35)
        r1 = app.capacity_model(90, 60, 1000, online_hosts=1, busy_hosts=1)
        self.assertFalse(r1["second_runner_present"])
        self.assertTrue(r1["recommend_second"])
        self.assertAlmostEqual(r1["projected_queue_p95_min"], 21.2, places=1)

    def test_persisted_snapshot_drives_queue_kpi_factors(self):
        import tempfile, time as _t
        old = app.DB
        app.DB = tempfile.mktemp(suffix=".db"); app._db_ready = False
        try:
            c = app.db()
            live = {"source": "github", "fleet": _fleet(),
                    "runner_name": "geneva-runner-leadgen"}
            live["fleet_summary"] = app.fleet_summary(
                live["fleet"], live["runner_name"])
            live["fleet_hosts"] = app.fleet_hosts(
                live["fleet"], live["runner_name"])
            self.assertIsNotNone(app.persist_fleet_snapshot(c, live))
            # Local/empty reads never overwrite the measurement.
            self.assertIsNone(app.persist_fleet_snapshot(
                c, {"source": "local", "fleet": []}))
            snap = app.load_fleet_snapshot(c)
            self.assertEqual(snap["summary"]["online_hosts"], 2)
            # Queue ETA from snapshot: hetzner-de job, hetzner busy
            # running (eta_finish 0.5 floor) then queued starts there.
            now = int(_t.time())
            c.execute("INSERT INTO queue_items VALUES(?,?,?,?,?,?,?,?,?,"
                      "?,?,?,?,?,?,?,?)",
                      ("j1", "o/leadgen", "CI", "build", "7", 3, None,
                       "main", "in_progress", None,
                       '["self-hosted","hetzner-de"]',
                       "hetzner-runner-leadgen", now - 600, now - 600,
                       None, now, ""))
            c.execute("INSERT INTO queue_items VALUES(?,?,?,?,?,?,?,?,?,"
                      "?,?,?,?,?,?,?,?)",
                      ("j2", "o/leadgen", "CI", "build", "8", 4, None,
                       "main", "queued", None,
                       '["self-hosted","hetzner-de"]', "",
                       now - 60, None, None, now, ""))
            c.execute("INSERT INTO queue_items VALUES(?,?,?,?,?,?,?,?,?,"
                      "?,?,?,?,?,?,?,?)",
                      ("j3", "o/leadgen", "CI", "build", "9", 5, None,
                       "main", "queued", None,
                       '["self-hosted","no-such-label"]', "",
                       now - 30, None, None, now, ""))
            c.commit()
            qs = app.queue_snapshot(c)
            self.assertEqual(qs["fleet"]["online_hosts"], 2)
            by_id = {r["job_id"]: r for r in qs["queued"]}
            self.assertEqual(by_id["j2"]["eligible_hosts"], ["hetzner"])
            self.assertIsNotNone(by_id["j2"]["eta_start_min"])
            self.assertGreater(by_id["j2"]["eta_start_min"], 0)
            self.assertIsNone(by_id["j3"]["eta_start_min"])  # no host
            # KPI + scale factors: exactly 20/60, fleet values measured.
            c.execute("DELETE FROM kv WHERE k='kpis'"); c.commit()
            k = app.kpis(c)
            self.assertEqual(k["kpi_count"], 26)
            kv = {x["kpi"]: x["value"] for x in k["kpis"]}
            self.assertEqual(kv["fleet_active_hosts"], 3)  # local + 2 fleet
            self.assertEqual(kv["fleet_capacity_hours_24h"], 72)
            self.assertEqual(kv["fleet_busy_hosts"], 2)
            f = app.scale_to_zero_factors(c)
            self.assertEqual(f["factor_count"], 60)
            fv = {x["factor"]: x["value"] for x in f["factors"]}
            self.assertEqual(fv["fleet_online_hosts"], 2)
            self.assertEqual(fv["fleet_busy_hosts"], 2)
            c.close()
        finally:
            app.DB = old; app._db_ready = False

    def test_reconcile_no_misattribution(self):
        import tempfile
        old = app.DB
        app.DB = tempfile.mktemp(suffix=".db"); app._db_ready = False
        try:
            c = app.db()
            live = {"source": "github",
                    "runner": {"name": "geneva-runner-leadgen"},
                    "current": {"run_id": 1, "repo": "o/leadgen",
                                "workflow": "CI", "job_name": "build",
                                "runner_name": "hetzner-runner-leadgen"},
                    "currents": [{"run_id": 1, "repo": "o/leadgen",
                                  "workflow": "CI", "job_name": "build",
                                  "runner_name": "hetzner-runner-leadgen"}],
                    "queued": [{"run_id": 2, "repo": "o/nse",
                                "workflow": "CI", "wait_min": 3,
                                "job_labels": ["self-hosted"]}]}
            app.reconcile_queue(c, live)
            rows = {r[0]: r[1] for r in c.execute(
                "SELECT run_id, runner_name FROM queue_items")}
            self.assertEqual(rows["1"], "hetzner-runner-leadgen")
            self.assertEqual(rows["2"], "")  # queued: no runner yet
            c.close()
        finally:
            app.DB = old; app._db_ready = False


def _fake_metrics(**kw):
    m = {"hostname": "geneva-box", "ts": 1700000000,
         "app_version": app.APP_VERSION, "runner_name": "geneva-runner-x",
         "uptime_s": 90061, "cpu_pct": 42.0, "cpu_cores": 2,
         "cpu_per_core": [50.0, 34.0], "cpu_steal_pct": 0.0,
         "cpu_iowait_pct": 1.0, "load": [1.5, 1.0, 0.5],
         "ram_total": 4000, "ram_used": 3000, "ram_available": 1000,
         "swap_total": 2000, "swap_used": 500,
         "disk_total": 10000, "disk_used": 8000, "disk_avail": 2000,
         "disk_pct": 80.0, "rx_rate": 100, "tx_rate": 50,
         "rx_total": 12345, "tx_total": 6789}
    m.update(kw)
    return m


class TestMultiHost(unittest.TestCase):
    def setUp(self):
        import tempfile
        self._old = (app.HOSTS_FILE, app.HOST_NAME, app.HOST_LABEL,
                     app._host_fetch, app.DB, app._db_ready)
        self.tmp = tempfile.mkdtemp()
        app.HOST_NAME = "geneva"; app.HOST_LABEL = "Geneva"
        app.DB = os.path.join(self.tmp, "t.db"); app._db_ready = False
        app._host_cache.clear(); app._host_refreshing.clear()
        app._host_seen_since.clear(); app._host_sample_last.clear()
        app._agent_metrics_cache.clear()
        self.c = app.db()

    def tearDown(self):
        self.c.close()
        (app.HOSTS_FILE, app.HOST_NAME, app.HOST_LABEL,
         app._host_fetch, app.DB, app._db_ready) = self._old
        app._host_cache.clear(); app._host_refreshing.clear()
        app._host_seen_since.clear(); app._host_sample_last.clear()
        app._agent_metrics_cache.clear()

    def _registry(self, hosts):
        import json as _json
        path = os.path.join(self.tmp, "hosts.json")
        with open(path, "w") as f:
            _json.dump({"hosts": hosts}, f)
        app.HOSTS_FILE = path
        return path

    def test_registry_parsing_local_auto_and_dedupe(self):
        hosts = app.parse_hosts_registry({"hosts": [
            {"name": "Hetzner", "label": "Hetzner DE",
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics",
             "key_file": "/etc/runner-status/hetzner-key",
             "disk_paths": [{"label": "root", "path": "/"},
                            {"label": "bad", "path": "relative"}]},
            {"name": "hetzner", "metrics_url": "http://dup/"},
            {"name": "bad url", "metrics_url": "ftp://x/"},
            {"name": "evil", "metrics_url": "javascript:alert(1)"},
        ]}, local_name="geneva")
        self.assertEqual([h["name"] for h in hosts], ["geneva", "hetzner"])
        self.assertTrue(hosts[0]["local"])
        self.assertIsNone(hosts[0]["metrics_url"])
        self.assertEqual(hosts[1]["disk_paths"],
                         [{"label": "root", "path": "/"}])
        # Bare list form + local entry with a URL is still local.
        hosts = app.parse_hosts_registry(
            [{"name": "geneva", "label": "Geneva",
              "metrics_url": "http://self/"}], local_name="geneva")
        self.assertEqual(len(hosts), 1)
        self.assertTrue(hosts[0]["local"])
        self.assertIsNone(hosts[0]["metrics_url"])
        # No registry at all: just the local host.
        self.assertEqual([h["name"] for h in
                          app.parse_hosts_registry(None, "geneva")],
                         ["geneva"])

    def test_host_metrics_shape(self):
        out = app.host_metrics(self.c, disk_paths=[
            {"label": "root", "path": "/"},
            {"label": "tmp", "path": self.tmp}],
            m=_fake_metrics())
        self.assertEqual(out["host"], "geneva")
        r = out["resources"]
        for k in ("cpu_pct", "cpu_cores", "cpu_per_core", "load",
                  "ram_total", "ram_used", "ram_available", "ram_pct",
                  "swap_total", "swap_used", "swap_pct", "disk_total",
                  "disk_used", "disk_avail", "disk_pct", "disks",
                  "uptime_s", "rx_rate", "tx_rate", "rx_total",
                  "tx_total", "hostname", "ts"):
            self.assertIn(k, r, k)
        self.assertEqual(r["ram_pct"], 75.0)
        self.assertEqual(r["swap_pct"], 25.0)
        self.assertEqual(r["disks"][0]["label"], "root")
        self.assertEqual([d["label"] for d in r["disks"]], ["root", "tmp"])
        self.assertGreater(r["disks"][1]["total"], 0)
        # Hub->agent disk_paths param round-trips, junk dropped.
        self.assertEqual(
            app.parse_disk_paths_param("root|/,data|/var/lib,xx,rel|no"),
            [{"label": "root", "path": "/"},
             {"label": "data", "path": "/var/lib"}])

    def test_agent_metrics_memoized_10s(self):
        calls = []
        old = app.metrics
        app.metrics = lambda c: calls.append(1) or _fake_metrics()
        try:
            app.host_metrics(self.c, [])
            app.host_metrics(self.c, [])
        finally:
            app.metrics = old
        self.assertEqual(len(calls), 1)

    def _live(self):
        import time as _t
        now = int(_t.time())
        return {"fleet": _fleet(), "currents": [
            {"repo": "o/leadgen", "pr_number": 12, "workflow": "CI",
             "job_name": "build", "branch": "feat/x", "run_id": 99,
             "run_number": 7, "html_url": "https://gh/runs/99",
             "runner_name": "hetzner-runner-leadgen",
             "host": "hetzner", "started_at": now - 600,
             "steps": {"done": 3, "total": 6, "current": "test"}},
            {"repo": "o/leadgen", "pr_number": 11, "workflow": "CI",
             "job_name": "build", "runner_name": "geneva-runner-leadgen",
             "host": "geneva", "started_at": now - 300}],
            "queued": [{"repo": "o/leadgen", "pr_number": 13,
                        "workflow": "CI", "wait_min": 2.0,
                        "eta_start_min": 5.0,
                        "eligible_hosts": ["geneva", "hetzner"]}]}

    def test_aggregation_fake_remote_and_cache(self):
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "hetzner", "label": "Hetzner",
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics",
             "key_file": "/etc/runner-status/hetzner-key"}])
        calls = []
        def fake(host):
            calls.append(host["name"])
            return app.host_metrics(
                self.c, [], m=_fake_metrics(hostname="hetzner-box",
                                            cpu_pct=77.0))["resources"]
        app._host_fetch = fake
        out = app.hosts_payload(self.c, live=self._live(),
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([h["name"] for h in out["hosts"]],
                         ["geneva", "hetzner"])
        g, h = out["hosts"]
        # Identical resource shape on both hosts.
        self.assertEqual(set(g["resources"]), set(h["resources"]))
        self.assertEqual(h["resources"]["cpu_pct"], 77.0)
        self.assertTrue(h["online"]); self.assertFalse(h["stale"])
        self.assertEqual((h["registrations_online"],
                          h["registrations_busy"],
                          h["registrations_idle"]), (2, 1, 1))
        job = h["current_jobs"][0]
        self.assertEqual((job["repo"], job["pr_number"],
                          job["workflow"]), ("o/leadgen", 12, "CI"))
        self.assertAlmostEqual(job["elapsed_min"], 10.0, delta=0.2)
        self.assertIsNotNone(job["eta_finish_min"])
        self.assertEqual(job["progress_pct"], 50.0)
        reg = next(r for r in h["registrations"] if r["busy"])
        self.assertEqual(reg["current_job"]["pr_number"], 12)
        idle = next(r for r in h["registrations"] if not r["busy"])
        self.assertIsNone(idle["current_job"])
        self.assertEqual([q["pr_number"] for q in h["queue_eligible"]],
                         [13])
        self.assertEqual(out["queue"][0]["eligible_hosts"],
                         ["geneva", "hetzner"])
        self.assertEqual(out["summary"]["online_hosts"], 2)
        # Secrets/URLs never leave the hub.
        import json as _json
        blob = _json.dumps(out)
        self.assertNotIn("10.0.0.2", blob)
        self.assertNotIn("hetzner-key", blob)
        # 15s cache: second payload does not re-poll.
        app.hosts_payload(self.c, live=self._live(),
                          local_metrics=_fake_metrics(), block_remote=True)
        self.assertEqual(calls, ["hetzner"])
        # Compact summary for /api/v1/status.
        summ = app.hosts_summary(out)
        self.assertEqual(summ[1]["cpu_pct"], 77.0)
        self.assertEqual(summ[1]["current_jobs"][0]["pr_number"], 12)

    def test_stale_fallback_on_remote_error(self):
        import time as _t
        self._registry([
            {"name": "hetzner", "label": "Hetzner",
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics"}])
        good = app.host_metrics(self.c, [], m=_fake_metrics())["resources"]
        app._host_cache["hetzner"] = {
            "t": _t.time() - 3600, "resources": good, "error": None}
        def boom(host):
            raise TimeoutError("slow")
        app._host_fetch = boom
        out = app.hosts_payload(self.c, live=self._live(),
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        h = next(x for x in out["hosts"] if x["name"] == "hetzner")
        self.assertEqual(h["resources"]["cpu_pct"], 42.0)  # last good
        self.assertTrue(h["stale"])
        self.assertGreaterEqual(h["age_s"], 3590)
        self.assertEqual(h["error"], "TimeoutError")
        self.assertFalse(h["agent_online"])
        self.assertTrue(h["online"])  # registrations still online
        # Never-seen host that fails: no resources, honest offline agent.
        app._host_cache.clear()
        out = app.hosts_payload(self.c, live=self._live(),
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        h = next(x for x in out["hosts"] if x["name"] == "hetzner")
        self.assertIsNone(h["resources"])
        self.assertEqual(h["error"], "TimeoutError")

    def test_config_only_add_host_and_unregistered_fleet_host(self):
        # Start: local only. Fleet already sees hetzner -> shown with
        # no_agent resources rather than invisible.
        self._registry([{"name": "geneva", "label": "Geneva"}])
        out = app.hosts_payload(self.c, live=self._live(),
                                local_metrics=_fake_metrics())
        h = next(x for x in out["hosts"] if x["name"] == "hetzner")
        self.assertTrue(h["unregistered"])
        self.assertIsNone(h["resources"])
        self.assertEqual(h["error"], "no_agent")
        self.assertEqual(len(h["registrations"]), 2)
        # Config-only: add two remote entries, no code change, both
        # appear with resources on the next payload.
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "hetzner", "label": "Hetzner",
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics"},
            {"name": "frankfurt", "label": "Frankfurt",
             "metrics_url": "http://10.0.0.3:18080/api/v1/host-metrics"}])
        app._host_fetch = lambda host: app.host_metrics(
            self.c, [], m=_fake_metrics())["resources"]
        out = app.hosts_payload(self.c, live=self._live(),
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([x["name"] for x in out["hosts"]],
                         ["geneva", "hetzner", "frankfurt"])
        self.assertTrue(all(x["resources"] for x in out["hosts"]))
        # Broken registry file: local host survives, error surfaced.
        with open(app.HOSTS_FILE, "w") as f:
            f.write("{not json")
        hosts, err = app.load_hosts()
        self.assertEqual([x["name"] for x in hosts], ["geneva"])
        self.assertIsNotNone(err)

    # --- active-only: gone servers are pruned, not hidden -----------

    def _live_with_dead(self):
        live = self._live()
        live["fleet"] = live["fleet"] + [
            {"name": "germany-runner", "repo": "o/nse",
             "status": "offline", "busy": False,
             "labels": ["self-hosted", "linux"]},
            {"name": "nexus-isolated-temp", "repo": "o/nse",
             "status": "offline", "busy": False,
             "labels": ["self-hosted"]},
            {"name": "geneva-runner-old", "repo": "o/nse",
             "status": "offline", "busy": False,
             "labels": ["self-hosted", "geneva"]}]
        return live

    def test_offline_hosts_and_registrations_pruned_everywhere(self):
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "hetzner", "label": "Hetzner",
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics"}])
        app._host_fetch = lambda host: app.host_metrics(
            self.c, [], m=_fake_metrics())["resources"]
        live = self._live_with_dead()
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        # Exactly the live servers; dead hosts absent from the API.
        self.assertEqual([h["name"] for h in out["hosts"]],
                         ["geneva", "hetzner"])
        self.assertEqual(out["summary"]["hosts"], 2)
        self.assertEqual(out["summary"]["registrations"], 5)
        geneva = out["hosts"][0]
        self.assertNotIn("geneva-runner-old",
                         [r["name"] for r in geneva["registrations"]])
        import json as _json
        blob = _json.dumps(out)
        self.assertNotIn("germany", blob)
        self.assertNotIn("nexus-isolated-temp", blob)
        # Fleet grouping/summary pruned at the source too.
        fh = app.fleet_hosts(live["fleet"], "geneva-runner-leadgen")
        self.assertEqual([g["host"] for g in fh], ["geneva", "hetzner"])
        fs = app.fleet_summary(live["fleet"], "geneva-runner-leadgen")
        self.assertEqual((fs["hosts"], fs["online_hosts"],
                          fs["registrations"],
                          fs["online_registrations"]), (2, 2, 5, 5))
        self.assertEqual(fs["host_names"], ["geneva", "hetzner"])
        # Persisted snapshot holds no dead registrations.
        snap = app.persist_fleet_snapshot(
            self.c, {"source": "github", "fleet": live["fleet"],
                     "runner_name": "geneva-runner-leadgen"})
        self.assertEqual([r["name"] for r in snap["fleet"]],
                         [r["name"] for r in _fleet()])
        self.assertEqual(snap["summary"]["host_names"],
                         ["geneva", "hetzner"])

    def test_old_snapshot_pruned_and_rewritten_on_load(self):
        import json as _json
        old = {"ts": 1, "fleet": self._live_with_dead()["fleet"],
               "summary": {"hosts": 4}, "hosts": []}
        self.c.execute(
            "INSERT OR REPLACE INTO kv VALUES('fleet_snapshot',?)",
            (_json.dumps(old),))
        self.c.commit()
        snap = app.load_fleet_snapshot(self.c)
        self.assertEqual([r["name"] for r in snap["fleet"]],
                         [r["name"] for r in _fleet()])
        self.assertEqual(snap["summary"]["host_names"],
                         ["geneva", "hetzner"])
        # The DB row itself was rewritten pruned (data source clean).
        row = self.c.execute(
            "SELECT v FROM kv WHERE k='fleet_snapshot'").fetchone()
        self.assertNotIn("germany", row[0])
        self.assertNotIn("nexus-isolated-temp", row[0])

    def test_active_false_removes_host_from_registry(self):
        hosts = app.parse_hosts_registry({"hosts": [
            {"name": "geneva", "label": "Geneva"},
            {"name": "germany", "active": False,
             "metrics_url": "http://10.0.0.9:18080/api/v1/host-metrics"},
            {"name": "oldbox", "enabled": False,
             "metrics_url": "http://10.0.0.10:18080/api/v1/host-metrics"},
            {"name": "hetzner", "active": True, "stale_after_s": 5,
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics"},
        ]}, local_name="geneva")
        self.assertEqual([h["name"] for h in hosts],
                         ["geneva", "hetzner"])
        self.assertEqual(hosts[1]["stale_after_s"], 30.0)  # clamped
        # Retired host is never polled and cannot resurrect via a
        # still-online registration under its name.
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "germany", "active": False,
             "metrics_url": "http://10.0.0.9:18080/api/v1/host-metrics"}])
        polled = []
        app._host_fetch = lambda host: polled.append(host["name"]) or \
            app.host_metrics(self.c, [], m=_fake_metrics())["resources"]
        live = self._live()
        live["fleet"] = live["fleet"] + [
            {"name": "germany-runner", "repo": "o/nse",
             "status": "online", "busy": False, "labels": ["self-hosted"]}]
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertNotIn("germany", [h["name"] for h in out["hosts"]])
        self.assertNotIn("germany", polled)

    def test_dead_registry_host_pruned_then_reappears_when_live(self):
        import time as _t
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "hetzner", "label": "Hetzner", "stale_after_s": 60,
             "metrics_url": "http://10.0.0.2:18080/api/v1/host-metrics"}])
        # No hetzner registrations; agent last answered 1h ago.
        live = {"fleet": _fleet()[:3], "currents": [], "queued": []}
        good = app.host_metrics(self.c, [], m=_fake_metrics())["resources"]
        app._host_cache["hetzner"] = {
            "t": _t.time() - 3600, "resources": good, "error": "TimeoutError",
            "error_t": _t.time()}
        self.c.execute("CREATE TABLE IF NOT EXISTS host_samples("
                       "ts INTEGER, host TEXT, cpu REAL, ram REAL, "
                       "load1 REAL, queue INTEGER)")
        self.c.execute("INSERT INTO host_samples VALUES(?,?,?,?,?,?)",
                       (int(_t.time()), "hetzner", 1, 1, 1, 0))
        self.c.commit()
        def boom(host):
            raise TimeoutError("gone")
        app._host_fetch = boom
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([h["name"] for h in out["hosts"]], ["geneva"])
        self.assertEqual(out["summary"]["pruned_hosts"], 1)
        self.assertNotIn("hetzner", app._host_cache)
        self.assertNotIn("hetzner", out["series"])
        self.assertEqual(self.c.execute(
            "SELECT COUNT(*) FROM host_samples WHERE host='hetzner'"
        ).fetchone()[0], 0)
        # Next poll: still gone (no grace-window flap).
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([h["name"] for h in out["hosts"]], ["geneva"])
        # Agent answers again -> host reappears by itself.
        app._host_fetch = lambda host: good
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([h["name"] for h in out["hosts"]],
                         ["geneva", "hetzner"])
        self.assertTrue(out["hosts"][1]["agent_online"])

    def test_never_seen_host_grace_then_pruned(self):
        import time as _t
        self._registry([
            {"name": "geneva", "label": "Geneva"},
            {"name": "frankfurt", "label": "Frankfurt",
             "stale_after_s": 60,
             "metrics_url": "http://10.0.0.3:18080/api/v1/host-metrics"}])
        live = {"fleet": _fleet()[:3], "currents": [], "queued": []}
        def boom(host):
            raise TimeoutError("not up yet")
        app._host_fetch = boom
        # Just added / hub just restarted: grace window, card shown.
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertIn("frankfurt", [h["name"] for h in out["hosts"]])
        # Agent never came up within stale_after_s: pruned.
        app._host_seen_since["frankfurt"] = _t.time() - 3600
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics(),
                                block_remote=True)
        self.assertEqual([h["name"] for h in out["hosts"]], ["geneva"])

    def test_unregistered_host_appears_and_disappears_with_fleet(self):
        self._registry([{"name": "geneva", "label": "Geneva"}])
        live = self._live()  # hetzner online, unregistered
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics())
        self.assertEqual([h["name"] for h in out["hosts"]],
                         ["geneva", "hetzner"])
        # Its registrations go offline -> host gone from the API.
        live["fleet"] = [dict(r, status="offline")
                         if r["name"].startswith("hetzner") else r
                         for r in live["fleet"]]
        out = app.hosts_payload(self.c, live=live,
                                local_metrics=_fake_metrics())
        self.assertEqual([h["name"] for h in out["hosts"]], ["geneva"])


class FleetAggregateTest(unittest.TestCase):
    def _payload(self):
        def host(name, online, cores, cpu):
            return {"name": name, "online": online,
                    "registrations_online": 1, "registrations_busy": 0,
                    "registrations_idle": 1,
                    "resources": {"cpu_cores": cores, "cpu_pct": cpu,
                                  "ram_total": 100, "ram_used": 50,
                                  "disk_total": 100, "disk_used": 90,
                                  "disk_avail": 10, "load": [1, 0, 0]}}
        return {"hosts": [host("a", True, 2, 50), host("b", True, 4, 25),
                          host("dead", False, 99, 99)],
                "queue": [{}, {}]}

    def test_capacity_scales_with_active_hosts_only(self):
        agg = app.fleet_aggregate(self._payload())
        self.assertEqual(agg["active_hosts"], 2)
        self.assertEqual(agg["capacity_hours_24h"], 48)
        self.assertEqual(agg["cpu_cores_total"], 6)
        self.assertEqual(agg["cpu_pct_weighted"], 33.3)
        self.assertNotIn("dead", agg["host_names"])
