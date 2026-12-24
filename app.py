#!/usr/bin/env python3
"""Self Runner Manager — GitHub Actions self-hosted runner status page.
Stdlib only. SQLite persistence. Bilingual UI (English main, Persian).
Scale-to-zero: systemd socket activation starts this on first
connection; process exits after IDLE_EXIT seconds without requests,
so idle footprint is exactly zero (no process, no RAM, no CPU)."""
import csv, io, json, os, re, socket, sqlite3, threading, time, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone
from urllib.parse import urlparse, parse_qs

# Configuration via environment (see config.example.env). No secrets in code:
# the GitHub token is read from TOKEN_FILE (mode 600) at runtime only.
DB = os.environ.get("RUNNER_STATUS_DB", "/var/lib/runner-status/status.db")
DIAG = os.environ.get("RUNNER_DIAG_DIR", "/home/github-runner/actions-runner/_diag")
RUNNER_DIR = os.environ.get("RUNNER_DIR", "/home/github-runner/actions-runner")
REPO = os.environ.get("RUNNER_REPO", "Opselon/NSE-Platform")
RUNNER_NAME = os.environ.get("RUNNER_NAME", "geneva-runner-nse")
TOKEN_FILE = os.environ.get("RUNNER_TOKEN_FILE", "/etc/runner-status/token")
QUOTA = int(float(os.environ.get("RUNNER_QUOTA_TB", "5")) * 1000**4)
QUOTA_DAYS = int(os.environ.get("RUNNER_QUOTA_DAYS", "30"))
IDLE_EXIT = int(os.environ.get("RUNNER_IDLE_EXIT", "120"))
last_req = time.time()
prev = {}
lock = threading.Lock()
_disk_cache = {"t": 0, "v": None}

def db():
    c = sqlite3.connect(DB)
    c.row_factory = sqlite3.Row
    c.executescript("""
    CREATE TABLE IF NOT EXISTS jobs(
      id TEXT PRIMARY KEY, workflow TEXT, job TEXT, repository TEXT,
      run_id TEXT, run_number TEXT, actor TEXT, event TEXT, branch TEXT,
      start INTEGER, end INTEGER, duration_min REAL, result TEXT);
    CREATE TABLE IF NOT EXISTS samples(
      ts INTEGER, cpu_pct REAL, ram_used INTEGER, rx_rate INTEGER, tx_rate INTEGER);
    CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);""")
    jcols = [r[1] for r in c.execute("PRAGMA table_info(jobs)")]
    for col, typ in (("pr_number","INTEGER"),("pr_title","TEXT")):
        if col not in jcols:
            c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {typ}")
    cols = [r[1] for r in c.execute("PRAGMA table_info(samples)")]
    for col in ("rx_total", "tx_total", "disk_used"):
        if col not in cols:
            c.execute(f"ALTER TABLE samples ADD COLUMN {col} INTEGER DEFAULT 0")
    return c

def read(p):
    with open(p) as f:
        return f.read()

def cpu_times():
    p = [int(x) for x in read("/proc/stat").splitlines()[0].split()[1:]]
    return sum(p), p[3] + p[4]

def net():
    rx = tx = 0
    for line in read("/proc/net/dev").splitlines()[2:]:
        name, rest = line.split(":", 1)
        n = name.strip()
        if n in ("lo", "docker0") or n.startswith(("veth", "br-")):
            continue
        f = rest.split(); rx += int(f[0]); tx += int(f[8])
    return rx, tx

def dir_size(path, max_entries=200000):
    total = n = 0
    try:
        for root, dirs, files in os.walk(path):
            for f in files:
                n += 1
                if n > max_entries:
                    return total
                try:
                    total += os.lstat(os.path.join(root, f)).st_size
                except OSError:
                    pass
    except OSError:
        pass
    return total

def _disk_refresh():
    try:
        work = dir_size(os.path.join(RUNNER_DIR, "_work"), 20000)
        home = max(0, dir_size("/home", 20000) - work)
        out = [{"label": "work", "bytes": work},
               {"label": "ci_cache", "bytes": dir_size(os.environ.get("RUNNER_CI_CACHE_DIR", "/var/cache/nse-ci"), 20000)},
               {"label": "logs", "bytes": dir_size("/var/log", 20000)},
               {"label": "home", "bytes": home}]
        _disk_cache.update(t=time.time(), v=out, refreshing=False)
    except Exception:
        _disk_cache["refreshing"] = False

def disk_breakdown():
    now = time.time()
    if _disk_cache["v"] and now - _disk_cache["t"] < 900:
        return _disk_cache["v"]
    if not _disk_cache.get("refreshing"):
        _disk_cache["refreshing"] = True
        threading.Thread(target=_disk_refresh, daemon=True).start()
    return _disk_cache["v"] or []

def runner_version():
    for name in (".runner",):
        try:
            d = json.loads(read(os.path.join(RUNNER_DIR, name)).lstrip("\ufeff"))
            return d.get("agentName", ""), d.get("poolName", "")
        except Exception:
            pass
    try:
        for f in os.listdir(RUNNER_DIR):
            if f.startswith("run-helper") or f == "config.sh":
                pass
        v = read(os.path.join(RUNNER_DIR, "bin", "Runner.Listener.deps.json"))
        m = re.search(r'"Runner\.Listener/([\d.]+)"', v)
        if m:
            return m.group(1), ""
    except Exception:
        pass
    return "", ""

def metrics(c):
    now = time.time()
    total, idle = cpu_times(); rx, tx = net()
    cpu = rxr = txr = 0.0
    if prev:
        dt = now - prev["t"]
        if dt > 0.2:
            d = total - prev["total"]
            if d > 0:
                cpu = 100.0 * (1 - (idle - prev["idle"]) / d)
            rxr = max(0, rx - prev["rx"]) / dt
            txr = max(0, tx - prev["tx"]) / dt
    prev.update(t=now, total=total, idle=idle, rx=rx, tx=tx)
    row = c.execute("SELECT v FROM kv WHERE k='traffic'").fetchone()
    tr = json.loads(row["v"]) if row else {"rx": 0, "tx": 0, "lrx": None, "ltx": None}
    tr.setdefault("since", int(now))
    if tr["lrx"] is not None:
        if rx >= tr["lrx"]:
            tr["rx"] += rx - tr["lrx"]; tr["tx"] += tx - tr["ltx"]
        else:
            tr["rx"] += rx; tr["tx"] += tx
    tr["lrx"], tr["ltx"] = rx, tx
    c.execute("INSERT OR REPLACE INTO kv VALUES('traffic',?)", (json.dumps(tr),))
    mem = {}
    for line in read("/proc/meminfo").splitlines():
        k, v = line.split(":", 1); mem[k] = int(v.split()[0]) * 1024
    st = os.statvfs("/")
    used_traf = tr["rx"] + tr["tx"]
    elapsed_d = max((now - tr["since"]) / 86400, 1 / 24)
    burn_day = used_traf / elapsed_d
    m = {"ts": int(now), "hostname": os.uname().nodename,
         "uptime_s": int(float(read("/proc/uptime").split()[0])),
         "cpu_pct": round(max(0.0, min(100.0, cpu)), 1), "cpu_cores": os.cpu_count(),
         "load": [float(x) for x in read("/proc/loadavg").split()[:3]],
         "ram_total": mem["MemTotal"], "ram_used": mem["MemTotal"] - mem["MemAvailable"],
         "swap_total": mem.get("SwapTotal", 0),
         "swap_used": mem.get("SwapTotal", 0) - mem.get("SwapFree", 0),
         "disk_total": st.f_blocks * st.f_frsize,
         "disk_used": (st.f_blocks - st.f_bfree) * st.f_frsize,
         "rx_rate": int(rxr), "tx_rate": int(txr),
         "rx_total": tr["rx"], "tx_total": tr["tx"], "quota_bytes": QUOTA,
         "traffic_since": tr["since"],
         "burn_bytes_day": int(burn_day),
         "projected_30d": int(burn_day * QUOTA_DAYS),
         "quota_days_left": round((QUOTA - used_traf) / burn_day, 1) if burn_day > 0 else None,
         "disk_breakdown": disk_breakdown()}
    ver, _ = runner_version()
    m["runner_version"] = ver
    last = c.execute("SELECT MAX(ts) t FROM samples").fetchone()["t"] or 0
    if now - last >= 20:
        c.execute("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?)",
                  (m["ts"], m["cpu_pct"], m["ram_used"], m["rx_rate"], m["tx_rate"],
                   tr["rx"], tr["tx"], m["disk_used"]))
        c.execute("DELETE FROM samples WHERE ts < ?", (now - 7 * 86400,))
    c.commit()
    return m

KV = re.compile(r'"k":\s*"(\w+)",\s*\n?\s*"v":\s*"([^"]*)"')
TS = re.compile(r"\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})Z")
WANT = {"workflow", "repository", "run_id", "run_number", "actor",
        "event_name", "head_ref", "ref_name"}

def parse_worker(path):
    try:
        text = read(path)
    except Exception:
        return None
    ctx = {}
    for k, v in KV.findall(text):
        if k in WANT and k not in ctx:
            ctx[k] = v
    stamps = TS.findall(text)
    if not stamps or "workflow" not in ctx:
        return None
    fmt = "%Y-%m-%d %H:%M:%S"
    start = datetime.strptime(stamps[0], fmt).replace(tzinfo=timezone.utc)
    end = datetime.strptime(stamps[-1], fmt).replace(tzinfo=timezone.utc)
    done = "Job completed." in text
    m = re.search(r"Job result after all job steps finish: (\w+)", text)
    dn = re.search(r'"DisplayName":\s*"([^"]+)"', text)
    prm = re.search(r"refs/pull/(\d+)/merge", text)
    prt = re.search(r'"k":\s*"title",\s*\n?\s*"v":\s*"([^"]*)"', text)
    return {"id": f"{ctx.get('run_id','?')}-{os.path.basename(path)}",
            "workflow": ctx.get("workflow", "?"),
            "job": dn.group(1) if dn else "—",
            "repository": ctx.get("repository", "?"),
            "run_id": ctx.get("run_id", ""), "run_number": ctx.get("run_number", ""),
            "actor": ctx.get("actor", ""), "event": ctx.get("event_name", ""),
            "branch": ctx.get("head_ref") or ctx.get("ref_name", ""),
            "start": int(start.timestamp()), "end": int(end.timestamp()),
            "duration_min": round((end - start).total_seconds() / 60, 2),
            "result": m.group(1) if m else ("Running" if not done else "Unknown"),
            "pr_number": int(prm.group(1)) if prm else None,
            "pr_title": prt.group(1) if prt and prm else "",
            "running": not done}

def p95(vals):
    if not vals:
        return 0
    s = sorted(vals)
    return round(s[min(len(s) - 1, int(0.95 * len(s)))], 2)

def analytics(c, running):
    rows = [dict(r) for r in c.execute("SELECT * FROM jobs ORDER BY start")]
    now = int(time.time())
    by_wf = {}
    for j in rows:
        w = by_wf.setdefault(j["workflow"], {"jobs": 0, "minutes": 0.0,
                             "ok": 0, "durations": [], "last": 0})
        w["jobs"] += 1; w["minutes"] += j["duration_min"]
        w["ok"] += j["result"] == "Succeeded"
        w["durations"].append(j["duration_min"]); w["last"] = max(w["last"], j["start"])
    workflows = [{"workflow": k, "jobs": w["jobs"],
                  "minutes": round(w["minutes"], 1),
                  "avg_min": round(w["minutes"] / w["jobs"], 2),
                  "p95_min": p95(w["durations"]),
                  "success_pct": round(100 * w["ok"] / w["jobs"]),
                  "last": w["last"]}
                 for k, w in sorted(by_wf.items(), key=lambda x: -x[1]["minutes"])]
    # daily minutes, Tehran day buckets (UTC+3:30)
    days = {}
    for j in rows:
        d = datetime.fromtimestamp(j["start"] + 12600, timezone.utc).strftime("%Y-%m-%d")
        e = days.setdefault(d, {"day": d, "jobs": 0, "minutes": 0.0, "ok": 0})
        e["jobs"] += 1; e["minutes"] += j["duration_min"]
        e["ok"] += j["result"] == "Succeeded"
    daily = []
    for i in range(13, -1, -1):
        d = datetime.fromtimestamp(now - i * 86400 + 12600, timezone.utc).strftime("%Y-%m-%d")
        e = days.get(d, {"day": d, "jobs": 0, "minutes": 0.0, "ok": 0})
        daily.append({**e, "minutes": round(e["minutes"], 1)})
    failures = {}
    for j in rows:
        if j["result"] != "Succeeded":
            failures[j["result"]] = failures.get(j["result"], 0) + 1
    total_min = sum(j["duration_min"] for j in rows)
    span_min = (now - rows[0]["start"]) / 60 if rows else 0
    # --- v3 extras ---
    heat = [[0.0] * 24 for _ in range(7)]  # weekday Mon=0 .. Sun=6, Tehran
    for j in rows:
        t = datetime.fromtimestamp(j["start"] + 12600, timezone.utc)
        heat[t.weekday()][t.hour] += j["duration_min"]
    heat = [[round(v, 1) for v in r] for r in heat]
    cal = []
    for i in range(83, -1, -1):
        d = datetime.fromtimestamp(now - i * 86400 + 12600, timezone.utc).strftime("%Y-%m-%d")
        e = days.get(d, {"jobs": 0, "minutes": 0.0, "ok": 0})
        cal.append({"day": d, "jobs": e["jobs"], "minutes": round(e["minutes"], 1)})
    wf_names = [w["workflow"] for w in workflows[:6]]
    stack = []
    for e in daily:
        per = {n: 0.0 for n in wf_names}
        other = 0.0
        for j in rows:
            d = datetime.fromtimestamp(j["start"] + 12600, timezone.utc).strftime("%Y-%m-%d")
            if d == e["day"]:
                if j["workflow"] in per:
                    per[j["workflow"]] += j["duration_min"]
                else:
                    other += j["duration_min"]
        stack.append({"day": e["day"],
                      "parts": [round(per[n], 1) for n in wf_names] +
                               ([round(other, 1)] if other else [])})
    durs = [j["duration_min"] for j in rows]
    hist = []
    if durs:
        mx = max(durs)
        edges = [0, 1, 2, 5, 10, 20, 40, 80, 1e9]
        for a, b in zip(edges, edges[1:]):
            hist.append({"label": f"{a}–{b if b < 1e8 else '∞'}",
                         "jobs": sum(a <= v < b for v in durs)})
    hour_tot = [round(sum(heat[d][h] for d in range(7)), 1) for h in range(24)]
    today = daily[-1]["minutes"] if daily else 0
    yesterday = daily[-2]["minutes"] if len(daily) > 1 else 0
    fail24 = sum(1 for j in rows if j["result"] != "Succeeded" and j["start"] > now - 86400)
    fail_prev = sum(1 for j in rows if j["result"] != "Succeeded"
                    and now - 172800 < j["start"] <= now - 86400)
    insights = {
        "busiest_hour": max(range(24), key=lambda h: hour_tot[h]) if any(hour_tot) else None,
        "busiest_hour_min": max(hour_tot) if hour_tot else 0,
        "today_min": today, "yesterday_min": yesterday,
        "fail_24h": fail24, "fail_prev_24h": fail_prev,
        "idle_pct": round(100 - (100 * total_min / span_min if span_min > 0 else 0), 1),
        "jobs_24h": sum(1 for j in rows if j["start"] > now - 86400),
        "min_24h": round(sum(j["duration_min"] for j in rows
                             if j["start"] > now - 86400), 1),
    }
    return {
        "heatmap": heat, "calendar": cal, "stacked": stack,
        "stacked_names": wf_names + (["__other__"] if any(
            len(s["parts"]) > len(wf_names) for s in stack) else []),
        "histogram": hist, "insights": insights,
        "scatter": [{"start": j["start"], "duration_min": j["duration_min"],
                     "workflow": j["workflow"], "result": j["result"]}
                    for j in rows[-300:]],
        "workflows": workflows, "daily": daily,
        "failures": [{"result": k, "jobs": v} for k, v in
                     sorted(failures.items(), key=lambda x: -x[1])],
        "top_longest": sorted(rows, key=lambda j: -j["duration_min"])[:5],
        "busy_pct": round(100 * total_min / span_min, 1) if span_min > 0 else 0,
        "first_job": rows[0]["start"] if rows else None,
        "last_job": rows[-1] if rows else None,
        "avg_min": round(total_min / len(rows), 2) if rows else 0,
        "p95_min": p95([j["duration_min"] for j in rows]),
    }

def sync_jobs(c):
    running = None
    try:
        files = sorted(f for f in os.listdir(DIAG) if f.startswith("Worker_"))
    except Exception:
        files = []
    for f in files:
        j = parse_worker(os.path.join(DIAG, f))
        if not j:
            continue
        if j["running"]:
            if time.time() - j["end"] < 900:
                running = j
            continue
        c.execute("INSERT OR IGNORE INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                  (j["id"], j["workflow"], j["job"], j["repository"], j["run_id"],
                   j["run_number"], j["actor"], j["event"], j["branch"], j["start"],
                   j["end"], j["duration_min"], j["result"],
                   j.get("pr_number"), j.get("pr_title","")))
        if j.get("pr_number"):
            c.execute("UPDATE jobs SET pr_number=?,pr_title=? WHERE id=? AND pr_number IS NULL",
                      (j["pr_number"], j.get("pr_title",""), j["id"]))
    c.commit()
    jobs = [dict(r) for r in c.execute(
        "SELECT * FROM jobs ORDER BY start DESC LIMIT 500")]
    tot = c.execute("""SELECT COUNT(*) n, COALESCE(SUM(duration_min),0) mins,
        SUM(result='Succeeded') ok FROM jobs""").fetchone()
    return jobs, running, {"jobs": tot["n"], "minutes": round(tot["mins"], 1),
                           "success": tot["ok"] or 0}

_gh_cache = {"t": 0, "v": None}
def _gh(path, token):
    req = urllib.request.Request("https://api.github.com" + path, headers={
        "Authorization": "Bearer " + token, "Accept": "application/vnd.github+json",
        "User-Agent": "runner-status"})
    with urllib.request.urlopen(req, timeout=3) as r:
        return json.loads(r.read())

def github_live(running):
    now = time.time()
    if _gh_cache["v"] and now - _gh_cache["t"] < 12:
        return _gh_cache["v"]
    out = {"state": "busy" if running else "idle", "source": "local",
           "queued": [], "current": None, "checked_at": int(now)}
    try:
        token = read(TOKEN_FILE).strip()
        res = {}
        def fetch(k, path):
            try: res[k] = _gh(path, token)
            except Exception: res[k] = {}
        ths = [threading.Thread(target=fetch, args=a) for a in (
            ("runners",f"/repos/{REPO}/actions/runners?per_page=100"),
            ("in_progress",f"/repos/{REPO}/actions/runs?status=in_progress&per_page=20"),
            ("queued",f"/repos/{REPO}/actions/runs?status=queued&per_page=20"))]
        [t.start() for t in ths]; [t.join(3.5) for t in ths]
        runners = res.get("runners", {})
        me = next((r for r in runners.get("runners", [])
                   if r.get("name") == RUNNER_NAME), None)
        if me:
            out["state"] = "offline" if me.get("status") != "online" else \
                           ("busy" if me.get("busy") else "idle")
            out["source"] = "github"
        for status in ("in_progress", "queued"):
            runs = res.get(status, {})
            for run in runs.get("workflow_runs", []):
                prs = run.get("pull_requests") or []
                item = {"run_id": run["id"], "run_number": run["run_number"],
                        "workflow": run.get("name",""), "branch": run.get("head_branch",""),
                        "event": run.get("event",""), "status": run.get("status",""),
                        "title": run.get("display_title",""),
                        "html_url": run.get("html_url",""),
                        "started_at": run.get("run_started_at") or run.get("created_at"),
                        "pr_number": prs[0]["number"] if prs else None}
                if status == "queued":
                    out["queued"].append(item)
                elif running and str(run["id"]) == str(running.get("run_id")):
                    out["current"] = item
        if out["current"] is None and running:
            out["current"] = {"run_id": running.get("run_id"),
                "run_number": running.get("run_number"),
                "workflow": running.get("workflow"), "branch": running.get("branch"),
                "event": running.get("event"), "status": "in_progress",
                "title": running.get("pr_title",""),
                "pr_number": running.get("pr_number"),
                "html_url": f"https://github.com/{running.get('repository')}/actions/runs/{running.get('run_id')}"}
    except Exception:
        pass
    _gh_cache.update(t=now, v=out)
    return out

BASE = os.path.dirname(os.path.abspath(__file__))
PAGE = open(os.path.join(BASE, "index.html"), "rb").read()
STATIC = {"/i18n.js": "i18n.js", "/lang/en.js": "lang/en.js",
          "/lang/fa.js": "lang/fa.js"}

class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass
    def send_body(self, body, ctype, extra=None):
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)
    def do_GET(self):
        global last_req
        last_req = time.time()
        u = urlparse(self.path)
        if u.path == "/api/status":
            _r = parse_qs(u.query).get("range", ["86400"])[0]
            rng = {"1h":3600,"24h":86400,"7d":604800,"14d":1209600,"30d":2592000}.get(_r)
            if rng is None:
                try: rng = int(_r)
                except ValueError: rng = 86400
            rng = min(max(rng, 300), 7 * 86400)
            with lock:
                c = db()
                jobs, running, totals = sync_jobs(c)
                body = json.dumps({
                    "metrics": metrics(c),
                    "samples": [dict(r) for r in c.execute(
                        "SELECT * FROM samples WHERE ts>? ORDER BY ts",
                        (time.time() - rng,))],
                    "jobs": jobs, "running": running, "totals": totals,
                    "live": github_live(running),
                    "analytics": analytics(c, running)},
                    ensure_ascii=False).encode()
                c.close()
            self.send_body(body, "application/json; charset=utf-8")
        elif u.path in ("/api/export.csv", "/api/export.json"):
            with lock:
                c = db(); sync_jobs(c)
                rows = [dict(r) for r in c.execute(
                    "SELECT * FROM jobs ORDER BY start")]
                c.close()
            if u.path.endswith(".csv"):
                buf = io.StringIO()
                w = csv.DictWriter(buf, fieldnames=list(rows[0].keys())
                                   if rows else ["id", "workflow", "start"])
                w.writeheader(); w.writerows(rows)
                self.send_body(buf.getvalue().encode(),
                               "text/csv; charset=utf-8",
                               {"Content-Disposition":
                                "attachment; filename=runner-jobs.csv"})
            else:
                self.send_body(json.dumps(rows, ensure_ascii=False).encode(),
                               "application/json; charset=utf-8",
                               {"Content-Disposition":
                                "attachment; filename=runner-jobs.json"})
        elif u.path in ("/", "/index.html"):
            self.send_body(PAGE, "text/html; charset=utf-8")
        elif u.path in STATIC:
            with open(os.path.join(BASE, STATIC[u.path]), "rb") as f:
                self.send_body(f.read(), "text/javascript; charset=utf-8")
        else:
            self.send_response(404); self.end_headers()

def idle_watchdog():
    while True:
        time.sleep(10)
        if time.time() - last_req > IDLE_EXIT:
            os._exit(0)

if __name__ == "__main__":
    threading.Thread(target=idle_watchdog, daemon=True).start()
    if os.environ.get("LISTEN_FDS"):
        sock = socket.fromfd(3, socket.AF_INET, socket.SOCK_STREAM)
        srv = ThreadingHTTPServer(("0.0.0.0", 80), H, bind_and_activate=False)
        srv.socket = sock
        srv.server_bind = lambda: None
        srv.serve_forever()
    else:
        ThreadingHTTPServer(("0.0.0.0", 8080), H).serve_forever()
