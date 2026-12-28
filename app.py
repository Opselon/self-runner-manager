#!/usr/bin/env python3
"""Self Runner Manager — GitHub Actions self-hosted runner status page.

Stdlib only. SQLite persistence. Bilingual UI (English main, Persian).
Scale-to-zero: systemd socket activation starts this on first connection;
the process exits after IDLE_EXIT seconds without requests, so the idle
footprint is exactly zero (no process, no RAM, no CPU).

Accuracy rules (v2):
- CPU / network rates are measured over a stated window (cpu_window_s);
  the first request after wake-up takes a short real sample instead of
  reporting a fabricated 0%.
- Traffic counters only sum physical interfaces (tunnels / bridges /
  veth pairs would double-count the same bytes) and handle counter
  resets per direction.
- Job minutes are split across the actual hours/days they ran in
  (a job crossing midnight no longer dumps all minutes on its start day).
- Success % excludes cancelled/unknown jobs from the denominator;
  busy % is the union of job intervals, never above 100.
- Queue truth comes from the GitHub jobs API: a queued run is only
  labelled "for this runner" when a queued job's labels are a subset of
  this runner's labels. Current-job step progress comes from the same API.
- When GitHub is unreachable the payload says so (live.error / source)
  instead of silently presenting local guesses as GitHub truth.
"""
import csv, gzip, hashlib, hmac, io, json, os, re, shutil, socket, sqlite3, subprocess, threading
import time, urllib.error, urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone
from urllib.parse import urlparse, parse_qs

APP_VERSION = "23.0.0"

# Configuration via environment (see config.example.env). No secrets in code:
# the GitHub token is read from TOKEN_FILE (mode 600) at runtime only.
DB = os.environ.get("RUNNER_STATUS_DB", "/var/lib/runner-status/status.db")
DIAG = os.environ.get("RUNNER_DIAG_DIR", "/home/github-runner/actions-runner/_diag")
RUNNER_DIR = os.environ.get("RUNNER_DIR", "/home/github-runner/actions-runner")
# One repo, or several comma-separated repos sharing this runner.
REPOS = [r.strip() for r in
         os.environ.get("RUNNER_REPO", "").split(",") if r.strip()]
REPO = REPOS[0] if REPOS else ""
RUNNER_NAME = os.environ.get("RUNNER_NAME", "")  # empty = read from runner .runner file
TOKEN_FILE = os.environ.get("RUNNER_TOKEN_FILE", "/etc/runner-status/token")
QUOTA = int(os.environ.get("RUNNER_QUOTA_BYTES") or
            float(os.environ.get("RUNNER_QUOTA_TB", "5")) * 1000**4)
QUOTA_DAYS = int(os.environ.get("RUNNER_QUOTA_DAYS", "30"))
IDLE_EXIT = int(os.environ.get("RUNNER_IDLE_EXIT", "120"))
# Day/hour bucketing offset (Tehran = UTC+3:30 = 210 minutes, no DST).
TZ_OFFSET_MIN = int(os.environ.get("RUNNER_TZ_OFFSET_MIN", "210"))
TZ_OFFSET = TZ_OFFSET_MIN * 60
# Optional explicit interface allow-list, e.g. RUNNER_NET_IFACES=eth0,ens3
NET_IFACES = [s.strip() for s in
              os.environ.get("RUNNER_NET_IFACES", "").split(",") if s.strip()]
SAMPLE_RETENTION_DAYS = int(os.environ.get("RUNNER_SAMPLE_RETENTION_DAYS", "30"))
# GitHub-hosted equivalent cost estimate (USD/min, 2-core Linux list price
# ballpark). It is an estimate for savings context, never billing truth.
COST_PER_MIN = float(os.environ.get("RUNNER_COST_PER_MIN_USD", "0.008"))
# Optional: when this file exists, export/metrics/backup need its token
# (X-Auth-Token header or ?token=). Unset = previous open behaviour.
AUTH_TOKEN_FILE = os.environ.get("RUNNER_AUTH_TOKEN_FILE", "")
SLO_SUCCESS_PCT = float(os.environ.get("RUNNER_SLO_SUCCESS_PCT", "90"))
RUNNER_MONTHLY_COST_USD = float(os.environ.get("RUNNER_MONTHLY_COST_USD", "0"))
WEBHOOK_SECRET_FILE = os.environ.get(
    "RUNNER_WEBHOOK_SECRET_FILE", "/etc/runner-status/webhook-secret")
API_KEY_FILE = os.environ.get(
    "RUNNER_API_KEY_FILE", "/etc/runner-status/api-key")
API_ALLOW_OPEN = os.environ.get("RUNNER_API_ALLOW_OPEN", "") == "1"
RUNNER_HOME = os.environ.get("RUNNER_HOME", "/home/github-runner")
# Multi-host registry (JSON file, NOT in git): hub polls each remote
# host's /api/v1/host-metrics. Adding a host = one entry here + the
# agent running there; no code change. See README "Multi-host".
HOSTS_FILE = os.environ.get("RUNNER_HOSTS_FILE", "")
HOST_NAME = os.environ.get("RUNNER_HOST_NAME", "")  # e.g. geneva
HOST_LABEL = os.environ.get("RUNNER_HOST_LABEL", "")  # e.g. Geneva
HOST_CACHE_S = float(os.environ.get("RUNNER_HOST_CACHE_S", "15"))
HOST_TIMEOUT_S = float(os.environ.get("RUNNER_HOST_TIMEOUT_S", "3"))
# Active-only dashboard: a registered remote host whose agent has not
# answered within this window AND which has no online registration is
# pruned from the registry view/API/UI (per-host `stale_after_s` in
# hosts.json overrides). It reappears by itself when its agent answers
# again. `"active": false` in hosts.json removes a host immediately.
HOST_STALE_AFTER_S = float(os.environ.get("RUNNER_HOST_STALE_AFTER_S",
                                          "300"))

last_req = time.time()
PROC_START = time.time()
REQ_COUNT = [0]
prev = {}
prev_proc = {}
lock = threading.Lock()
_disk_cache = {"t": 0, "v": None, "refreshing": False}
_parse_cache = {}
_db_ready = False


# --------------------------------------------------------------------- db
def db():
    global _db_ready
    c = sqlite3.connect(DB, timeout=5)
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("PRAGMA busy_timeout=5000")
    if not _db_ready:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS jobs(
          id TEXT PRIMARY KEY, workflow TEXT, job TEXT, repository TEXT,
          run_id TEXT, run_number TEXT, actor TEXT, event TEXT, branch TEXT,
          start INTEGER, end INTEGER, duration_min REAL, result TEXT,
          pr_number INTEGER, pr_title TEXT, error_hint TEXT);
        CREATE TABLE IF NOT EXISTS samples(
          ts INTEGER, cpu_pct REAL, ram_used INTEGER, rx_rate INTEGER,
          tx_rate INTEGER, rx_total INTEGER DEFAULT 0,
          tx_total INTEGER DEFAULT 0, disk_used INTEGER DEFAULT 0);
        CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
        CREATE TABLE IF NOT EXISTS steps(
          run_id TEXT, job_name TEXT, step_name TEXT, workflow TEXT,
          duration_s INTEGER, conclusion TEXT, ts INTEGER,
          PRIMARY KEY(run_id, job_name, step_name));
        CREATE TABLE IF NOT EXISTS recon(
          run_id TEXT, job_name TEXT, gh_min REAL, local_min REAL,
          diff_min REAL, ts INTEGER, PRIMARY KEY(run_id, job_name));
        CREATE TABLE IF NOT EXISTS alert_events(
          ts INTEGER, code TEXT, severity TEXT, value TEXT, state TEXT);
        CREATE TABLE IF NOT EXISTS live_samples(
          ts INTEGER, state TEXT, queue INTEGER, queue_for_runner INTEGER,
          oldest_wait_min REAL, health INTEGER);
        CREATE TABLE IF NOT EXISTS webhook_events(
          delivery TEXT PRIMARY KEY, event TEXT, action TEXT, repo TEXT,
          ts INTEGER, summary TEXT);
        CREATE TABLE IF NOT EXISTS queue_items(
          job_id TEXT PRIMARY KEY, repo TEXT, workflow TEXT, job_name TEXT,
          run_id TEXT, run_number INTEGER, pr_number INTEGER, branch TEXT,
          status TEXT, conclusion TEXT, labels TEXT, runner_name TEXT,
          queued_at INTEGER, started_at INTEGER, completed_at INTEGER,
          updated_at INTEGER, html_url TEXT);
        CREATE INDEX IF NOT EXISTS idx_queue_status ON queue_items(status, queued_at);
        CREATE TABLE IF NOT EXISTS run_pr(
          run_id TEXT PRIMARY KEY, repo TEXT, pr_number INTEGER, branch TEXT);
        CREATE INDEX IF NOT EXISTS idx_samples_ts ON samples(ts);
        CREATE INDEX IF NOT EXISTS idx_jobs_start ON jobs(start);""")
        # Migrate pre-v2 databases in place.
        jcols = [r[1] for r in c.execute("PRAGMA table_info(jobs)")]
        for col, typ in (("pr_number", "INTEGER"), ("pr_title", "TEXT"),
                         ("error_hint", "TEXT")):
            if col not in jcols:
                c.execute(f"ALTER TABLE jobs ADD COLUMN {col} {typ}")
        cols = [r[1] for r in c.execute("PRAGMA table_info(samples)")]
        for col in ("rx_total", "tx_total", "disk_used"):
            if col not in cols:
                c.execute(f"ALTER TABLE samples ADD COLUMN {col} INTEGER DEFAULT 0")
        c.commit()
        _db_ready = True
    return c


def read(p):
    with open(p) as f:
        return f.read()


# ------------------------------------------------------------------ system
def cpu_times():
    """(total, idle, [(total, idle) per core], {iowait, steal}) /proc/stat."""
    total = idle = 0
    cores = []
    extra = {"iowait": 0, "steal": 0}
    for line in read("/proc/stat").splitlines():
        parts = line.split()
        if not parts or not parts[0].startswith("cpu"):
            break
        p = [int(x) for x in parts[1:]]
        t, i = sum(p), p[3] + p[4]  # idle + iowait
        if parts[0] == "cpu":
            total, idle = t, i
            extra = {"iowait": p[4], "steal": p[7] if len(p) > 7 else 0}
        else:
            cores.append((t, i))
    return total, idle, cores, extra


_VIRTUAL_PREFIXES = ("lo", "docker", "veth", "br-", "virbr", "wg", "awg",
                     "tun", "tap", "zt", "tailscale", "utun", "ppp",
                     "gre", "ip6tnl", "sit", "bond", "dummy", "kube",
                     "cni", "flannel", "cali", "wgcf", "warp", "psiphon",
                     "tor", "xray", "sing", "hysteria")


def is_physical_iface(name):
    """Physical NICs only — tunnel/bridge/veth traffic is the same bytes
    already counted on the physical interface underneath."""
    if NET_IFACES:
        return name in NET_IFACES
    return not name.startswith(_VIRTUAL_PREFIXES)


def net():
    rx = tx = errs = drops = 0
    ifaces, detail = [], {}
    for line in read("/proc/net/dev").splitlines()[2:]:
        name, rest = line.split(":", 1)
        n = name.strip()
        if not is_physical_iface(n):
            continue
        f = rest.split()
        rx += int(f[0]); tx += int(f[8])
        errs += int(f[2]) + int(f[10])
        drops += int(f[3]) + int(f[11])
        ifaces.append(n)
        detail[n] = (int(f[0]), int(f[8]))
    return rx, tx, ifaces, {"errors": errs, "drops": drops, "detail": detail}


def counter_delta(new, old):
    """Bytes since last read; a reset/wrap counts from zero, never negative."""
    if old is None:
        return 0
    return new - old if new >= old else new


def disk_io():
    """Cumulative (read_bytes, write_bytes) over whole physical disks."""
    rd = wr = 0
    try:
        for line in read("/proc/diskstats").splitlines():
            f = line.split()
            if len(f) < 14:
                continue
            name = f[2]
            if re.match(r"^(loop|ram|dm-|md|sr|fd|zram)", name):
                continue
            if re.search(r"(p?\d+)$", name) and not re.match(r"^nvme\d+n\d+$", name):
                continue  # partition, its whole disk is counted already
            rd += int(f[5]) * 512
            wr += int(f[9]) * 512
    except Exception:
        pass
    return rd, wr


def pressure():
    out = {}
    for kind in ("cpu", "memory", "io"):
        try:
            for line in read(f"/proc/pressure/{kind}").splitlines():
                if line.startswith("some"):
                    m = re.search(r"avg60=([\d.]+)", line)
                    if m:
                        out[kind + "_some_avg60"] = float(m.group(1))
        except Exception:
            pass
    return out


def cpu_temp_c():
    best = None
    try:
        base = "/sys/class/thermal"
        for d in os.listdir(base):
            if not d.startswith("thermal_zone"):
                continue
            try:
                v = int(read(os.path.join(base, d, "temp")).strip()) / 1000.0
                if 0 < v < 130:
                    best = v if best is None else max(best, v)
            except Exception:
                pass
    except Exception:
        pass
    return round(best, 1) if best is not None else None


def runner_processes(dt):
    """Runner.Listener / Runner.Worker processes: pid, RSS, CPU% (1 core=100)."""
    out = []
    hz = os.sysconf("SC_CLK_TCK")
    seen = set()
    try:
        pids = [p for p in os.listdir("/proc") if p.isdigit()]
    except Exception:
        return out
    for pid in pids:
        try:
            cmd = open(f"/proc/{pid}/cmdline", "rb").read().decode(
                "utf-8", "replace")
            if "Runner.Listener" not in cmd and "Runner.Worker" not in cmd:
                continue
            name = "listener" if "Runner.Listener" in cmd else "worker"
            stat = read(f"/proc/{pid}/stat").rsplit(")", 1)[1].split()
            jiffies = int(stat[11]) + int(stat[12])  # utime + stime
            rss = 0
            for line in read(f"/proc/{pid}/status").splitlines():
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) * 1024
            cpu = None
            if pid in prev_proc and dt and dt > 0.2:
                cpu = round(100.0 * (jiffies - prev_proc[pid]) / hz / dt, 1)
            prev_proc[pid] = jiffies
            seen.add(pid)
            out.append({"name": name, "pid": int(pid), "rss_bytes": rss,
                        "cpu_pct": cpu})
        except Exception:
            continue
    for pid in list(prev_proc):
        if pid not in seen:
            del prev_proc[pid]
    return sorted(out, key=lambda p: p["name"])


def dir_size(path, max_entries=120000):
    """Actual on-disk bytes (st_blocks), hardlinks counted once.
    Returns (bytes, entries_scanned, truncated)."""
    total = n = 0
    seen_inodes = set()
    stack = [path]
    while stack:
        cur = stack.pop()
        try:
            with os.scandir(cur) as it:
                for e in it:
                    n += 1
                    if n > max_entries:
                        return total, n, True
                    try:
                        if e.is_dir(follow_symlinks=False):
                            stack.append(e.path)
                        elif e.is_file(follow_symlinks=False):
                            st = e.stat(follow_symlinks=False)
                            if st.st_nlink > 1:
                                key = (st.st_dev, st.st_ino)
                                if key in seen_inodes:
                                    continue
                                seen_inodes.add(key)
                            total += (st.st_blocks * 512 if st.st_blocks
                                      else st.st_size)
                    except OSError:
                        pass
        except OSError:
            pass
    return total, n, False


def _disk_refresh():
    try:
        work, wn, wt = dir_size(os.path.join(RUNNER_DIR, "_work"))
        home_all, hn, ht = dir_size("/home")
        # Subtracting is only sound when both scans completed.
        home = max(0, home_all - work) if not (wt or ht) else home_all
        ci, cn, ct = dir_size(os.environ.get("RUNNER_CI_CACHE_DIR",
                                             "/var/cache/nse-ci"))
        logs, ln, lt = dir_size("/var/log")
        out = [{"label": "work", "bytes": work, "truncated": wt},
               {"label": "ci_cache", "bytes": ci, "truncated": ct},
               {"label": "logs", "bytes": logs, "truncated": lt},
               {"label": "home", "bytes": home, "truncated": ht}]
        _disk_cache.update(t=time.time(), v=out, refreshing=False)
        try:
            c = sqlite3.connect(DB, timeout=5)
            c.execute("INSERT OR REPLACE INTO kv VALUES('disk_breakdown',?)",
                      (json.dumps(out),))
            c.commit(); c.close()
        except Exception:
            pass
    except Exception:
        _disk_cache["refreshing"] = False


def disk_breakdown():
    now = time.time()
    if _disk_cache["v"] is None:
        try:
            c = sqlite3.connect(DB, timeout=5)
            row = c.execute(
                "SELECT v FROM kv WHERE k='disk_breakdown'").fetchone()
            c.close()
            if row:
                _disk_cache.update(t=0, v=json.loads(row[0]))
        except Exception:
            pass
    if _disk_cache["v"] and now - _disk_cache["t"] < 900:
        return _disk_cache["v"]
    if not _disk_cache.get("refreshing"):
        _disk_cache["refreshing"] = True
        threading.Thread(target=_disk_refresh, daemon=True).start()
    return _disk_cache["v"] or []


_name_cache = {"t": 0, "v": None}


def effective_runner_name():
    now = time.time()
    if _name_cache["v"] and now - _name_cache["t"] < 60:
        return _name_cache["v"]
    _, agent = runner_identity()
    name = agent or RUNNER_NAME
    _name_cache.update(t=now, v=name)
    return name


def runner_identity():
    """(version, agent_name). Version comes from the listener assembly
    metadata — .runner's agentName is the runner NAME, not a version."""
    version = ""
    try:
        v = read(os.path.join(RUNNER_DIR, "bin", "Runner.Listener.deps.json"))
        m = re.search(r'"Runner\.Listener/([\d.]+)"', v)
        if m:
            version = m.group(1)
    except Exception:
        pass
    name = ""
    try:
        d = json.loads(read(os.path.join(RUNNER_DIR, ".runner")).lstrip("\ufeff"))
        name = d.get("agentName", "")
    except Exception:
        pass
    return version, name


def metrics(c):
    now = time.time()
    total, idle, cores, cextra = cpu_times()
    rx, tx, ifaces, ndetail = net()
    dio_r, dio_w = disk_io()
    # First request after wake-up (or a long gap): take a short real
    # sample so CPU/network are measured, never a fabricated zero.
    if not prev or now - prev.get("t", 0) > 60:
        time.sleep(0.25)
        total, idle, cores, cextra = cpu_times()
        rx, tx, ifaces, ndetail = net()
        dio_r, dio_w = disk_io()
        prev.update(t=time.time(), total=total, idle=idle, cores=cores,
                    cextra=cextra, ndetail=ndetail,
                    rx=rx, tx=tx, dio_r=dio_r, dio_w=dio_w)
        now = time.time()
        time.sleep(0.25)
        total, idle, cores, cextra = cpu_times()
        rx, tx, ifaces, ndetail = net()
        dio_r, dio_w = disk_io()
        now = time.time()
    dt = now - prev["t"]
    cpu = rxr = txr = 0.0
    per_core = []
    if dt > 0.05:
        d = total - prev["total"]
        if d > 0:
            cpu = 100.0 * (1 - (idle - prev["idle"]) / d)
        rxr = counter_delta(rx, prev["rx"]) / dt
        txr = counter_delta(tx, prev["tx"]) / dt
        for (t1, i1), (t0, i0) in zip(cores, prev.get("cores") or []):
            dd = t1 - t0
            per_core.append(round(max(0.0, min(100.0,
                              100.0 * (1 - (i1 - i0) / dd))), 1) if dd > 0 else 0.0)
    dio_rd = counter_delta(dio_r, prev.get("dio_r")) / dt if dt > 0.05 else 0
    dio_wr = counter_delta(dio_w, prev.get("dio_w")) / dt if dt > 0.05 else 0
    steal_pct = iowait_pct = 0.0
    _dtot = total - prev["total"]
    if _dtot > 0 and prev.get("cextra"):
        steal_pct = round(100.0 * (cextra["steal"] - prev["cextra"]["steal"]) / _dtot, 1)
        iowait_pct = round(100.0 * (cextra["iowait"] - prev["cextra"]["iowait"]) / _dtot, 1)
    iface_rates = []
    for _n, (_rx, _tx) in ndetail["detail"].items():
        _p = (prev.get("ndetail") or {}).get("detail", {}).get(_n)
        iface_rates.append({"name": _n,
                            "rx_rate": int(counter_delta(_rx, _p[0]) / dt) if _p and dt > 0.05 else 0,
                            "tx_rate": int(counter_delta(_tx, _p[1]) / dt) if _p and dt > 0.05 else 0})
    prev.update(t=now, total=total, idle=idle, cores=cores, cextra=cextra,
                ndetail=ndetail, rx=rx, tx=tx, dio_r=dio_r, dio_w=dio_w)

    row = c.execute("SELECT v FROM kv WHERE k='traffic'").fetchone()
    tr = json.loads(row["v"]) if row else {"rx": 0, "tx": 0, "lrx": None, "ltx": None}
    tr.setdefault("since", int(now))
    if tr["lrx"] is not None:
        tr["rx"] += counter_delta(rx, tr["lrx"])
        tr["tx"] += counter_delta(tx, tr["ltx"])
    tr["lrx"], tr["ltx"] = rx, tx
    c.execute("INSERT OR REPLACE INTO kv VALUES('traffic',?)", (json.dumps(tr),))

    mem = {}
    for line in read("/proc/meminfo").splitlines():
        k, v = line.split(":", 1)
        mem[k] = int(v.split()[0]) * 1024
    st = os.statvfs("/")
    disk_total = st.f_blocks * st.f_frsize
    disk_used = (st.f_blocks - st.f_bfree) * st.f_frsize
    disk_avail = st.f_bavail * st.f_frsize
    # df-style percent: reserved blocks are not usable space.
    disk_pct = round(100.0 * disk_used / (disk_used + disk_avail), 1) \
        if (disk_used + disk_avail) else 0.0
    used_traf = tr["rx"] + tr["tx"]
    elapsed_d = max((now - tr["since"]) / 86400, 1 / 24)
    burn_day = used_traf / elapsed_d
    ver, agent_name = runner_identity()
    m = {"ts": int(now), "hostname": os.uname().nodename,
         "app_version": APP_VERSION,
         "runner_name": agent_name or RUNNER_NAME,
         "runner_name_configured": RUNNER_NAME,
         "runner_agent_name": agent_name,
         "runner_version": ver, "repos": REPOS,
         "tz_offset_min": TZ_OFFSET_MIN,
         "uptime_s": int(float(read("/proc/uptime").split()[0])),
         "cpu_pct": round(max(0.0, min(100.0, cpu)), 1),
         "cpu_per_core": per_core,
         "cpu_window_s": round(dt, 2),
         "cpu_steal_pct": steal_pct, "cpu_iowait_pct": iowait_pct,
         "cpu_cores": os.cpu_count(),
         "cpu_temp_c": cpu_temp_c(),
         "load": [float(x) for x in read("/proc/loadavg").split()[:3]],
         "pressure": pressure(),
         "ram_total": mem["MemTotal"],
         "ram_used": mem["MemTotal"] - mem["MemAvailable"],
         "ram_available": mem["MemAvailable"],
         "ram_cached": mem.get("Cached", 0) + mem.get("Buffers", 0),
         "swap_total": mem.get("SwapTotal", 0),
         "swap_used": mem.get("SwapTotal", 0) - mem.get("SwapFree", 0),
         "disk_total": disk_total, "disk_used": disk_used,
         "inode_pct": round(100.0 * (st.f_files - st.f_favail) / st.f_files, 1)
                      if st.f_files else None,
         "disk_avail": disk_avail, "disk_pct": disk_pct,
         "disk_read_rate": int(dio_rd), "disk_write_rate": int(dio_wr),
         "rx_rate": int(rxr), "tx_rate": int(txr),
         "net_ifaces": ifaces, "net_iface_rates": iface_rates,
         "net_errors_total": ndetail["errors"],
         "net_drops_total": ndetail["drops"],
         "rx_total": tr["rx"], "tx_total": tr["tx"], "quota_bytes": QUOTA,
         "quota_days": QUOTA_DAYS,
         "traffic_since": tr["since"],
         "burn_bytes_day": int(burn_day),
         "projected_30d": int(burn_day * QUOTA_DAYS),
         "quota_days_left": round((QUOTA - used_traf) / burn_day, 1)
                            if burn_day > 0 else None,
         "runner_processes": runner_processes(dt),
         "disk_breakdown": disk_breakdown()}
    last = c.execute("SELECT MAX(ts) t FROM samples").fetchone()["t"] or 0
    if now - last >= 20:
        c.execute("INSERT INTO samples VALUES(?,?,?,?,?,?,?,?)",
                  (m["ts"], m["cpu_pct"], m["ram_used"], m["rx_rate"],
                   m["tx_rate"], tr["rx"], tr["tx"], m["disk_used"]))
        c.execute("DELETE FROM samples WHERE ts < ?",
                  (now - SAMPLE_RETENTION_DAYS * 86400,))
    c.commit()
    return m


def downsample(rows, max_points=720):
    """Bucket-average samples so a 7d/30d chart stays light and honest
    (bucket_s tells the UI the real resolution; gaps stay visible)."""
    if len(rows) <= max_points:
        return rows, 0
    span = max(1, rows[-1]["ts"] - rows[0]["ts"])
    bucket = max(20, span // max_points)
    out, cur = [], None
    for r in rows:
        b = r["ts"] // bucket * bucket
        if cur is None or cur["ts"] != b:
            cur = {"ts": b, "_n": 0, "cpu_pct": 0.0, "ram_used": 0,
                   "rx_rate": 0, "tx_rate": 0, "rx_total": 0,
                   "tx_total": 0, "disk_used": 0}
            out.append(cur)
        cur["_n"] += 1
        cur["cpu_pct"] += r["cpu_pct"] or 0
        cur["ram_used"] += r["ram_used"] or 0
        cur["rx_rate"] += r["rx_rate"] or 0
        cur["tx_rate"] += r["tx_rate"] or 0
        cur["rx_total"] = max(cur["rx_total"], r["rx_total"] or 0)
        cur["tx_total"] = max(cur["tx_total"], r["tx_total"] or 0)
        cur["disk_used"] = r["disk_used"] or 0
    for cur in out:
        n = cur.pop("_n")
        cur["cpu_pct"] = round(cur["cpu_pct"] / n, 1)
        cur["ram_used"] = int(cur["ram_used"] / n)
        cur["rx_rate"] = int(cur["rx_rate"] / n)
        cur["tx_rate"] = int(cur["tx_rate"] / n)
    return out, bucket


# -------------------------------------------------------------------- jobs
KV = re.compile(r'"k":\s*"([\w.]+)",\s*\n?\s*"v":\s*"((?:\\.|[^"\\])*)"')
TS = re.compile(r"\[(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})Z")
WANT = {"workflow", "repository", "run_id", "run_number", "actor",
        "event_name", "head_ref", "ref_name", "job"}


def _unesc(v):
    try:
        return json.loads('"' + v + '"')
    except Exception:
        return v


_FAIL_RULES = (
    ("timeout", ("timed out", "timeout", "deadline exceeded")),
    ("cancelled", ("cancelled", "canceled", "operation was canceled")),
    ("disk", ("no space left", "disk quota", "enospc")),
    ("network", ("connection reset", "connection refused", "dns",
                 "network is unreachable", "could not resolve", "502", "503")),
    ("permission", ("permission denied", "unauthorized", "403", "401")),
    ("test", ("test failed", "tests failed", "assertion", "failures:")),
    ("build", ("error[", "cannot find", "compilation", "build failed",
               "linker", "syntax error")),
    ("dependency", ("failed to fetch", "could not download", "404",
                    "no matching distribution", "lock file")),
)


def classify_failure(result, hint):
    """Coarse, honest failure bucket from the result + first error line."""
    if result == "Cancelled":
        return "cancelled"
    h = (hint or "").lower()
    for cat, needles in _FAIL_RULES:
        if any(n in h for n in needles):
            return cat
    return "unknown"


def extract_error_hint(text):
    m = re.search(r"##\[error\](.+)", text)
    if not m:
        m = re.search(r"^.*\b(?:Error|error):\s*(.+)$", text, re.M)
    if not m:
        return ""
    hint = TS.sub("", m.group(1)).strip(" ]")
    if "errorMessages" in hint:
        return ""
    return hint[:220]


def parse_worker_text(text, filename):
    ctx = {}
    for k, v in KV.findall(text):
        if k in WANT and k not in ctx:
            ctx[k] = _unesc(v)
    stamps = TS.findall(text)
    if not stamps or "workflow" not in ctx:
        return None
    fmt = "%Y-%m-%d %H:%M:%S"
    start = datetime.strptime(stamps[0], fmt).replace(tzinfo=timezone.utc)
    end = datetime.strptime(stamps[-1], fmt).replace(tzinfo=timezone.utc)
    done = "Job completed." in text
    m = re.search(r"Job result after all job steps finish: (\w+)", text)
    dn = re.search(r'"DisplayName":\s*"((?:\\.|[^"\\])*)"', text)
    prm = re.search(r"refs/pull/(\d+)/merge", text)
    prt = re.search(r'"k":\s*"title",\s*\n?\s*"v":\s*"((?:\\.|[^"\\])*)"', text)
    return {"id": f"{ctx.get('run_id','?')}-{filename}",
            "workflow": ctx.get("workflow", "?"),
            "job": _unesc(dn.group(1)) if dn else ctx.get("job", "—"),
            "repository": ctx.get("repository", "?"),
            "run_id": ctx.get("run_id", ""), "run_number": ctx.get("run_number", ""),
            "actor": ctx.get("actor", ""), "event": ctx.get("event_name", ""),
            "branch": ctx.get("head_ref") or ctx.get("ref_name", ""),
            "start": int(start.timestamp()), "end": int(end.timestamp()),
            "duration_min": round((end - start).total_seconds() / 60, 2),
            "result": m.group(1) if m else ("Running" if not done else "Unknown"),
            "pr_number": int(prm.group(1)) if prm else None,
            "pr_title": _unesc(prt.group(1)) if prt and prm else "",
            "error_hint": extract_error_hint(text) if done else "",
            "running": not done}


def parse_worker(path):
    try:
        return parse_worker_text(read(path), os.path.basename(path))
    except Exception:
        return None


def percentile(vals, q):
    """Nearest-rank percentile (q in 0..100)."""
    if not vals:
        return 0
    s = sorted(vals)
    idx = max(0, min(len(s) - 1, int(q / 100 * len(s) + 0.5) - 1))
    return round(s[idx], 2)


def p95(vals):
    return percentile(vals, 95)


def split_segments(start, end):
    """Yield (day_key, weekday Mon=0, hour, minutes) splitting a job at
    local hour boundaries so minutes land in the hour/day they ran in."""
    if end <= start:
        end = start + 1
    t = start
    while t < end:
        local = t + TZ_OFFSET
        next_hour = (local // 3600 + 1) * 3600 - TZ_OFFSET
        seg_end = min(end, next_hour)
        d = datetime.fromtimestamp(local, timezone.utc)
        yield d.strftime("%Y-%m-%d"), d.weekday(), d.hour, (seg_end - t) / 60
        t = seg_end


def union_busy_minutes(rows):
    """Minutes the runner was actually occupied (overlaps counted once)."""
    iv = sorted((j["start"], max(j["end"], j["start"] + 1)) for j in rows)
    total, cs, ce = 0, None, None
    for s, e in iv:
        if cs is None:
            cs, ce = s, e
        elif s <= ce:
            ce = max(ce, e)
        else:
            total += ce - cs
            cs, ce = s, e
    if cs is not None:
        total += ce - cs
    return total / 60


def eta_for(rows, running):
    """Expected duration of the running job from history of the same
    workflow+job (falling back to the workflow). Median-based, with the
    sample size so the UI can show how much to trust it."""
    if not running:
        return None
    exact = [j["duration_min"] for j in rows
             if j["workflow"] == running["workflow"]
             and j["job"] == running["job"]
             and j["result"] in ("Succeeded", "Failed")]
    pool, basis = (exact, "workflow+job") if len(exact) >= 2 else (
        [j["duration_min"] for j in rows
         if j["workflow"] == running["workflow"]
         and j["result"] in ("Succeeded", "Failed")], "workflow")
    if not pool:
        return None
    expected = percentile(pool, 50)
    elapsed = max(0.0, (time.time() - running["start"]) / 60)
    return {"expected_min": expected, "p95_min": percentile(pool, 95),
            "elapsed_min": round(elapsed, 1),
            "remaining_min": round(max(0.0, expected - elapsed), 1),
            "over_expected": elapsed > expected,
            "based_on": len(pool), "basis": basis}


def analytics(c, running):
    rows = [dict(r) for r in c.execute("SELECT * FROM jobs ORDER BY start")]
    now = int(time.time())
    by_wf = {}
    days = {}          # day -> {jobs(start-day), minutes(split), ok, failed}
    heat = [[0.0] * 24 for _ in range(7)]
    stack_by_day = {}  # day -> {workflow: split minutes}
    for j in rows:
        w = by_wf.setdefault(j["workflow"], {"jobs": 0, "minutes": 0.0,
                             "ok": 0, "failed": 0, "durations": [], "last": 0})
        w["jobs"] += 1; w["minutes"] += j["duration_min"]
        w["ok"] += j["result"] == "Succeeded"
        w["failed"] += j["result"] == "Failed"
        w["durations"].append(j["duration_min"])
        w["last"] = max(w["last"], j["start"])
        start_day = datetime.fromtimestamp(j["start"] + TZ_OFFSET,
                                           timezone.utc).strftime("%Y-%m-%d")
        e = days.setdefault(start_day, {"day": start_day, "jobs": 0,
                                        "minutes": 0.0, "ok": 0, "failed": 0})
        e["jobs"] += 1
        e["ok"] += j["result"] == "Succeeded"
        e["failed"] += j["result"] == "Failed"
        for day, weekday, hour, mins in split_segments(j["start"], j["end"]):
            de = days.setdefault(day, {"day": day, "jobs": 0, "minutes": 0.0,
                                       "ok": 0, "failed": 0})
            de["minutes"] += mins
            heat[weekday][hour] += mins
            sd = stack_by_day.setdefault(day, {})
            sd[j["workflow"]] = sd.get(j["workflow"], 0.0) + mins

    def day_key(ts):
        return datetime.fromtimestamp(ts + TZ_OFFSET, timezone.utc).strftime("%Y-%m-%d")

    workflows = []
    for k, w in sorted(by_wf.items(), key=lambda x: -x[1]["minutes"]):
        decided = w["ok"] + w["failed"]
        recent = [j["duration_min"] for j in rows if j["workflow"] == k
                  and j["start"] >= now - 7 * 86400
                  and j["result"] in ("Succeeded", "Failed")]
        prior = [j["duration_min"] for j in rows if j["workflow"] == k
                 and now - 14 * 86400 <= j["start"] < now - 7 * 86400
                 and j["result"] in ("Succeeded", "Failed")]
        med_r = percentile(recent, 50) if len(recent) >= 3 else None
        med_p = percentile(prior, 50) if len(prior) >= 3 else None
        workflows.append({
            "median_7d": med_r, "median_prev7d": med_p,
            "median_change_pct": round(100 * (med_r - med_p) / med_p)
                                 if med_r and med_p else None,
            "regression": bool(med_r and med_p and med_r > med_p * 1.5
                               and med_r - med_p >= 1),
            "workflow": k, "jobs": w["jobs"],
            "minutes": round(w["minutes"], 1),
            "avg_min": round(w["minutes"] / w["jobs"], 2),
            "median_min": percentile(w["durations"], 50),
            "p95_min": percentile(w["durations"], 95),
            # Cancelled/unknown are not failures: excluded from denominator.
            "success_pct": round(100 * w["ok"] / decided) if decided else None,
            "ok": w["ok"], "failed": w["failed"], "last": w["last"]})

    daily = []
    for i in range(13, -1, -1):
        d = day_key(now - i * 86400)
        e = days.get(d, {"day": d, "jobs": 0, "minutes": 0.0, "ok": 0, "failed": 0})
        daily.append({**e, "minutes": round(e["minutes"], 1)})
    heat = [[round(v, 1) for v in r] for r in heat]
    cal = []
    for i in range(83, -1, -1):
        d = day_key(now - i * 86400)
        e = days.get(d, {"jobs": 0, "minutes": 0.0, "ok": 0, "failed": 0})
        cal.append({"day": d, "jobs": e["jobs"], "minutes": round(e["minutes"], 1)})
    wf_names = [w["workflow"] for w in workflows[:6]]
    stack = []
    for e in daily:
        per = stack_by_day.get(e["day"], {})
        other = sum(v for k, v in per.items() if k not in wf_names)
        stack.append({"day": e["day"],
                      "parts": [round(per.get(n, 0.0), 1) for n in wf_names] +
                               ([round(other, 1)] if other else [])})
    failures = {}
    reasons = {}
    for j in rows:
        if j["result"] not in ("Succeeded", "Running"):
            failures[j["result"]] = failures.get(j["result"], 0) + 1
            cat = classify_failure(j["result"], j.get("error_hint"))
            r = reasons.setdefault(cat, {"category": cat, "jobs": 0,
                                         "example": ""})
            r["jobs"] += 1
            if j.get("error_hint") and not r["example"]:
                r["example"] = j["error_hint"]
    durs = [j["duration_min"] for j in rows]
    hist = []
    if durs:
        edges = [0, 1, 2, 5, 10, 20, 40, 80, 1e9]
        for a, b in zip(edges, edges[1:]):
            hist.append({"label": f"{a}–{b if b < 1e8 else '∞'}",
                         "jobs": sum(a <= v < b for v in durs)})
    hour_tot = [round(sum(heat[d][h] for d in range(7)), 1) for h in range(24)]
    total_min = sum(durs)
    span_min = (now - rows[0]["start"]) / 60 if rows else 0
    busy_min = union_busy_minutes(rows)
    busy_pct = round(min(100.0, 100 * busy_min / span_min), 1) if span_min > 0 else 0
    fail24 = sum(1 for j in rows if j["result"] == "Failed" and j["start"] > now - 86400)
    fail_prev = sum(1 for j in rows if j["result"] == "Failed"
                    and now - 172800 < j["start"] <= now - 86400)
    # Reliability: success over decided jobs, last 7 days vs all time.
    def success_rate(since):
        ok = sum(1 for j in rows if j["result"] == "Succeeded" and j["start"] >= since)
        bad = sum(1 for j in rows if j["result"] == "Failed" and j["start"] >= since)
        return (round(100 * ok / (ok + bad), 1) if (ok + bad) else None, ok + bad)
    sr7, sr7n = success_rate(now - 7 * 86400)
    sr_all, sr_all_n = success_rate(0)
    insights = {
        "busiest_hour": max(range(24), key=lambda h: hour_tot[h]) if any(hour_tot) else None,
        "busiest_hour_min": max(hour_tot) if hour_tot else 0,
        "today_min": daily[-1]["minutes"] if daily else 0,
        "yesterday_min": daily[-2]["minutes"] if len(daily) > 1 else 0,
        "fail_24h": fail24, "fail_prev_24h": fail_prev,
        "idle_pct": round(100 - busy_pct, 1),
        "jobs_24h": sum(1 for j in rows if j["start"] > now - 86400),
        "min_24h": round(sum(j["duration_min"] for j in rows
                             if j["start"] > now - 86400), 1),
        "success_7d_pct": sr7, "success_7d_n": sr7n,
        "success_all_pct": sr_all, "success_all_n": sr_all_n,
        "eta": eta_for(rows, running),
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
        "failure_reasons": sorted(reasons.values(),
                                  key=lambda r: -r["jobs"]),
        "cost": {"rate_per_min_usd": COST_PER_MIN,
                 "total_usd": round(total_min * COST_PER_MIN, 2),
                 "minutes_30d": round(sum(j["duration_min"] for j in rows
                                          if j["start"] >= now - 30 * 86400), 1),
                 "last_30d_usd": round(sum(j["duration_min"] for j in rows
                                           if j["start"] >= now - 30 * 86400)
                                       * COST_PER_MIN, 2)},
        "outliers": duration_outliers(rows),
        "slos": workflow_slos(rows),
        "job_traffic": job_traffic(c, rows),
        "cache_steps": [dict(r) for r in c.execute(
            "SELECT step_name, COUNT(*) n, ROUND(AVG(duration_s)) avg_s, "
            "MAX(duration_s) max_s FROM steps "
            "WHERE lower(step_name) LIKE '%cache%' AND duration_s IS NOT NULL "
            "GROUP BY step_name ORDER BY avg_s DESC LIMIT 6")],
        "recon": (lambda r: {"n": r[0], "avg_abs_diff_min": r[1],
                             "max_abs_diff_min": r[2]} if r else None)(
            c.execute("SELECT COUNT(*), ROUND(AVG(ABS(diff_min)),2), "
                      "ROUND(MAX(ABS(diff_min)),2) FROM recon").fetchone()),
        "steps_coverage": c.execute(
            "SELECT COUNT(DISTINCT run_id) FROM steps").fetchone()[0],
        "slowest_steps": [dict(r) for r in c.execute(
            "SELECT step_name, workflow, COUNT(*) n, "
            "ROUND(AVG(duration_s)) avg_s, MAX(duration_s) max_s "
            "FROM steps WHERE duration_s IS NOT NULL "
            "GROUP BY step_name, workflow ORDER BY avg_s DESC LIMIT 8")],
        "busy_pct_7d": round(min(100.0, 100 * union_busy_minutes(
            [j for j in rows if j["start"] >= now - 7 * 86400])
            / (7 * 24 * 60)), 1),
        "top_longest": sorted(rows, key=lambda j: -j["duration_min"])[:5],
        "busy_pct": busy_pct, "busy_minutes_union": round(busy_min, 1),
        "first_job": rows[0]["start"] if rows else None,
        "last_job": rows[-1] if rows else None,
        "avg_min": round(total_min / len(rows), 2) if rows else 0,
        "median_min": percentile(durs, 50),
        "p95_min": percentile(durs, 95),
    }


def sync_jobs(c):
    """Import completed jobs from Worker logs; report running ones.
    Parsed files are cached by (mtime, size) — a poll no longer re-reads
    every historical log on every request."""
    running_jobs = []
    try:
        files = sorted(f for f in os.listdir(DIAG) if f.startswith("Worker_"))
    except Exception:
        files = []
    seen = set()
    now = time.time()
    for f in files:
        path = os.path.join(DIAG, f)
        seen.add(path)
        try:
            st = os.stat(path)
        except OSError:
            continue
        cached = _parse_cache.get(path)
        if cached and cached[0] == st.st_mtime and cached[1] == st.st_size:
            j = cached[2]
        else:
            j = parse_worker(path)
            _parse_cache[path] = (st.st_mtime, st.st_size, j)
        if not j:
            continue
        if j["running"]:
            # A long silent step writes no log lines; trust the file for
            # 30 min, flag staleness after 15 so the UI can say so.
            if now - st.st_mtime < 1800:
                rj = dict(j)
                rj["end"] = int(now)
                rj["duration_min"] = round((now - j["start"]) / 60, 2)
                rj["log_age_s"] = int(now - st.st_mtime)
                rj["stale"] = now - st.st_mtime > 900
                running_jobs.append(rj)
            continue
        c.execute("""INSERT INTO jobs VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                     ON CONFLICT(id) DO UPDATE SET
                       workflow=excluded.workflow, job=excluded.job,
                       end=excluded.end, duration_min=excluded.duration_min,
                       result=excluded.result,
                       error_hint=CASE WHEN excluded.error_hint != ''
                                       THEN excluded.error_hint
                                       ELSE jobs.error_hint END,
                       pr_number=COALESCE(excluded.pr_number, jobs.pr_number),
                       pr_title=CASE WHEN excluded.pr_title != ''
                                     THEN excluded.pr_title ELSE jobs.pr_title END""",
                  (j["id"], j["workflow"], j["job"], j["repository"], j["run_id"],
                   j["run_number"], j["actor"], j["event"], j["branch"], j["start"],
                   j["end"], j["duration_min"], j["result"],
                   j.get("pr_number"), j.get("pr_title", ""),
                   j.get("error_hint", "")))
    for path in list(_parse_cache):
        if path not in seen:
            del _parse_cache[path]
    c.commit()
    running_jobs.sort(key=lambda j: j["start"])
    jobs = [dict(r) for r in c.execute(
        "SELECT * FROM jobs ORDER BY start DESC LIMIT 250")]
    tot = c.execute("""SELECT COUNT(*) n, COALESCE(SUM(duration_min),0) mins,
        SUM(result='Succeeded') ok, SUM(result='Failed') failed FROM jobs""").fetchone()
    return jobs, (running_jobs[0] if running_jobs else None), running_jobs, {
        "jobs": tot["n"], "minutes": round(tot["mins"], 1),
        "success": tot["ok"] or 0, "failed": tot["failed"] or 0}


# ------------------------------------------------------------------ github
_gh_cache = {"t": 0, "v": None}
_etag_cache = {}   # path -> (etag, data)
_rate = {}


def _gh(path, token):
    """GET with ETag revalidation (304s don't burn rate limit)."""
    headers = {"Authorization": "Bearer " + token,
               "Accept": "application/vnd.github+json",
               "X-GitHub-Api-Version": "2022-11-28",
               "User-Agent": "self-runner-manager/" + APP_VERSION}
    cached = _etag_cache.get(path)
    if cached:
        headers["If-None-Match"] = cached[0]
    req = urllib.request.Request("https://api.github.com" + path, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=4) as r:
            data = json.loads(r.read())
            etag = r.headers.get("ETag")
            if etag:
                _etag_cache[path] = (etag, data)
            _rate.update(remaining=r.headers.get("X-RateLimit-Remaining"),
                         reset=r.headers.get("X-RateLimit-Reset"))
            try:
                from email.utils import parsedate_to_datetime
                _rate["skew_s"] = int(parsedate_to_datetime(
                    r.headers["Date"]).timestamp() - time.time())
            except Exception:
                pass
            return data
    except urllib.error.HTTPError as e:
        if e.code == 304 and cached:
            return cached[1]
        raise


def labels_match(job_labels, runner_labels):
    """A job can run here iff every label it asks for is on this runner."""
    if job_labels is None or runner_labels is None:
        return None
    return {str(x).lower() for x in job_labels} <= \
           {str(x).lower() for x in runner_labels}


def host_of(name, labels=None):
    """Physical host behind a runner registration, derived generically:
    a `host-<name>` label wins, else the prefix before `-runner`
    (geneva-runner-* / hetzner-runner-*), else the full name. One host
    may carry several registrations (per repo / lane); parallel
    capacity counts hosts, never registrations."""
    for lb in labels or []:
        lb = str(lb)
        if lb.lower().startswith("host-") and len(lb) > 5:
            return lb[5:].lower()
    name = str(name or "")
    if "-runner" in name and name.split("-runner", 1)[0]:
        return name.split("-runner", 1)[0].lower()
    return name.lower()


def _reg_host(reg):
    return reg.get("host") or host_of(reg.get("name"), reg.get("labels"))


def active_fleet(fleet):
    """Active-only rule: offline registrations are stale remnants of
    servers that no longer exist (GitHub keeps them listed forever).
    They are pruned at the source — never grouped, counted, persisted
    or shown. A host exists exactly while >=1 registration is online
    (or, for registry hosts, while its agent answers: hosts_payload)."""
    return [r for r in fleet or [] if r.get("status") == "online"]


def fleet_hosts(fleet, effective=None):
    """Active registrations grouped by host: repos/labels union,
    online/busy/idle counts, host state, is_this_host. Hosts with no
    online registration do not exist here at all."""
    fleet = active_fleet(fleet)
    eff_host = None
    for r in fleet:
        if effective and r.get("name") == effective:
            eff_host = _reg_host(r)
    if eff_host is None and effective:
        eff_host = host_of(effective)
    groups = {}
    for r in fleet:
        host = _reg_host(r)
        g = groups.setdefault(host, {
            "host": host, "registrations": [], "repos": set(),
            "labels": set(), "online": 0, "busy": 0, "idle": 0,
            "is_this_host": bool(r.get("is_this")) or host == eff_host})
        g["registrations"].append(r)
        if r.get("repo"):
            g["repos"].add(r["repo"])
        g["labels"].update(str(x) for x in r.get("labels") or [])
        if r.get("status") == "online":
            g["online"] += 1
            g["busy" if r.get("busy") else "idle"] += 1
        g["is_this_host"] = g["is_this_host"] or bool(r.get("is_this"))
    out = []
    for g in groups.values():
        g["repos"] = sorted(g["repos"])
        g["labels"] = sorted(g["labels"])
        g["registration_names"] = sorted(
            r.get("name") or "" for r in g["registrations"])
        g["state"] = ("busy" if g["busy"] else
                      "idle" if g["online"] else "offline")
        out.append(g)
    return sorted(out, key=lambda g: (not g["is_this_host"], g["host"]))


def fleet_summary(fleet, effective=None):
    """Measured ACTIVE fleet size in hosts (the scaling unit). Offline
    registrations/hosts are pruned, so hosts == online_hosts and
    registrations == online_registrations by construction."""
    hosts = fleet_hosts(fleet, effective)
    busy = [g for g in hosts if g["busy"]]
    return {"hosts": len(hosts), "online_hosts": len(hosts),
            "busy_hosts": len(busy),
            "idle_hosts": len(hosts) - len(busy),
            "host_names": [g["host"] for g in hosts],
            "online_host_names": [g["host"] for g in hosts],
            "busy_host_names": [g["host"] for g in busy],
            "registrations": sum(g["online"] for g in hosts),
            "online_registrations": sum(g["online"] for g in hosts),
            "busy_registrations": sum(g["busy"] for g in hosts)}


def eligible_hosts(fleet, repo, job_labels):
    """Distinct online hosts that can take a job: a registration in the
    job's repo whose labels are a superset of the job's labels.
    None when job labels are unknown (eligibility unknowable)."""
    if job_labels is None:
        return None
    hosts = []
    for r in fleet or []:
        if r.get("status") != "online":
            continue
        if repo and r.get("repo") != repo:
            continue
        if labels_match(job_labels, r.get("labels")):
            h = _reg_host(r)
            if h not in hosts:
                hosts.append(h)
    return sorted(hosts)


def annotate_eligibility(item, fleet, effective=None):
    """Fleet eligibility fields on a queued run, keeping for_this_runner
    meaning THIS host only (back-compat). job_labels may be one label
    list, or queued_job_labels a list of per-job label lists."""
    label_sets = item.get("queued_job_labels")
    if label_sets is None:
        label_sets = [item["job_labels"]] if item.get("job_labels") is not None else None
    if label_sets is None:
        item.update(eligible_hosts=None, eligible_host_count=None,
                    for_fleet=None)
        return item
    hosts = set()
    for labels in label_sets:
        hosts.update(eligible_hosts(fleet, item.get("repo"), labels) or [])
    this_host = None
    for r in fleet or []:
        if effective and r.get("name") == effective:
            this_host = _reg_host(r)
    if this_host is None and effective:
        this_host = host_of(effective)
    item["eligible_hosts"] = sorted(hosts)
    item["eligible_host_count"] = len(hosts)
    item["for_fleet"] = bool(hosts)
    item["for_this_runner"] = bool(this_host and this_host in hosts)
    return item


def schedule_etas(items, fleet, duration_of, host_available=None):
    """List-scheduling ETA per queued item across its eligible hosts:
    each item starts when its earliest eligible host frees, then
    occupies that host for its expected duration. Items with no
    eligible online host get eta_start_min=None (never a fake 0).
    Returns the host availability map after scheduling."""
    avail = dict(host_available or {})
    for g in fleet_hosts(fleet):
        if g["online"]:
            avail.setdefault(g["host"], 0.0)
    for it in items:
        hosts = it.get("eligible_hosts")
        if hosts is None:
            hosts = eligible_hosts(fleet, it.get("repo"),
                                   it.get("job_labels")
                                   if it.get("job_labels") is not None
                                   else it.get("labels"))
            it["eligible_hosts"] = hosts
            it["eligible_host_count"] = len(hosts) if hosts is not None else None
            it["for_fleet"] = bool(hosts) if hosts is not None else None
        dur = duration_of(it) or 0
        if not hosts:
            it["eta_start_min"] = None
            it["eta_finish_min"] = None
            continue
        host = min(hosts, key=lambda h: avail.get(h, 0.0))
        start = avail.get(host, 0.0)
        it["eta_start_min"] = round(start, 1)
        it["eta_finish_min"] = round(start + dur, 1)
        it["eta_host"] = host
        avail[host] = start + dur
    return avail


def persist_fleet_snapshot(c, live):
    """Persist the latest measured ACTIVE fleet (summary +
    registrations) so queue/KPI/scale endpoints scale with it between
    GitHub reads. Only a real GitHub read overwrites; empty/local
    never does. Offline registrations are pruned before storage, so
    a dead server leaves no trace in the data source."""
    raw = (live or {}).get("fleet") or []
    fleet = active_fleet(raw)
    # A real GitHub read that sees registrations but none online still
    # overwrites: the previous active snapshot is exactly the stale
    # data that must disappear. (github_live already prunes `fleet`,
    # so all-offline arrives as fleet=[] + fleet_state="offline".)
    if (live or {}).get("source") != "github" or \
            not (raw or (live or {}).get("fleet_state") == "offline"):
        return None
    snap = {"ts": int(time.time()),
            "summary": fleet_summary(fleet, live.get("runner_name")),
            "fleet": fleet,
            "hosts": fleet_hosts(fleet, live.get("runner_name"))}
    c.execute("INSERT OR REPLACE INTO kv VALUES('fleet_snapshot',?)",
              (json.dumps(snap),))
    c.commit()
    return snap


def load_fleet_snapshot(c):
    """Snapshot with stale registrations/hosts pruned. A pre-active-only
    snapshot still sitting in the DB is rewritten pruned on first read,
    so the dead hosts are removed from the data source itself, not
    merely filtered on the way out."""
    try:
        row = c.execute(
            "SELECT v FROM kv WHERE k='fleet_snapshot'").fetchone()
        if not row:
            return None
        snap = json.loads(row[0])
        fleet = active_fleet(snap.get("fleet"))
        if len(fleet) != len(snap.get("fleet") or []):
            snap = {**snap, "fleet": fleet,
                    "summary": fleet_summary(fleet),
                    "hosts": fleet_hosts(fleet)}
            c.execute(
                "INSERT OR REPLACE INTO kv VALUES('fleet_snapshot',?)",
                (json.dumps(snap),))
            c.commit()
        return snap
    except Exception:
        return None


def _step_seconds(st):
    try:
        fmt = "%Y-%m-%dT%H:%M:%SZ"
        a = datetime.strptime(st["started_at"], fmt)
        b = datetime.strptime(st["completed_at"], fmt) \
            if st.get("completed_at") else datetime.utcnow()
        return max(0, int((b - a).total_seconds()))
    except Exception:
        return None


def _run_item(run, repo, now):
    prs = run.get("pull_requests") or []
    created = run.get("created_at") or ""
    wait_min = None
    try:
        ts = datetime.strptime(created, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc).timestamp()
        wait_min = round(max(0.0, (now - ts) / 60), 1)
    except Exception:
        pass
    return {"run_id": run["id"], "run_number": run["run_number"],
            "workflow": run.get("name", ""), "branch": run.get("head_branch", ""),
            "event": run.get("event", ""), "status": run.get("status", ""),
            "title": run.get("display_title", ""),
            "html_url": run.get("html_url", ""), "repo": repo,
            "started_at": run.get("run_started_at") or created,
            "created_at": created, "wait_min": wait_min,
            "pr_number": prs[0]["number"] if prs else None,
            "for_this_runner": None, "job_labels": None,
            "for_fleet": None, "eligible_hosts": None,
            "eligible_host_count": None, "runner_name": None,
            "host": None}


def filter_queue(queued, me, running):
    """Drop stale (>24h) queued runs only. Repo filtering is gone: the
    fleet may serve any checked repo, and per-item eligibility fields
    say where a job can land. Returns (kept, stale_count)."""
    kept, stale = [], 0
    for q in queued:
        if (q.get("wait_min") or 0) > 1440:
            stale += 1
            continue
        kept.append(q)
    return kept, stale


def version_tuple(v):
    return tuple(int(x) for x in re.findall(r"\d+", v or "")[:3]) or (0,)


def disk_forecast(samples, disk_total):
    """Robust trend of disk_used -> days until full.

    Cache downloads/cleanups make raw linear regression scream. Use
    hourly medians, ignore history before the last big cleanup drop,
    and compare first-third vs last-third medians. None when there is
    not enough trustworthy span."""
    pts = [(r["ts"], r["disk_used"]) for r in samples if r.get("disk_used")]
    if len(pts) < 10:
        return None
    cut = 0
    for i in range(1, len(pts)):
        if pts[i - 1][1] - pts[i][1] > 0.05 * disk_total:
            cut = i
    pts = pts[cut:]
    if len(pts) < 10 or pts[-1][0] - pts[0][0] < 6 * 3600:
        return None
    hours = {}
    for ts, used in pts:
        hours.setdefault(ts // 3600, []).append(used)
    med = [(h * 3600, percentile(v, 50)) for h, v in sorted(hours.items())]
    if len(med) < 6:
        return None
    third = max(1, len(med) // 3)
    first = percentile([y for _, y in med[:third]], 50)
    last = percentile([y for _, y in med[-third:]], 50)
    span_days = (med[-1][0] - med[0][0]) / 86400
    if span_days <= 0:
        return None
    per_day = (last - first) / span_days
    if per_day <= 0:
        return {"bytes_per_day": int(per_day), "days_until_full": None}
    remaining = max(0, disk_total - pts[-1][1])
    return {"bytes_per_day": int(per_day),
            "days_until_full": round(remaining / per_day, 1),
            "basis": "hourly medians, post-cleanup window"}


def duration_outliers(rows, limit=5):
    """Recent jobs far above their workflow median (MAD-based)."""
    by_wf = {}
    for j in rows:
        if j["result"] in ("Succeeded", "Failed"):
            by_wf.setdefault(j["workflow"], []).append(j)
    out = []
    for wf, jobs in by_wf.items():
        if len(jobs) < 8:
            continue
        durs = [j["duration_min"] for j in jobs]
        med = percentile(durs, 50)
        mad = percentile([abs(d - med) for d in durs], 50) or 0.5
        for j in jobs[-30:]:
            if j["duration_min"] > med + 4 * mad and j["duration_min"] > 2 * med:
                out.append({"workflow": wf, "job": j["job"],
                            "start": j["start"],
                            "duration_min": j["duration_min"],
                            "median_min": med, "run_id": j["run_id"],
                            "repository": j["repository"],
                            "pr_number": j.get("pr_number")})
    return sorted(out, key=lambda x: -x["start"])[:limit]


def queue_eta_min(live, a):
    """Minutes until a newly queued job would start. With a measured
    fleet this is list-scheduling across eligible hosts (per repo/label
    pool): existing queued jobs occupy their earliest eligible host,
    the new job starts at the earliest host to free. No eligible
    online host -> None, never a fake 0. Without fleet data (local
    source) the old single-host estimate is kept, labelled by source.
    Estimate, labelled as such. Also annotates queued eta_start_min."""
    queued = live.get("queued", []) or []
    median = a.get("median_min") or 0
    fleet = live.get("fleet") or []
    if not fleet and live.get("fleet_state") == "offline":
        # Measured fleet, nobody online (offline registrations are
        # pruned from `fleet`): no ETA, never a fake single-host one.
        for q in queued:
            q["eta_start_min"] = None
        return None
    if not fleet:
        queued_here = [q for q in queued if q.get("for_this_runner")]
        if live.get("state") == "idle":
            return 0.0
        eta = (a.get("insights") or {}).get("eta") or {}
        remaining = eta.get("remaining_min")
        if not remaining:
            p95_left = (eta.get("p95_min") or 0) - (eta.get("elapsed_min") or 0)
            remaining = p95_left if p95_left > 0 else median / 2
        return round(remaining + len(queued_here) * median, 1)
    eta = (a.get("insights") or {}).get("eta") or {}
    remaining = eta.get("remaining_min")
    if not remaining:
        p95_left = (eta.get("p95_min") or 0) - (eta.get("elapsed_min") or 0)
        remaining = p95_left if p95_left > 0 else median / 2
    # Busy hosts free after their current job (local remaining where
    # known, else half a median); idle online hosts are free now.
    avail = {}
    for g in fleet_hosts(fleet, live.get("runner_name")):
        if g["online"]:
            avail[g["host"]] = remaining if g["busy"] else 0.0
    if not avail:
        for q in queued:
            q["eta_start_min"] = None
        return None
    fleet_queued = [q for q in queued if q.get("for_fleet")]
    avail = schedule_etas(fleet_queued, fleet, lambda q: median, avail)
    return round(min(avail.values()), 1) if avail else None


def recon_diff(gh_min, local_min):
    """Signed GitHub-minus-local duration difference, minutes."""
    if gh_min is None or local_min is None:
        return None
    return round(gh_min - local_min, 2)


def alert_transitions(prev_codes, alerts):
    """(started, cleared) alert code sets between two observations."""
    cur = {a["code"] for a in alerts}
    prev = set(prev_codes or [])
    return sorted(cur - prev), sorted(prev - cur)


def record_alert_events(c, alerts):
    row = c.execute("SELECT v FROM kv WHERE k='last_alerts'").fetchone()
    prev = json.loads(row[0]) if row else []
    started, cleared = alert_transitions(prev, alerts)
    by_code = {a["code"]: a for a in alerts}
    now = int(time.time())
    for code in started:
        a = by_code[code]
        c.execute("INSERT INTO alert_events VALUES(?,?,?,?,?)",
                  (now, code, a["severity"], str(a.get("value")), "started"))
    for code in cleared:
        c.execute("INSERT INTO alert_events VALUES(?,?,?,?,?)",
                  (now, code, "", "", "cleared"))
    c.execute("INSERT OR REPLACE INTO kv VALUES('last_alerts',?)",
              (json.dumps(sorted(by_code)),))
    c.commit()
    return [dict(r) for r in c.execute(
        "SELECT ts, code, severity, value, state FROM alert_events "
        "ORDER BY ts DESC LIMIT 20")]


def record_live_sample(c, live, score):
    """Wave 8: at most one live snapshot per minute (page-open driven,
    honest about coverage) + 24h queue-wait stats from those snapshots."""
    now = int(time.time())
    last = c.execute("SELECT MAX(ts) FROM live_samples").fetchone()[0] or 0
    if now - last >= 60:
        waits = [q.get("wait_min") or 0 for q in live.get("queued") or []]
        c.execute("INSERT INTO live_samples VALUES(?,?,?,?,?,?)",
                  (now, live.get("fleet_state") or live.get("state"),
                   len(live.get("queued") or []),
                   live.get("queue_for_runner"),
                   max(waits) if waits else 0, score))
        c.execute("DELETE FROM live_samples WHERE ts < ?",
                  (now - 30 * 86400,))
        c.commit()
    rows = [dict(r) for r in c.execute(
        "SELECT * FROM live_samples WHERE ts > ? ORDER BY ts",
        (now - 86400,))]
    if not rows:
        return {"samples_24h": 0}
    waits = [r["oldest_wait_min"] for r in rows]
    return {"samples_24h": len(rows),
            "queue_wait_p95_min": percentile(waits, 95),
            "queue_wait_max_min": max(waits),
            "busy_snapshot_pct": round(
                100 * sum(1 for r in rows if r["state"] == "busy") / len(rows), 1)}


def slo_calc(decided, failed, target_pct=SLO_SUCCESS_PCT):
    """Wave 9: error budget for a success-rate SLO."""
    if not decided:
        return None
    allowed_rate = max(0.0, 1 - target_pct / 100)
    allowed = allowed_rate * decided
    return {"decided": decided, "failed": failed,
            "success_pct": round(100 * (decided - failed) / decided, 1),
            "target_pct": target_pct,
            "budget_left": round(allowed - failed, 1),
            "burn_rate": round((failed / decided) / allowed_rate, 2)
            if allowed_rate else None,
            "met": failed <= allowed}


def workflow_slos(rows, now=None):
    now = now or time.time()
    by = {}
    for j in rows:
        if j["start"] < now - 30 * 86400:
            continue
        if j["result"] in ("Succeeded", "Failed"):
            d = by.setdefault(j["workflow"], [0, 0])
            d[0] += 1
            d[1] += j["result"] == "Failed"
    out = []
    for wf, (decided, failed) in by.items():
        calc = slo_calc(decided, failed)
        if calc:
            out.append({"workflow": wf, **calc})
    return sorted(out, key=lambda x: (x["met"], -x["decided"]))


def capacity_model(busy_pct, queue_p95_min, minutes_30d,
                   monthly_cost_usd=RUNNER_MONTHLY_COST_USD,
                   hosted_rate=COST_PER_MIN, online_hosts=None,
                   busy_hosts=None):
    """Capacity vs measured fleet size. recommend_second only fires
    below 2 online hosts; once a second host is measured present it
    flips off and the projection becomes an N->N+1 estimate labelled
    with its measured N basis (wait ~ (N/(N+1))^1.5, so 1->2 ~= 0.35x
    as before). Estimate, never billing/queue truth."""
    busy_pct = busy_pct or 0
    queue_p95_min = queue_p95_min or 0
    measured = online_hosts is not None
    n = max(0, int(online_hosts)) if measured else 1
    pressure = round(min(100, busy_pct * 0.6 +
                         min(60, queue_p95_min) / 60 * 40), 1)
    hosted_equiv = round(minutes_30d * hosted_rate, 2)
    factor = (n / (n + 1)) ** 1.5 if n >= 1 else 0.35
    return {"pressure_score": pressure,
            "busy_pct": busy_pct, "queue_p95_min": queue_p95_min,
            "online_hosts": n if measured else None,
            "busy_hosts": busy_hosts,
            "fleet_busy_pct": (round(100 * busy_hosts / n, 1)
                               if measured and n and busy_hosts is not None
                               else None),
            "measured_hosts": measured,
            "second_runner_present": bool(measured and n >= 2),
            "recommend_second": bool(n < 2 and
                                     (busy_pct >= 50 or queue_p95_min >= 30)),
            "projected_hosts": n + 1,
            "projected_queue_p95_min": round(queue_p95_min * factor, 1),
            "projection_basis": (
                f"estimate: {n}->{n + 1} hosts, "
                + (f"measured online hosts={n}" if measured
                   else "assumed single host (no fleet measurement)")),
            "hosted_equiv_30d_usd": hosted_equiv,
            "runner_monthly_cost_usd": monthly_cost_usd or None,
            "payback": (round(hosted_equiv / monthly_cost_usd, 2)
                        if monthly_cost_usd else None)}


def traffic_delta(samples, start, end):
    """Wave 11: bytes moved during a job from cumulative counters.
    samples: sorted dicts with ts/rx_total/tx_total. None when the
    sample coverage does not bracket the job honestly."""
    if not samples or not start or not end:
        return None
    before = [x for x in samples if x["ts"] <= start]
    after = [x for x in samples if x["ts"] >= end]
    if not before or not after:
        return None
    b, a = before[-1], after[0]
    if start - b["ts"] > 900 or a["ts"] - end > 900:
        return None
    rx, tx = a["rx_total"] - b["rx_total"], a["tx_total"] - b["tx_total"]
    if rx < 0 or tx < 0:
        return None
    return {"rx_bytes": rx, "tx_bytes": tx}


def job_traffic(c, rows, limit=10):
    samples = [dict(r) for r in c.execute(
        "SELECT ts, rx_total, tx_total FROM samples "
        "WHERE rx_total > 0 ORDER BY ts")]
    out = []
    for j in rows[-limit:]:
        d = traffic_delta(samples, j["start"], j["end"])
        if d:
            out.append({"workflow": j["workflow"], "start": j["start"],
                        "duration_min": j["duration_min"], **d})
    return out


def verify_webhook_signature(secret, body, signature):
    """GitHub X-Hub-Signature-256 check, constant-time."""
    if not secret or not signature or not signature.startswith("sha256="):
        return False
    mac = hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(mac, signature[7:])


def _ts(iso):
    if not iso:
        return None
    try:
        return int(datetime.fromisoformat(
            iso.replace("Z", "+00:00")).timestamp())
    except Exception:
        return None


def handle_webhook(c, event, payload, delivery):
    """Wave 13: fast, async state updates from GitHub webhooks.
    No GitHub API calls here — verify, record, upsert queue, return."""
    now = int(time.time())
    action = payload.get("action") or ""
    repo = (payload.get("repository") or {}).get("full_name") or ""
    summary = {}
    if event == "workflow_job":
        job = payload.get("workflow_job") or {}
        prs = job.get("pull_requests") or []
        if not prs:
            row = c.execute("SELECT pr_number FROM run_pr WHERE run_id=?",
                            (str(job.get("run_id") or ""),)).fetchone()
            if row and row[0]:
                prs = [{"number": row[0]}]
        item = {
            "job_id": str(job.get("id")), "repo": repo,
            "workflow": job.get("workflow_name") or "",
            "job_name": job.get("name") or "",
            "run_id": str(job.get("run_id") or ""),
            "run_number": job.get("run_number"),
            "pr_number": prs[0].get("number") if prs else None,
            "branch": job.get("head_branch") or "",
            "status": job.get("status") or action,
            "conclusion": job.get("conclusion"),
            "labels": json.dumps(job.get("labels") or []),
            "runner_name": job.get("runner_name") or "",
            "queued_at": _ts(job.get("created_at")) or now,
            "started_at": _ts(job.get("started_at")),
            "completed_at": _ts(job.get("completed_at")),
            "updated_at": now, "html_url": job.get("html_url") or ""}
        prev = c.execute("SELECT queued_at FROM queue_items WHERE job_id=?",
                         (item["job_id"],)).fetchone()
        if prev and prev[0]:
            item["queued_at"] = prev[0]
        cols = list(item)
        c.execute(
            f"INSERT OR REPLACE INTO queue_items({','.join(cols)}) "
            f"VALUES({','.join('?' * len(cols))})",
            [item[k] for k in cols])
        summary = {"job": item["job_name"], "status": item["status"],
                   "pr": item["pr_number"], "runner": item["runner_name"]}
    elif event == "workflow_run":
        run = payload.get("workflow_run") or {}
        prs = run.get("pull_requests") or []
        if prs:
            c.execute("INSERT OR REPLACE INTO run_pr VALUES(?,?,?,?)",
                      (str(run.get("id")), repo, prs[0].get("number"),
                       run.get("head_branch") or ""))
            c.execute("UPDATE queue_items SET pr_number=? WHERE run_id=? "
                      "AND pr_number IS NULL",
                      (prs[0].get("number"), str(run.get("id"))))
        summary = {"workflow": run.get("name"), "status": run.get("status"),
                   "conclusion": run.get("conclusion"),
                   "run_number": run.get("run_number"),
                   "branch": run.get("head_branch")}
    elif event == "pull_request":
        pr = payload.get("pull_request") or {}
        summary = {"pr": pr.get("number"), "title": (pr.get("title") or "")[:120],
                   "state": pr.get("state"), "merged": pr.get("merged")}
    elif event == "ping":
        summary = {"zen": payload.get("zen"), "hook_id": payload.get("hook_id")}
    c.execute("INSERT OR IGNORE INTO webhook_events VALUES(?,?,?,?,?,?)",
              (delivery or f"{now}-{event}", event, action, repo, now,
               json.dumps(summary)))
    c.execute("DELETE FROM queue_items WHERE status='completed' "
              "AND completed_at < ?", (now - 7 * 86400,))
    c.execute("DELETE FROM webhook_events WHERE ts < ?", (now - 30 * 86400,))
    c.commit()
    depth = c.execute("SELECT COUNT(*) FROM queue_items "
                      "WHERE status IN ('queued','waiting')").fetchone()[0]
    current = c.execute("SELECT job_name, repo FROM queue_items "
                        "WHERE status='in_progress' ORDER BY started_at "
                        "LIMIT 1").fetchone()
    return {"ok": True, "event": event, "action": action, "repo": repo,
            "queue_depth": depth,
            "current": ({"job": current[0], "repo": current[1]}
                        if current else None)}


def api_keys():
    """Configured API keys: one per line in API_KEY_FILE ('#' comments
    and blank lines ignored). Multiple lines = multiple independently
    revocable keys (e.g. a separate read-only key per person/agent);
    every /api/v1/* endpoint is GET-only, so any key is read-only."""
    keys = []
    for line in read(API_KEY_FILE).splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            keys.append(line)
    return keys


def api_key_ok(headers):
    """Wave 14: API-key auth for /api/v1/*. Fail closed when no key is
    configured, unless RUNNER_API_ALLOW_OPEN=1 (local dev only)."""
    keys = api_keys()
    if not keys:
        return API_ALLOW_OPEN
    got = headers.get("X-API-Key") or ""
    auth = headers.get("Authorization") or ""
    if auth.startswith("Bearer "):
        got = auth[7:]
    if not got:
        return False
    return any(hmac.compare_digest(got, want) for want in keys)


_medians_cache = {"t": 0, "v": None}


def workflow_medians(c):
    if _medians_cache["v"] and time.time() - _medians_cache["t"] < 60:
        return _medians_cache["v"]
    by = {}
    for wf, dur in c.execute(
            "SELECT workflow, duration_min FROM jobs "
            "WHERE result IN ('Succeeded','Failed')"):
        by.setdefault(wf, []).append(dur)
    med = {wf: percentile(v, 50) for wf, v in by.items() if v}
    all_d = [d for v in by.values() for d in v]
    out = (med, (percentile(all_d, 50) if all_d else 5.0))
    _medians_cache.update(t=time.time(), v=out)
    return out


def queue_snapshot(c):
    """Precise queue from webhook state: running + queued with position,
    wait, ETA to start/finish, grouped by PR. ETAs list-schedule across
    the eligible hosts of the latest measured fleet snapshot (persisted
    by github_live reads); with no snapshot yet, one serial slot is
    assumed and eta_basis says so. No eligible online host -> ETA None."""
    now = int(time.time())
    med, fallback = workflow_medians(c)
    rows = [dict(r) for r in c.execute(
        "SELECT * FROM queue_items WHERE status IN "
        "('queued','waiting','in_progress') "
        "ORDER BY CASE status WHEN 'in_progress' THEN 0 ELSE 1 END, queued_at")]
    running = [r for r in rows if r["status"] == "in_progress"]
    queued = [r for r in rows if r["status"] != "in_progress"]
    for r in rows:
        try:
            r["labels"] = json.loads(r["labels"] or "[]")
        except Exception:
            r["labels"] = []
        r["host"] = host_of(r["runner_name"]) if r.get("runner_name") else None
    snap = load_fleet_snapshot(c)
    fleet = (snap or {}).get("fleet") or []
    # Remaining time of what is running now (median minus elapsed),
    # charged to the host actually running it.
    avail = {}
    for g in fleet_hosts(fleet):
        if g["online"]:
            avail[g["host"]] = 0.0
    for r in running:
        m = med.get(r["workflow"], fallback)
        elapsed = (now - r["started_at"]) / 60 if r["started_at"] else 0
        r["elapsed_min"] = round(elapsed, 1)
        r["median_min"] = m
        r["eta_start_min"] = 0.0
        r["eta_finish_min"] = round(max(0.5, m - elapsed), 1)
        if r["host"]:
            avail[r["host"]] = max(avail.get(r["host"], 0.0),
                                   r["eta_finish_min"])
    if fleet:
        for i, r in enumerate(queued):
            r["position"] = i + 1
            r["wait_min"] = round((now - r["queued_at"]) / 60, 1) \
                if r["queued_at"] else None
            r["median_min"] = med.get(r["workflow"], fallback)
            r["eligible_hosts"] = eligible_hosts(fleet, r["repo"],
                                                 r["labels"])
            r["eligible_host_count"] = len(r["eligible_hosts"])
            r["for_fleet"] = bool(r["eligible_hosts"])
        schedule_etas(queued, fleet, lambda r: r["median_min"], avail)
        basis = ("workflow median duration (local history), "
                 "list-scheduled across eligible fleet hosts")
    else:
        ahead = max([r["eta_finish_min"] for r in running], default=0.0)
        for i, r in enumerate(queued):
            m = med.get(r["workflow"], fallback)
            r["position"] = i + 1
            r["wait_min"] = round((now - r["queued_at"]) / 60, 1) \
                if r["queued_at"] else None
            r["median_min"] = m
            r["eligible_hosts"] = None
            r["eligible_host_count"] = None
            r["for_fleet"] = None
            r["eta_start_min"] = round(ahead, 1)
            r["eta_finish_min"] = round(ahead + m, 1)
            ahead += m
        basis = ("workflow median duration (local history), single "
                 "serial slot assumed (no fleet snapshot yet)")
    prs = {}
    for r in rows:
        if r["pr_number"]:
            key = f"{r['repo']}#{r['pr_number']}"
            g = prs.setdefault(key, {"repo": r["repo"],
                                     "pr_number": r["pr_number"],
                                     "branch": r["branch"], "jobs": 0,
                                     "running": 0, "queued": 0,
                                     "eta_finish_min": None})
            g["jobs"] += 1
            g["running" if r["status"] == "in_progress" else "queued"] += 1
            if r.get("eta_finish_min") is not None:
                g["eta_finish_min"] = max(g["eta_finish_min"] or 0,
                                          r["eta_finish_min"])
    last = c.execute("SELECT MAX(ts) FROM webhook_events").fetchone()[0]
    return {"ts": now, "running": running, "queued": queued,
            "queue_depth": len(queued),
            "prs": sorted(prs.values(),
                          key=lambda x: (x["eta_finish_min"] is None,
                                         x["eta_finish_min"] or 0)),
            "last_webhook_age_s": (now - last) if last else None,
            "fleet": (snap or {}).get("summary"),
            "fleet_snapshot_age_s": (now - snap["ts"]) if snap else None,
            "eta_basis": basis}


def reconcile_queue(c, live):
    """Seed/repair webhook queue state from a GitHub-API live read, so
    jobs that started before the webhook existed are not invisible.
    Webhook rows for the same job are kept (they are fresher). Runner
    attribution comes from the job itself: queued jobs have no runner
    yet (never stamped with the local runner), currents carry the
    host that is actually running them."""
    if live.get("source") != "github":
        return 0
    now = int(time.time())
    seen_runs = set()
    items = []
    for cur in live.get("currents") or ([live["current"]]
                                        if live.get("current") else []):
        if cur and cur.get("run_id"):
            items.append((cur, "in_progress"))
    for q in live.get("queued") or []:
        if q.get("run_id"):
            items.append((q, "queued"))
    n = 0
    for it, status in items:
        run_id = str(it["run_id"])
        seen_runs.add(run_id)
        job_name = it.get("job_name") or it.get("name") or ""
        job_id = f"gh-{run_id}" + (f"-{job_name}" if job_name else "")
        if c.execute("SELECT 1 FROM queue_items WHERE job_id=? AND "
                     "status IN ('queued','waiting','in_progress')",
                     (job_id,)).fetchone():
            continue
        if c.execute("SELECT 1 FROM queue_items WHERE run_id=? AND "
                     "status IN ('queued','waiting','in_progress') AND "
                     "job_name=?", (run_id, job_name)).fetchone():
            continue
        wait_s = int((it.get("wait_min") or 0) * 60)
        c.execute(
            "INSERT OR REPLACE INTO queue_items VALUES(?,?,?,?,?,?,?,?,?,"
            "?,?,?,?,?,?,?,?)",
            (job_id, it.get("repo") or "", it.get("workflow") or "",
             job_name, run_id,
             it.get("run_number"), it.get("pr_number"),
             it.get("branch") or "", status, None,
             json.dumps(it.get("job_labels") or []),
             it.get("runner_name") or "" if status == "in_progress" else "",
             now - wait_s, now if status == "in_progress" else None,
             None, now, it.get("html_url") or ""))
        n += 1
    # Stale active rows GitHub no longer shows: close them honestly.
    for job_id, run_id in c.execute(
            "SELECT job_id, run_id FROM queue_items WHERE status IN "
            "('queued','waiting','in_progress') AND updated_at < ?",
            (now - 600,)).fetchall():
        if run_id not in seen_runs:
            c.execute("UPDATE queue_items SET status='completed',"
                      "conclusion='unknown',completed_at=?,updated_at=? "
                      "WHERE job_id=?", (now, now, job_id))
    c.commit()
    return n


# --- Wave 16: precise disk inventory, versions, cleanup plan ----------
# ------------------------------------------------------------- multi-host
# One registry entry per physical server; the local host is always
# included (auto-added when absent). Remote hosts run this same app as
# an agent exposing GET /api/v1/host-metrics (API-key auth); the hub
# polls them in parallel with a short cache and stale-on-error, so a
# dead host never blocks the dashboard. Registry shape (JSON file
# pointed to by RUNNER_HOSTS_FILE, kept out of git):
#   {"hosts": [{"name": "geneva", "label": "Geneva"},
#              {"name": "hetzner", "label": "Hetzner",
#               "metrics_url": "http://178.104.56.128:18080/api/v1/host-metrics",
#               "key_file": "/etc/runner-status/hetzner-api-key",
#               "disk_paths": [{"label": "root", "path": "/"}]}]}
# `name` must match the fleet host derivation (host-<name> label, else
# the prefix before "-runner" in the registration name); `aliases`
# covers any extra fleet name for the same box.
# Active-only: `"active": false` (or `"enabled": false`) removes the
# entry from the registry entirely — never polled, never in the API/UI.
# A remote host whose agent stops answering and which has no online
# registration is pruned after `stale_after_s` (default
# RUNNER_HOST_STALE_AFTER_S=300) and reappears when the agent answers
# again; an unregistered fleet host exists only while a registration
# is online. The local host is always present (it is serving this).
_host_cache = {}          # name -> {t, resources, error}
_host_seen_since = {}     # name -> first sighting with no agent success yet
_agent_metrics_cache = {}  # agent-side metrics() memo (10s)
_host_refreshing = set()
_host_lock = threading.Lock()


def _local_host_name():
    if HOST_NAME:
        return HOST_NAME.strip().lower()
    eff = effective_runner_name()
    if eff:
        return host_of(eff)
    return (os.uname().nodename or "local").lower()


def _norm_disk_paths(raw):
    out, seen = [], set()
    for d in raw or []:
        if isinstance(d, str):
            d = {"label": d, "path": d}
        if not isinstance(d, dict):
            continue
        path = str(d.get("path") or "").strip()
        if not path.startswith("/") or path in seen:
            continue
        seen.add(path)
        out.append({"label": str(d.get("label") or path)[:40],
                    "path": path})
        if len(out) >= 8:
            break
    return out


def _stale_after_s(e):
    try:
        v = float(e.get("stale_after_s"))
    except (TypeError, ValueError):
        v = HOST_STALE_AFTER_S
    return min(max(v, 30.0), 86400.0)


def parse_hosts_registry(raw, local_name=None):
    """Normalize registry JSON (list, or {"hosts": [...]}) into host
    dicts. Invalid/duplicate entries are dropped, never fatal; the
    local host is guaranteed present and first. Entries marked
    `"active": false` / `"enabled": false` are removed from the
    registry (retired servers): not polled, not in any payload."""
    local_name = (local_name or _local_host_name()).lower()
    entries = raw.get("hosts") if isinstance(raw, dict) else raw
    hosts, seen = [], set()
    for e in entries or []:
        if not isinstance(e, dict):
            continue
        name = str(e.get("name") or "").strip().lower()
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]*", name) or name in seen:
            continue
        url = str(e.get("metrics_url") or "").strip() or None
        if url and not url.startswith(("http://", "https://")):
            continue
        seen.add(name)
        is_local = bool(e.get("local")) or name == local_name
        if not is_local and (e.get("active") is False
                             or e.get("enabled") is False):
            continue  # retired: gone from registry/API/UI, not hidden
        hosts.append({
            "name": name,
            "label": str(e.get("label") or name)[:60],
            "metrics_url": None if is_local else url,
            "key_file": str(e.get("key_file") or "") or None,
            "disk_paths": _norm_disk_paths(e.get("disk_paths")),
            "aliases": [str(a).strip().lower() for a in
                        (e.get("aliases") or []) if str(a).strip()],
            "city": str(e.get("city") or "")[:60],
            "provider": str(e.get("provider") or "")[:60],
            "role": str(e.get("role") or "")[:80],
            "flag": str(e.get("flag") or "")[:8],
            "stale_after_s": _stale_after_s(e),
            "local": is_local})
        if len(hosts) >= 16:
            break
    if not any(h["local"] for h in hosts):
        hosts.insert(0, {"name": local_name,
                         "label": HOST_LABEL or local_name,
                         "metrics_url": None, "key_file": None,
                         "disk_paths": [], "aliases": [], "city": "",
                         "provider": "", "role": "", "flag": "",
                         "stale_after_s": HOST_STALE_AFTER_S,
                         "local": True})
    hosts.sort(key=lambda h: not h["local"])  # local first, rest as listed
    return hosts


def load_hosts():
    """(hosts, registry_error). Read on every call: adding a host is a
    config edit, effective on the next poll, no restart/code change."""
    if not HOSTS_FILE:
        return parse_hosts_registry(None), None
    try:
        return parse_hosts_registry(json.loads(read(HOSTS_FILE))), None
    except Exception as e:
        return parse_hosts_registry(None), type(e).__name__


def _disk_usage(path):
    try:
        st = os.statvfs(path)
    except Exception:
        return None
    total = st.f_blocks * st.f_frsize
    used = (st.f_blocks - st.f_bfree) * st.f_frsize
    avail = st.f_bavail * st.f_frsize
    return {"total": total, "used": used, "avail": avail,
            "pct": round(100.0 * used / (used + avail), 1)
                   if (used + avail) else 0.0}


def parse_disk_paths_param(s):
    """Hub->agent disk_paths: "label|/path,label2|/path2" (auth'd)."""
    out = []
    for part in (s or "").split(","):
        label, sep, path = part.partition("|")
        if sep:
            out.append({"label": label, "path": path})
    return _norm_disk_paths(out)


def host_metrics(c, disk_paths=None, m=None):
    """Compact resource shape, identical for local and remote hosts.
    This is what an agent serves at /api/v1/host-metrics and what the
    hub embeds per host in /api/v1/hosts + the dashboard payload."""
    if m is None:
        # Agent path: memoize metrics() 10s so a hub poll never pays
        # a cold sample twice; hub cache (15s) bounds staleness.
        hit = _agent_metrics_cache.get("m")
        if hit and time.time() - _agent_metrics_cache["t"] < 10:
            m = hit
        else:
            m = metrics(c)
            _agent_metrics_cache.update(t=time.time(), m=m)
    if disk_paths is None:
        cfg, _err = load_hosts()
        disk_paths = next((h["disk_paths"] for h in cfg if h["local"]), [])
    disks = [{"label": "/", "path": "/", "total": m["disk_total"],
              "used": m["disk_used"], "avail": m["disk_avail"],
              "pct": m["disk_pct"]}]
    for d in _norm_disk_paths(disk_paths):
        if d["path"] == "/":
            disks[0]["label"] = d["label"]
            continue
        u = _disk_usage(d["path"])
        if u:
            disks.append({"label": d["label"], "path": d["path"], **u})
    ram_pct = round(100.0 * m["ram_used"] / m["ram_total"], 1) \
        if m.get("ram_total") else None
    swap_pct = round(100.0 * m["swap_used"] / m["swap_total"], 1) \
        if m.get("swap_total") else None
    resources = {
        "hostname": m.get("hostname"), "ts": m.get("ts"),
        "app_version": m.get("app_version") or APP_VERSION,
        "runner_name": m.get("runner_name"),
        "uptime_s": m.get("uptime_s"),
        "cpu_pct": m.get("cpu_pct"), "cpu_cores": m.get("cpu_cores"),
        "cpu_per_core": m.get("cpu_per_core") or [],
        "cpu_steal_pct": m.get("cpu_steal_pct"),
        "cpu_iowait_pct": m.get("cpu_iowait_pct"),
        "load": m.get("load"),
        "ram_total": m.get("ram_total"), "ram_used": m.get("ram_used"),
        "ram_available": m.get("ram_available"), "ram_pct": ram_pct,
        "swap_total": m.get("swap_total"), "swap_used": m.get("swap_used"),
        "swap_pct": swap_pct,
        "disk_total": m.get("disk_total"), "disk_used": m.get("disk_used"),
        "disk_avail": m.get("disk_avail"), "disk_pct": m.get("disk_pct"),
        "disks": disks,
        "rx_rate": m.get("rx_rate"), "tx_rate": m.get("tx_rate"),
        "rx_total": m.get("rx_total"), "tx_total": m.get("tx_total")}
    return {"host": _local_host_name(),
            "label": HOST_LABEL or _local_host_name(),
            "ts": int(time.time()), "resources": resources}


def _first_key(path):
    for line in read(path or "").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            return line
    return ""


def fetch_remote_host(host):
    """One agent poll. Raises on any failure; the error surfaced to
    callers is a bare class/code, never the URL or key."""
    url = host["metrics_url"]
    if host.get("disk_paths"):
        from urllib.parse import quote
        spec = ",".join(f"{d['label']}|{d['path']}"
                        for d in host["disk_paths"])
        url += ("&" if "?" in url else "?") + "disk_paths=" + quote(spec)
    headers = {"Accept": "application/json"}
    key = _first_key(host.get("key_file") or API_KEY_FILE)
    if key:
        headers["X-API-Key"] = key
    req = urllib.request.Request(url, headers=headers)
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=HOST_TIMEOUT_S) as r:
        data = json.loads(r.read(262144))
    res = data.get("resources") if isinstance(data, dict) else None
    if not isinstance(res, dict) or res.get("cpu_pct") is None:
        raise ValueError("bad_shape")
    return res


_host_fetch = fetch_remote_host  # seam for tests / benchmark fakes


def refresh_remote_hosts(hosts, block=True):
    """Poll stale/missing remote hosts in parallel (timeout each).
    block=False serves whatever is cached (possibly stale/none) and
    refreshes in the background — the dashboard never waits on a
    remote host. Failures
    keep the last good resources (stale-on-error)."""
    now = time.time()
    todo = [h for h in hosts if h.get("metrics_url") and
            now - _host_cache.get(h["name"], {}).get("t", 0) >= HOST_CACHE_S]
    if not todo:
        return
    def one(h):
        try:
            res = _host_fetch(h)
            with _host_lock:
                _host_cache[h["name"]] = {"t": time.time(),
                                          "resources": res, "error": None}
                _host_seen_since.pop(h["name"], None)  # agent live again
        except Exception as e:
            code = getattr(e, "code", None)
            err = f"http_{code}" if code else type(e).__name__
            with _host_lock:
                prev = _host_cache.get(h["name"], {})
                _host_cache[h["name"]] = {
                    "t": prev.get("t", 0),
                    "resources": prev.get("resources"), "error": err,
                    "error_t": time.time()}
        finally:
            with _host_lock:
                _host_refreshing.discard(h["name"])
    with _host_lock:
        todo = [h for h in todo if h["name"] not in _host_refreshing]
        _host_refreshing.update(h["name"] for h in todo)
    if not todo:
        return
    if not block:
        for h in todo:
            threading.Thread(target=one, args=(h,), daemon=True).start()
        return
    ths = [threading.Thread(target=one, args=(h,), daemon=True)
           for h in todo]
    [t.start() for t in ths]
    [t.join(HOST_TIMEOUT_S + 1) for t in ths]


def _iso_ts(s):
    try:
        return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=timezone.utc).timestamp()
    except Exception:
        return None


def _compact_job(it, med, fallback, now):
    started = it.get("started_at")
    if isinstance(started, (int, float)):
        start_ts = started
    else:
        start_ts = _iso_ts(it.get("job_started_at") or started or "")
    elapsed = it.get("elapsed_min")
    if elapsed is None and start_ts:
        elapsed = round(max(0.0, (now - start_ts) / 60), 1)
    eta = it.get("eta_finish_min")
    if eta is None and elapsed is not None:
        eta = round(max(0.5, med.get(it.get("workflow"), fallback)
                        - elapsed), 1)
    steps = it.get("steps")
    progress = None
    if steps and steps.get("total"):
        progress = round(100.0 * steps.get("done", 0) / steps["total"], 1)
    return {"repo": it.get("repo") or it.get("repository"),
            "pr_number": it.get("pr_number"),
            "pr_title": it.get("title") or it.get("pr_title"),
            "workflow": it.get("workflow"),
            "job_name": it.get("job_name") or it.get("name"),
            "branch": it.get("branch"), "run_id": it.get("run_id"),
            "run_number": it.get("run_number"),
            "html_url": it.get("html_url"),
            "runner_name": it.get("runner_name"),
            "host": it.get("host") or (host_of(it["runner_name"])
                                       if it.get("runner_name") else None),
            "elapsed_min": elapsed, "eta_finish_min": eta,
            "median_min": it.get("median_min") or
            med.get(it.get("workflow"), fallback),
            "labels": it.get("labels") or [],
            "queued_at": it.get("queued_at"),
            "started_at": start_ts,
            "steps": steps, "progress_pct": progress}


_host_sample_last = {}

def record_host_samples(c, hosts, now):
    """Persist per-host resource samples (throttled 60s/host) so the
    correlation chart uses real history, never mock data."""
    try:
        c.execute("CREATE TABLE IF NOT EXISTS host_samples("
                  "ts INTEGER, host TEXT, cpu REAL, ram REAL, "
                  "load1 REAL, queue INTEGER)")
        for h in hosts:
            r = h.get("resources")
            if not r or now - _host_sample_last.get(h["name"], 0) < 60:
                continue
            _host_sample_last[h["name"]] = now
            c.execute("INSERT INTO host_samples VALUES(?,?,?,?,?,?)",
                      (int(now), h["name"], r.get("cpu_pct"),
                       r.get("ram_pct"),
                       (r.get("load") or [None])[0],
                       len(h.get("queue_eligible") or [])))
        c.execute("DELETE FROM host_samples WHERE ts < ?",
                  (int(now) - 7 * 86400,))
        c.commit()
    except Exception:
        pass

def host_series(c, now, span_s=6 * 3600):
    """Downsampled per-host series (5-min buckets) for correlation."""
    out = {}
    try:
        rows = c.execute(
            "SELECT ts,host,cpu,ram,load1,queue FROM host_samples "
            "WHERE ts>? ORDER BY ts", (int(now) - span_s,)).fetchall()
    except Exception:
        return out
    for ts, host, cpu, ram, load1, queue in rows:
        b = int(ts) // 300 * 300
        pts = out.setdefault(host, {})
        p = pts.setdefault(b, {"ts": b, "cpu": [], "ram": [],
                               "load": [], "queue": []})
        for k, v in (("cpu", cpu), ("ram", ram), ("load", load1),
                     ("queue", queue)):
            if v is not None:
                p[k].append(v)
    for host, pts in out.items():
        out[host] = [{"ts": p["ts"],
                      **{k: round(sum(p[k]) / len(p[k]), 1)
                         if p[k] else None
                         for k in ("cpu", "ram", "load", "queue")}}
                     for _b, p in sorted(pts.items())]
    return out


def _retired_host_names():
    """Names+aliases of `"active": false` registry entries. Retired
    hosts are removed, so even a still-online registration under a
    retired name/alias must not resurrect the host as 'unregistered'."""
    if not HOSTS_FILE:
        return set()
    try:
        raw = json.loads(read(HOSTS_FILE))
    except Exception:
        return set()
    entries = raw.get("hosts") if isinstance(raw, dict) else raw
    out = set()
    for e in entries or []:
        if isinstance(e, dict) and (e.get("active") is False
                                    or e.get("enabled") is False):
            name = str(e.get("name") or "").strip().lower()
            if name:
                out.add(name)
            out.update(str(a).strip().lower()
                       for a in (e.get("aliases") or []) if str(a).strip())
    return out


def _prune_host_state(c, name):
    """Remove a gone host from every data source: poll cache, sample
    history. `_host_seen_since` is kept as a tombstone so a dead host
    does not flap back in on the next poll; it is cleared when the
    agent answers again or the entry leaves the config."""
    with _host_lock:
        _host_cache.pop(name, None)
    _host_sample_last.pop(name, None)
    try:
        c.execute("DELETE FROM host_samples WHERE host=?", (name,))
        c.commit()
    except Exception:
        pass


def hosts_payload(c, live=None, snap=None, local_metrics=None,
                  block_remote=False):
    """Hub aggregation, ACTIVE hosts only, in identical form —
    resources, registrations with their current job, queue that can
    land there. A host is present exactly while it is live: the local
    host, a registry host whose agent answered within `stale_after_s`
    (or which has an online registration), or an unregistered fleet
    host with an online registration. Gone hosts are pruned from the
    payload, cache and sample history — not hidden in the UI. Live
    GitHub data when given, else the persisted fleet snapshot +
    webhook queue. No metrics_url/key_file ever leaves."""
    now = time.time()
    cfg, reg_err = load_hosts()
    refresh_remote_hosts(cfg, block=block_remote)
    retired = _retired_host_names()
    cfg_names = {h["name"] for h in cfg}
    # Entries removed from the config (or retired) leave no state.
    for name in list(_host_cache) + list(_host_seen_since):
        if name not in cfg_names:
            _prune_host_state(c, name)
            _host_seen_since.pop(name, None)
    for name in retired - cfg_names:
        _prune_host_state(c, name)
    if live is not None:
        fleet = live.get("fleet") or []
        currents = live.get("currents") or \
            ([live["current"]] if live.get("current") else [])
        queued_raw = live.get("queued") or []
    else:
        snap = snap if snap is not None else queue_snapshot(c)
        fleet_snap = load_fleet_snapshot(c)
        fleet = (fleet_snap or {}).get("fleet") or []
        currents = snap.get("running") or []
        queued_raw = snap.get("queued") or []
    try:
        med, fallback = workflow_medians(c)
    except Exception:
        med, fallback = {}, 5.0
    canon = {}
    for h in cfg:
        canon[h["name"]] = h["name"]
        for a in h["aliases"]:
            canon[a] = h["name"]
    def canonical(name):
        return canon.get(str(name or "").lower(), str(name or "").lower())
    jobs_by_runner, jobs_by_host = {}, {}
    for cur in currents:
        if not cur:
            continue
        job = _compact_job(cur, med, fallback, now)
        job["host"] = canonical(job["host"]) if job["host"] else None
        if job["runner_name"]:
            jobs_by_runner.setdefault(job["runner_name"], job)
        if job["host"]:
            jobs_by_host.setdefault(job["host"], []).append(job)
    queue = []
    for q in queued_raw:
        item = _compact_job(q, med, fallback, now)
        item.update({
            "wait_min": q.get("wait_min"),
            "position": q.get("position"),
            "eta_start_min": q.get("eta_start_min"),
            "eligible_hosts": [canonical(h) for h in
                               (q.get("eligible_hosts") or [])]
                              if q.get("eligible_hosts") is not None
                              else None})
        queue.append(item)
    regs_by_host = {}
    for r in active_fleet(fleet):  # offline registrations pruned
        hname = canonical(_reg_host(r))
        if hname not in retired:
            regs_by_host.setdefault(hname, []).append(r)
    names = [h["name"] for h in cfg]
    for hname in sorted(regs_by_host):
        # Unregistered fleet host: present only while a registration
        # is online (guaranteed by active_fleet); a dead server whose
        # registrations GitHub still lists never appears.
        if hname and hname not in names:
            cfg.append({"name": hname, "label": hname,
                        "metrics_url": None, "key_file": None,
                        "disk_paths": [], "aliases": [], "local": False,
                        "stale_after_s": HOST_STALE_AFTER_S,
                        "unregistered": True})
            names.append(hname)
    hosts, pruned = [], 0
    for h in cfg:
        regs = []
        online = busy = idle = 0
        for r in sorted(regs_by_host.get(h["name"], []),
                        key=lambda x: x.get("name") or ""):
            is_busy = bool(r.get("busy"))
            online += 1; busy += is_busy; idle += not is_busy
            regs.append({
                "name": r.get("name"), "repo": r.get("repo"),
                "status": r.get("status"), "busy": bool(r.get("busy")),
                "labels": r.get("labels") or [],
                "state": "busy" if is_busy else "idle",
                "current_job": jobs_by_runner.get(r.get("name"))})
        # A current job whose registration is not in the fleet read
        # still shows under its host (who is working on what).
        known = {r["name"] for r in regs}
        orphan_jobs = [j for j in jobs_by_host.get(h["name"], [])
                       if j["runner_name"] not in known]
        if h["local"]:
            res = host_metrics(c, h["disk_paths"],
                               m=local_metrics)["resources"]
            agent = {"online": True, "stale": False, "age_s": 0,
                     "error": None}
        elif h.get("metrics_url"):
            cached = _host_cache.get(h["name"], {})
            res = cached.get("resources")
            age = int(now - cached["t"]) if cached.get("t") else None
            agent = {"online": bool(res) and not cached.get("error"),
                     "stale": bool(res) and (age is None or
                                             age >= HOST_CACHE_S or
                                             bool(cached.get("error"))),
                     "age_s": age, "error": cached.get("error")}
        else:
            res, agent = None, {"online": bool(online), "stale": False,
                                "age_s": None, "error": "no_agent"}
        # Active-only gate. Live = local, an online registration, or
        # an agent success within stale_after_s. A never-yet-seen
        # registry host gets the same window from first sighting
        # (hub restart / just-added entry) to prove itself, then it
        # is pruned until its agent actually answers.
        if not h["local"] and not online:
            stale_after = h.get("stale_after_s") or HOST_STALE_AFTER_S
            cached_t = _host_cache.get(h["name"], {}).get("t") or 0
            if cached_t and now - cached_t <= stale_after:
                _host_seen_since.pop(h["name"], None)
            elif h.get("metrics_url") and not cached_t and \
                    now - _host_seen_since.setdefault(h["name"], now) \
                    <= stale_after:
                pass  # grace: first poll may still be in flight
            else:
                # Tombstone from last success (or first sighting) so
                # the next poll does not restart the grace window.
                _host_seen_since.setdefault(
                    h["name"], cached_t or now)
                _prune_host_state(c, h["name"])
                pruned += 1
                continue
        hosts.append({
            "name": h["name"], "label": h["label"], "local": h["local"],
            "city": h.get("city", ""), "provider": h.get("provider", ""),
            "role": h.get("role", ""), "flag": h.get("flag", ""),
            "unregistered": bool(h.get("unregistered")),
            "online": agent["online"] or bool(online),
            "agent_online": agent["online"], "stale": agent["stale"],
            "age_s": agent["age_s"], "error": agent["error"],
            "resources": res,
            "registrations": regs,
            "registrations_online": online,
            "registrations_busy": busy, "registrations_idle": idle,
            "state": "busy" if busy else "idle" if online else
                     "online" if agent["online"] else "offline",
            "current_jobs": [r["current_job"] for r in regs
                             if r["current_job"]] + orphan_jobs,
            "queue_eligible": [q for q in queue
                               if q["eligible_hosts"] and
                               h["name"] in q["eligible_hosts"]]})
    kept = {h["name"] for h in hosts}
    for q in queue:  # eligibility only ever names active hosts
        if q["eligible_hosts"] is not None:
            q["eligible_hosts"] = [n for n in q["eligible_hosts"]
                                   if n in kept]
    summary = {"hosts": len(hosts),
               "online_hosts": sum(1 for h in hosts if h["online"]),
               "busy_hosts": sum(1 for h in hosts
                                 if h["registrations_busy"]),
               "idle_hosts": sum(1 for h in hosts if h["online"]
                                 and not h["registrations_busy"]),
               "registrations": sum(len(h["registrations"])
                                    for h in hosts),
               "pruned_hosts": pruned,
               "queue_depth": len(queue)}
    record_host_samples(c, hosts, now)
    series = {n: pts for n, pts in host_series(c, now).items()
              if n in kept}
    payload = {"ts": int(now), "hosts": hosts, "queue": queue,
            "series": series,
            "summary": summary, "registry_error": reg_err,
            "cache_ttl_s": HOST_CACHE_S}
    payload["aggregate"] = fleet_aggregate(payload)
    return payload



def fleet_aggregate(payload):
    """Fleet-wide totals across ACTIVE hosts only (payload already
    prunes unavailable hosts). Capacity scales with hosts: N active
    hosts = N*24 capacity-hours per day. Percentages are weighted by
    the resource they describe (cores for CPU, bytes for RAM/disk),
    never a plain average of per-host percentages."""
    hosts = [h for h in (payload.get("hosts") or []) if h.get("online")]
    def res(h): return h.get("resources") or {}
    def total(key):
        vals = [res(h).get(key) for h in hosts]
        vals = [v for v in vals if isinstance(v, (int, float))]
        return sum(vals) if vals else None
    cores = total("cpu_cores") or 0
    cpu_w = sum((res(h).get("cpu_pct") or 0) * (res(h).get("cpu_cores") or 0)
                for h in hosts if res(h).get("cpu_pct") is not None)
    ram_t, ram_u = total("ram_total"), total("ram_used")
    sw_t, sw_u = total("swap_total"), total("swap_used")
    dk_t, dk_u, dk_a = (total("disk_total"), total("disk_used"),
                        total("disk_avail"))
    loads = [res(h).get("load") for h in hosts]
    load1 = [x[0] for x in loads if x and x[0] is not None]
    busy = sum(1 for h in hosts if h.get("registrations_busy"))
    idle_regs = sum(h.get("registrations_idle") or 0 for h in hosts)
    busy_regs = sum(h.get("registrations_busy") or 0 for h in hosts)
    queue = payload.get("queue") or []
    return {
        "active_hosts": len(hosts),
        "capacity_hours_24h": len(hosts) * 24,
        "capacity_core_hours_24h": cores * 24,
        "busy_hosts": busy, "idle_hosts": len(hosts) - busy,
        "registrations": sum(h.get("registrations_online") or 0
                             for h in hosts),
        "busy_registrations": busy_regs,
        "idle_registrations": idle_regs,
        "cpu_cores_total": cores or None,
        "cpu_pct_weighted": round(cpu_w / cores, 1) if cores else None,
        "load1_total": round(sum(load1), 2) if load1 else None,
        "load_per_core": round(sum(load1) / cores, 2)
                         if load1 and cores else None,
        "ram_total": ram_t, "ram_used": ram_u,
        "ram_pct_weighted": round(100 * ram_u / ram_t, 1)
                            if ram_t and ram_u is not None else None,
        "swap_total": sw_t, "swap_used": sw_u,
        "swap_pct_weighted": round(100 * sw_u / sw_t, 1)
                             if sw_t and sw_u is not None else None,
        "disk_total": dk_t, "disk_used": dk_u, "disk_avail": dk_a,
        "disk_pct_weighted": round(100 * dk_u / dk_t, 1)
                             if dk_t and dk_u is not None else None,
        "rx_rate_total": total("rx_rate"), "tx_rate_total": total("tx_rate"),
        "queue_depth": len(queue),
        "queue_per_idle_registration": round(len(queue) / idle_regs, 2)
                                       if idle_regs else None,
        "drain_slots": idle_regs,
        "host_names": [h["name"] for h in hosts],
        "basis": "active hosts only; unavailable hosts excluded; "
                 "capacity_hours_24h = active_hosts * 24",
    }


def fleet_payload(c, snap=None, host=None):
    payload = hosts_payload(c, snap=snap,
                            local_metrics=cached_local_metrics(c))
    out = {"ts": payload["ts"], "aggregate": fleet_aggregate(payload),
           "hosts": payload["hosts"], "queue": payload["queue"],
           "summary": payload["summary"]}
    if host:
        out["hosts"] = [h for h in out["hosts"] if h["name"] == host]
        out["host_found"] = bool(out["hosts"])
    return out


def cached_local_metrics(c):
    """metrics() via the 30s kv cache /api/v1/status already used, so
    /api/v1/hosts does not recompute local resources every poll."""
    row = c.execute("SELECT v FROM kv WHERE k='v1_metrics'").fetchone()
    cached = json.loads(row[0]) if row else None
    if cached and time.time() - cached["ts"] < 30:
        return cached["m"]
    m = metrics(c)
    c.execute("INSERT OR REPLACE INTO kv VALUES('v1_metrics',?)",
              (json.dumps({"ts": time.time(), "m": m}),))
    c.commit()
    return m


def hosts_summary(payload):
    """Compact per-host line for /api/v1/status (cheap: cache only)."""
    out = []
    for h in payload.get("hosts") or []:
        r = h.get("resources") or {}
        out.append({"name": h["name"], "label": h["label"],
                    "local": h["local"], "online": h["online"],
                    "stale": h["stale"], "age_s": h["age_s"],
                    "state": h["state"], "cpu_pct": r.get("cpu_pct"),
                    "ram_pct": r.get("ram_pct"),
                    "disk_pct": r.get("disk_pct"),
                    "registrations_online": h["registrations_online"],
                    "registrations_busy": h["registrations_busy"],
                    "registrations_idle": h["registrations_idle"],
                    "current_jobs": [
                        {"repo": j.get("repo"),
                         "pr_number": j.get("pr_number"),
                         "workflow": j.get("workflow"),
                         "job_name": j.get("job_name"),
                         "elapsed_min": j.get("elapsed_min"),
                         "eta_finish_min": j.get("eta_finish_min")}
                        for j in h["current_jobs"]]})
    return out



CACHE_CATALOG = [
    # (path, label, kind, needed_for)
    ("{home}/.cache/trivy", "Trivy DB cache", "cache",
     "Security scans; re-downloads on next scan"),
    ("{home}/.cache", "Runner .cache (all)", "cache",
     "Per-repo build caches; see children"),
    ("{home}/.cargo", "Cargo registry/git", "cache",
     "Rust builds; re-downloads crates"),
    ("{home}/.rustup", "Rust toolchains", "toolchain",
     "Keep: reinstall is slow and breaks pinned builds"),
    ("{home}/.npm", "npm cache", "cache", "Node builds"),
    ("{home}/actions-runner/_work", "Runner _work", "work",
     "Checkouts + tool cache of current repo"),
    ("{home}/actions-runner-light/_work", "Light runner _work", "work",
     "Checkouts of light lane"),
    ("/var/lib/docker", "Docker data", "docker",
     "Images/volumes; prune dangling only, never volumes blindly"),
    ("/var/cache/apt", "APT cache", "cache", "Re-downloadable .deb files"),
    ("/var/log/journal", "systemd journal", "logs", "Vacuum to 50M is safe"),
    (os.environ.get("RUNNER_CI_CACHE_DIR", "/var/cache/runner-ci"),
     "CI cache dir", "cache", "Shared CI cache"),
]


def classify_cache(label, kind):
    """Cleanup class: safe_now / on_repo_switch / keep."""
    if kind == "toolchain":
        return "keep"
    if label in ("Trivy DB cache", "APT cache", "systemd journal"):
        return "safe_now"
    if kind in ("cache", "work", "docker", "logs"):
        return "on_repo_switch"
    return "keep"


def disk_inventory(c, force=False):
    """Precise, cached (5 min) inventory of what eats the runner disk,
    with the technical reason each item exists."""
    now = time.time()
    row = c.execute("SELECT v FROM kv WHERE k='disk_inventory'").fetchone()
    cached = json.loads(row[0]) if row else None
    if cached and not force and now - cached["ts"] < 300:
        return cached
    if not _disk_cache.get("inv_scanning"):  # async; force bypasses TTL
        # Scan in background; never block an API/MCP call on du.
        if not _disk_cache.get("inv_refreshing"):
            _disk_cache["inv_refreshing"] = True
            def _scan():
                try:
                    cc = db()
                    _disk_cache["inv_scanning"] = True
                    disk_inventory(cc, force=True)
                    _disk_cache["inv_scanning"] = False
                    cc.close()
                except Exception:
                    pass
                _disk_cache["inv_refreshing"] = False
            threading.Thread(target=_scan, daemon=True).start()
        usage = shutil.disk_usage("/")
        base = cached or {"ts": int(now), "items": [], "top_reason": ""}
        return {**base, "disk_total": usage.total,
                "disk_used": usage.used, "disk_free": usage.free,
                "disk_pct": round(100 * usage.used / usage.total, 1),
                "scanning": True}
    usage = shutil.disk_usage("/")
    items = []
    for tmpl, label, kind, needed in CACHE_CATALOG:
        path = tmpl.format(home=RUNNER_HOME)
        exists = os.path.exists(path)
        size, _n, truncated = dir_size(path, 60000) if exists else (0, 0, False)
        # Children of .cache are the per-repo story; expand them.
        children = []
        if label.startswith("Runner .cache") and exists:
            try:
                for e in sorted(os.scandir(path), key=lambda x: x.name):
                    if e.is_dir(follow_symlinks=False):
                        cs, _cn, ct = dir_size(e.path)
                        children.append({"name": e.name, "path": e.path,
                                         "bytes": cs, "truncated": ct})
            except OSError:
                pass
            children.sort(key=lambda x: -x["bytes"])
        items.append({"label": label, "path": path, "kind": kind,
                      "bytes": size, "truncated": truncated,
                      "exists": exists,
                      "readable": os.access(path, os.R_OK | os.X_OK),
                      "needed_for": needed,
                      "cleanup": classify_cache(label, kind),
                      "children": children})
    items.sort(key=lambda x: -x["bytes"])
    out = {"ts": int(now), "disk_total": usage.total,
           "disk_used": usage.used, "disk_free": usage.free,
           "disk_pct": round(100 * usage.used / usage.total, 1),
           "items": items,
           "top_reason": (f"{items[0]['label']} is the largest consumer "
                          f"({items[0]['bytes'] / 1e9:.2f} GB): "
                          f"{items[0]['needed_for']}") if items else ""}
    c.execute("INSERT OR REPLACE INTO kv VALUES('disk_inventory',?)",
              (json.dumps(out),))
    c.commit()
    return out


def cleanup_plan_from(inv, busy):
    """What can be reclaimed now vs on repo switch. Plan only — the
    destructive step stays an explicit operator/script action."""
    now_items, switch_items, keep_items = [], [], []
    for it in inv["items"]:
        if it["label"].startswith("Runner .cache"):
            continue  # children counted via their own entries below
        bucket = {"safe_now": now_items, "on_repo_switch": switch_items,
                  "keep": keep_items}[it["cleanup"]]
        bucket.append({"label": it["label"], "path": it["path"],
                       "bytes": it["bytes"], "reason": it["needed_for"]})
    return {
        "busy": busy,
        "disk_free": inv["disk_free"], "disk_pct": inv["disk_pct"],
        "reclaimable_now_bytes": sum(x["bytes"] for x in now_items),
        "reclaimable_on_switch_bytes": sum(x["bytes"] for x in switch_items),
        "safe_now": now_items, "on_repo_switch": switch_items,
        "keep": keep_items,
        "policy": ("On repo switch: clean previous repo caches "
                   "(cargo target, npm, trivy, _work checkouts, docker "
                   "dangling images); keep toolchains. Never clean "
                   "caches of a repo with queued/running jobs. "
                   "No daily prune timers (owner rule)."),
        "execute": "scripts/runner-repo-switch-clean.sh <prev-repo> "
                   "(dry-run by default, --yes to apply)"}


def versions_info(c):
    """Exact installed versions (cached 1h), authorized via API key."""
    now = time.time()
    row = c.execute("SELECT v FROM kv WHERE k='versions'").fetchone()
    if row:
        cached = json.loads(row[0])
        if now - cached["ts"] < 3600:
            return cached
    tools = {}
    for name, args in (("python3", ["--version"]), ("git", ["--version"]),
                       ("docker", ["--version"]), ("node", ["--version"]),
                       ("npm", ["--version"]), ("rustc", ["--version"]),
                       ("cargo", ["--version"]), ("go", ["version"])):
        exe = shutil.which(name)
        if not exe:
            tools[name] = None
            continue
        try:
            r = subprocess.run([exe] + args, capture_output=True,
                               text=True, timeout=3)
            tools[name] = (r.stdout or r.stderr).strip().splitlines()[0]
        except Exception:
            tools[name] = None
    runner_ver, agent = runner_identity()
    os_name = ""
    try:
        for line in open("/etc/os-release"):
            if line.startswith("PRETTY_NAME="):
                os_name = line.split("=", 1)[1].strip().strip('"')
    except OSError:
        pass
    out = {"ts": int(now), "app": APP_VERSION, "runner": runner_ver,
           "runner_agent": agent, "os": os_name,
           "kernel": os.uname().release, "tools": tools}
    c.execute("INSERT OR REPLACE INTO kv VALUES('versions',?)",
              (json.dumps(out),))
    c.commit()
    return out


def analysis(c):
    """Precise analytic summary for agents, computed from local DB only
    (no GitHub calls), cached 30s. Every number states its basis."""
    now = time.time()
    row = c.execute("SELECT v FROM kv WHERE k='analysis'").fetchone()
    if row:
        cached = json.loads(row[0])
        if now - cached["ts"] < 30:
            return cached
    snap = queue_snapshot(c)
    out = {"ts": int(now), "basis": "local DB + webhook state, no GitHub poll",
           "queue": {"running": len(snap["running"]),
                     "depth": snap["queue_depth"],
                     "prs_in_flight": len(snap["prs"]),
                     "last_webhook_age_s": snap["last_webhook_age_s"]}}
    for label, secs in (("24h", 86400), ("7d", 7 * 86400)):
        rows = c.execute(
            "SELECT result, duration_min FROM jobs WHERE start > ?",
            (now - secs,)).fetchall()
        decided = [d for r, d in rows if r in ("Succeeded", "Failed")]
        failed = sum(1 for r, _ in rows if r == "Failed")
        out[label] = {
            "jobs": len(rows), "decided": len(decided), "failed": failed,
            "success_pct": (round(100 * (len(decided) - failed)
                                  / len(decided), 1) if decided else None),
            "median_min": percentile(decided, 50) if decided else None,
            "p95_min": percentile(decided, 95) if decided else None,
            "throughput_per_hour": round(len(rows) / (secs / 3600), 2)}
    # Per-workflow precision: n, median, p95, success (30d)
    by = {}
    for wf, result, dur in c.execute(
            "SELECT workflow, result, duration_min FROM jobs "
            "WHERE start > ? AND result IN ('Succeeded','Failed')",
            (now - 30 * 86400,)):
        by.setdefault(wf, []).append((result, dur))
    out["workflows_30d"] = sorted(
        ({"workflow": wf, "n": len(v),
          "success_pct": round(100 * sum(1 for r, _ in v
                                         if r == "Succeeded") / len(v), 1),
          "median_min": percentile([d for _, d in v], 50),
          "p95_min": percentile([d for _, d in v], 95)}
         for wf, v in by.items() if len(v) >= 3),
        key=lambda x: -x["n"])[:10]
    # Bottleneck step (observed completed steps)
    steps = c.execute(
        "SELECT step_name, COUNT(*), AVG(duration_s), MAX(duration_s) FROM steps "
        "WHERE duration_s > 0 GROUP BY step_name HAVING COUNT(*) >= 3 "
        "ORDER BY AVG(duration_s) DESC LIMIT 5").fetchall()
    out["slowest_steps"] = [{"step": a, "n": n, "avg_s": round(avg),
                             "max_s": mx} for a, n, avg, mx in steps]
    # Failure categories 7d
    cats = {}
    for (hint,) in c.execute(
            "SELECT error_hint FROM jobs WHERE result='Failed' "
            "AND start > ?", (now - 7 * 86400,)):
        cats[classify_failure("Failed", hint or "")] = \
            cats.get(classify_failure("Failed", hint or ""), 0) + 1
    out["failure_categories_7d"] = cats
    # Disk + forecast from samples trend
    inv = disk_inventory(c)
    out["disk"] = {"pct": inv["disk_pct"], "free": inv["disk_free"],
                   "top_reason": inv["top_reason"]}
    pts = c.execute("SELECT ts, disk_used FROM samples WHERE ts > ? "
                    "AND disk_used > 0 ORDER BY ts",
                    (now - 86400,)).fetchall()
    if len(pts) >= 2 and pts[-1][0] > pts[0][0]:
        rate = (pts[-1][1] - pts[0][1]) / (pts[-1][0] - pts[0][0])
        out["disk"]["growth_bytes_per_day"] = int(rate * 86400)
        out["disk"]["days_to_full"] = (round(inv["disk_free"] / (rate * 86400), 1)
                                      if rate > 0 else None)
    # Verdict lines agents can act on without re-deriving
    verdict = []
    if snap["queue_depth"] > 0:
        verdict.append(f"queue depth {snap['queue_depth']}: queue work, "
                       "do not wait for idle")
    if inv["disk_pct"] >= 85:
        verdict.append(f"disk {inv['disk_pct']}%: check runner_disk / "
                       "cleanup plan before big builds")
    if out["24h"]["success_pct"] is not None and out["24h"]["success_pct"] < 80:
        verdict.append(f"24h success {out['24h']['success_pct']}%: "
                       "investigate failure categories")
    out["verdict"] = verdict or ["healthy: queue empty, disk and success OK"]
    c.execute("INSERT OR REPLACE INTO kv VALUES('analysis',?)",
              (json.dumps(out),))
    c.commit()
    return out


def backfill_steps(c, limit=3):
    """Wave 5: fill step history for recent completed runs from the
    GitHub jobs API, bounded per call so a page load never storms it.
    Returns how many runs were backfilled."""
    token = read(TOKEN_FILE).strip()
    if not token:
        return 0
    if not c.execute("SELECT 1 FROM kv WHERE k='recon_v2'").fetchone():
        c.execute("DELETE FROM recon")
        c.execute("INSERT OR REPLACE INTO kv VALUES('recon_v2','1')")
        c.commit()
    rows = c.execute(
        "SELECT run_id, repository, workflow, SUM(duration_min) FROM jobs "
        "WHERE result IN ('Succeeded','Failed') AND run_id != '' "
        "AND run_id NOT IN (SELECT DISTINCT run_id FROM steps) "
        "GROUP BY run_id ORDER BY MAX(start) DESC LIMIT ?", (limit,)).fetchall()
    done = 0
    for run_id, repo, workflow, local_min in rows:
        if not repo or "/" not in repo:
            continue
        try:
            res = _gh(f"/repos/{repo}/actions/runs/{run_id}/jobs", token)
        except Exception:
            continue
        gh_total_s = sum(_step_seconds(j) or 0 for j in res.get("jobs", []))
        if gh_total_s and local_min:
            gh_min = round(gh_total_s / 60, 2)
            c.execute("INSERT OR REPLACE INTO recon VALUES(?,?,?,?,?,?)",
                      (str(run_id), "(run total)", gh_min,
                       round(local_min, 2), recon_diff(gh_min, local_min),
                       int(time.time())))
        for job in res.get("jobs", []):
            for st in job.get("steps", []):
                dur = _step_seconds(st)
                if dur is None:
                    continue
                c.execute("INSERT OR REPLACE INTO steps VALUES(?,?,?,?,?,?,?)",
                          (str(run_id), job.get("name") or "", st.get("name") or "",
                           workflow or "", dur, st.get("conclusion"),
                           int(time.time())))
        done += 1
    if done:
        c.commit()
    return done


def sibling_runner_names(effective, fleet):
    """Registrations of THIS host (same derived host: geneva-runner-
    leadgen / -leadgen-light / -nse are one host; hetzner-runner-* is
    another). The host is busy if any sibling registration is busy,
    even when the primary is idle."""
    eff_host = None
    for r in fleet or []:
        if effective and r.get("name") == effective:
            eff_host = _reg_host(r)
    if eff_host is None:
        eff_host = host_of(effective)
    return {r.get("name") for r in fleet or []
            if r.get("name") and _reg_host(r) == eff_host}


def derive_state(me, fleet, running, effective):
    """THIS host's state (back-compat live.state)."""
    if running:
        return "busy"
    sibs = sibling_runner_names(effective, fleet)
    if any(r.get("name") in sibs and r.get("status") == "online"
           and r.get("busy") for r in fleet or []):
        return "busy"
    if me is not None:
        return "offline" if me.get("status") != "online" else "idle"
    return None


def derive_fleet_state(fleet):
    """Whole-fleet state: busy if any online host is busy, idle if any
    host is online, offline if registrations exist but none online
    (fleet_hosts itself only ever contains active hosts)."""
    hosts = fleet_hosts(fleet)
    if any(g["busy"] for g in hosts):
        return "busy"
    if hosts:
        return "idle"
    return "offline" if fleet else "unknown"


def github_live(running, extra_repos=None):
    now = time.time()
    if _gh_cache["v"] and now - _gh_cache["t"] < 12:
        return _gh_cache["v"]
    out = {"state": "busy" if running else "idle", "source": "local",
           "queued": [], "current": None, "checked_at": int(now),
           "error": None, "runner": None, "rate_limit": None,
           "fleet": [], "fleet_hosts": [], "fleet_summary": None,
           "fleet_state": None, "currents": [],
           "runner_update": None, "gh_caches": [],
           "queue_for_runner": None, "queue_for_fleet": None}
    try:
        token = read(TOKEN_FILE).strip()
        if not token:
            raise ValueError("empty_token")
    except Exception:
        out["error"] = "no_token"
        _gh_cache.update(t=now, v=out)
        return out
    res, errors = {}, []

    def fetch(k, path):
        try:
            res[k] = _gh(path, token)
        except urllib.error.HTTPError as e:
            res[k] = {}
            errors.append(f"http_{e.code}")
        except Exception:
            res[k] = {}
            errors.append("unreachable")

    # The runner rotates between repos: also check where it actually is
    # (running job's repo + repos seen in recent history), not only config.
    repos = list(REPOS)
    for r in (extra_repos or []):
        if r and "/" in r and r not in repos:
            repos.append(r)
    jobs_spec = []
    for repo in repos:
        jobs_spec += [(f"runners:{repo}", f"/repos/{repo}/actions/runners?per_page=100"),
                      (f"in_progress:{repo}",
                       f"/repos/{repo}/actions/runs?status=in_progress&per_page=20"),
                      (f"queued:{repo}",
                       f"/repos/{repo}/actions/runs?status=queued&per_page=20")]
    ths = [threading.Thread(target=fetch, args=a) for a in jobs_spec]
    [t.start() for t in ths]
    [t.join(4.5) for t in ths]

    me, runner_labels = None, None
    fleet = {}
    for repo in repos:
        for r in res.get(f"runners:{repo}", {}).get("runners", []):
            fleet[(repo, r.get("name"))] = {
                "name": r.get("name"), "repo": repo, "os": r.get("os"),
                "status": r.get("status"), "busy": r.get("busy"),
                "labels": [lb.get("name") for lb in r.get("labels", [])],
                "host": host_of(r.get("name"),
                                [lb.get("name")
                                 for lb in r.get("labels", [])]),
                "is_this": r.get("name") == effective_runner_name()}
            if r.get("name") == effective_runner_name():
                me = r
                runner_labels = [lb.get("name") for lb in r.get("labels", [])]
                out["runner"] = {"name": r.get("name"), "os": r.get("os"),
                                 "status": r.get("status"), "busy": r.get("busy"),
                                 "labels": runner_labels, "repo": repo}
    queued, in_progress = [], []
    for repo in repos:
        for run in res.get(f"queued:{repo}", {}).get("workflow_runs", []):
            queued.append(_run_item(run, repo, now))
        for run in res.get(f"in_progress:{repo}", {}).get("workflow_runs", []):
            in_progress.append(_run_item(run, repo, now))
    # Queue truth is fleet-wide: keep every checked repo's queue (a job
    # for another repo may land on another host); eligibility fields
    # below say where each job can actually run.
    queued, stale = filter_queue(queued, me, running)
    out["queue_stale"] = stale
    queued.sort(key=lambda x: x["created_at"])

    # Jobs API: which queued runs can land where in the fleet, and
    # what step each host's current job is on. Bounded fan-out,
    # cached by ETag.
    fleet_list = list(fleet.values())
    currents = []

    def enrich(item, want_steps):
        try:
            data = _gh(f"/repos/{item['repo']}/actions/runs/{item['run_id']}"
                       f"/jobs?per_page=50", token)
        except Exception:
            return
        queued_labels = []
        for job in data.get("jobs", []):
            if want_steps and job.get("status") == "in_progress" \
                    and job.get("runner_name"):
                steps = job.get("steps") or []
                done = [x for x in steps if x.get("status") == "completed"]
                cur = next((x for x in steps
                            if x.get("status") == "in_progress"), None)
                entry = {**item,
                         "job_name": job.get("name"),
                         "job_started_at": job.get("started_at"),
                         "runner_name": job.get("runner_name"),
                         "host": host_of(job.get("runner_name")),
                         "job_labels": job.get("labels"),
                         "steps": {"done": len(done), "total": len(steps),
                                   "current": cur.get("name") if cur else None},
                         "steps_list": [{
                             "name": st.get("name"), "status": st.get("status"),
                             "conclusion": st.get("conclusion"),
                             "duration_s": _step_seconds(st)} for st in steps]}
                entry["for_this_runner"] = job.get("runner_name") in \
                    sibling_runner_names(effective_runner_name(), fleet_list)
                entry["for_fleet"] = True
                currents.append(entry)
                if entry["for_this_runner"]:
                    item.update(job_name=entry["job_name"],
                                job_started_at=entry["job_started_at"],
                                runner_name=entry["runner_name"],
                                host=entry["host"],
                                steps=entry["steps"],
                                steps_list=entry["steps_list"],
                                for_this_runner=True, for_fleet=True)
            if job.get("status") == "queued":
                queued_labels.append(job.get("labels"))
        if queued_labels:
            item["queued_job_labels"] = queued_labels
            item["job_labels"] = queued_labels[0]
            annotate_eligibility(item, fleet_list,
                                 effective_runner_name())

    enrich_targets = [(q, False) for q in queued[:20]] + \
                     [(r, True) for r in in_progress[:8]]
    ths = [threading.Thread(target=enrich, args=a) for a in enrich_targets]
    [t.start() for t in ths]
    [t.join(4.5) for t in ths]
    for q in queued:
        q.pop("queued_job_labels", None)

    out["queued"] = queued
    out["queue_for_runner"] = sum(1 for q in queued if q["for_this_runner"])
    out["queue_for_fleet"] = sum(1 for q in queued if q.get("for_fleet"))
    out["currents"] = sorted(currents,
                             key=lambda x: (not x.get("for_this_runner"),
                                            x.get("host") or ""))
    current = next((r for r in in_progress if r.get("for_this_runner")), None)
    if current is None and running:
        current = next((r for r in in_progress
                        if str(r["run_id"]) == str(running.get("run_id"))), None)
    if current is None and running:
        current = {"run_id": running.get("run_id"),
                   "run_number": running.get("run_number"),
                   "workflow": running.get("workflow"),
                   "branch": running.get("branch"),
                   "event": running.get("event"), "status": "in_progress",
                   "title": running.get("pr_title", ""),
                   "repo": running.get("repository"),
                   "pr_number": running.get("pr_number"),
                   "runner_name": effective_runner_name(),
                   "host": host_of(effective_runner_name()),
                   "for_this_runner": True, "for_fleet": True,
                   "steps": None,
                   "html_url": f"https://github.com/{running.get('repository')}"
                               f"/actions/runs/{running.get('run_id')}"}
    out["current"] = current
    if current and not any(c.get("run_id") == current.get("run_id")
                           for c in out["currents"]):
        out["currents"] = [current] + out["currents"]
    if me:
        out["state"] = derive_state(me, list(fleet.values()), running,
                                    effective_runner_name()) or "idle"
        out["source"] = "github"
    elif errors and len(errors) >= len(jobs_spec):
        out["error"] = errors[0]
    elif repos:
        out["error"] = "runner_not_found"
        if not running:
            out["state"] = "unknown"
    if errors and out["source"] == "github":
        out["error"] = "partial:" + errors[0]
    out["runner_name"] = effective_runner_name()
    caches = []
    for repo in repos[:3]:
        try:
            res = _gh(f"/repos/{repo}/actions/caches?per_page=100", token)
            caches.append({"repo": repo,
                           "total_count": res.get("total_count"),
                           "size_sample_n": len(res.get("actions_caches", [])),
                           "size_sample_bytes": sum(
                               x.get("size_in_bytes") or 0
                               for x in res.get("actions_caches", []))})
        except Exception:
            pass
    out["gh_caches"] = caches
    # Active-only at the source: offline registrations (dead servers
    # GitHub still lists) never enter the payload/snapshot/UI.
    # fleet_state is derived pre-prune so "all offline" stays honest.
    out["fleet_state"] = derive_fleet_state(list(fleet.values()))
    out["fleet"] = sorted(active_fleet(list(fleet.values())),
                          key=lambda r: (not r["is_this"], r["name"] or ""))
    out["fleet_hosts"] = fleet_hosts(out["fleet"], effective_runner_name())
    out["fleet_summary"] = fleet_summary(out["fleet"],
                                         effective_runner_name())
    try:
        rel = _gh("/repos/actions/runner/releases/latest", token)
        latest = (rel.get("tag_name") or "").lstrip("v")
        cur, _agent = runner_identity()
        out["runner_update"] = {
            "current": cur, "latest": latest,
            "outdated": bool(cur and latest and
                             version_tuple(latest) > version_tuple(cur))}
    except Exception:
        out["runner_update"] = None
    out["clock_skew_s"] = _rate.get("skew_s")
    out["repos_checked"] = repos
    if _rate.get("remaining") is not None:
        out["rate_limit"] = {"remaining": int(_rate["remaining"]),
                             "reset": int(_rate["reset"]) if _rate.get("reset") else None}
    out["checked_at"] = int(time.time())
    _gh_cache.update(t=now, v=out)
    return out


# ------------------------------------------------------------------ health
def health_and_alerts(m, live, a):
    """Score 0-100 + structured alerts; the UI renders them bilingually."""
    score, alerts = 100, []

    def add(sev, code, value, deduct):
        nonlocal score
        alerts.append({"severity": sev, "code": code, "value": value})
        score -= deduct

    if live["state"] == "offline":
        add("critical", "runner_offline", None, 60)
    elif live["state"] == "unknown":
        add("warning", "runner_unknown", live.get("error"), 15)
    if live.get("error") and live["source"] == "local":
        add("warning", "github_unreachable", live["error"], 5)
    if m["disk_pct"] >= 95:
        add("critical", "disk_critical", m["disk_pct"], 30)
    elif m["disk_pct"] >= 85:
        add("warning", "disk_high", m["disk_pct"], 12)
    ram_pct = 100 * m["ram_used"] / m["ram_total"] if m["ram_total"] else 0
    if ram_pct >= 95:
        add("critical", "ram_critical", round(ram_pct), 20)
    elif ram_pct >= 88:
        add("warning", "ram_high", round(ram_pct), 8)
    if m["swap_total"] and m["swap_used"] / m["swap_total"] > 0.5:
        add("warning", "swap_high",
            round(100 * m["swap_used"] / m["swap_total"]), 8)
    cores = m["cpu_cores"] or 1
    if m["load"][0] > cores * 2:
        add("warning", "load_high", m["load"][0], 8)
    if m["projected_30d"] > m["quota_bytes"]:
        add("warning", "quota_projection",
            round(100 * m["projected_30d"] / m["quota_bytes"]), 10)
    long_q = [q for q in live.get("queued", [])
              if (q.get("for_fleet") or q.get("for_this_runner"))
              and (q.get("wait_min") or 0) > 10]
    if long_q:
        add("warning", "queue_wait",
            max(q["wait_min"] for q in long_q), 6)
    ins = a["insights"]
    if ins["fail_24h"] > ins["fail_prev_24h"] and ins["fail_24h"] > 1:
        add("warning", "failure_spike", ins["fail_24h"], 8)
    # GitHub saying online/busy proves the listener is up even if /proc
    # visibility hides it from this user — only alert on local evidence.
    upd = live.get("runner_update") or {}
    if upd.get("outdated"):
        add("warning", "runner_outdated", upd.get("latest"), 3)
    if live["source"] != "github" and \
            not any(p["name"] == "listener" for p in m["runner_processes"]):
        add("critical", "listener_down", None, 40)
    return max(0, score), alerts


def csv_safe(v):
    """Neutralise spreadsheet formula injection in exports."""
    s = "" if v is None else str(v)
    return "'" + s if s[:1] in ("=", "+", "-", "@", "\t", "\r") else s


def auth_ok(headers, query):
    """True when no auth token is configured (open, as before) or the
    caller presented the configured token. Constant-time compare."""
    if not AUTH_TOKEN_FILE:
        return True
    try:
        want = read(AUTH_TOKEN_FILE).strip()
    except Exception:
        return False
    if not want:
        return True
    got = headers.get("X-Auth-Token") or \
        (parse_qs(query).get("token") or [""])[0]
    import hmac
    return hmac.compare_digest(got, want)


# -------------------------------------------------------------------- http
BASE = os.path.dirname(os.path.abspath(__file__))


def _load_static():
    out = {}
    for url, rel, ctype in (("/", "index.html", "text/html; charset=utf-8"),
                            ("/index.html", "index.html", "text/html; charset=utf-8"),
                            ("/i18n.js", "i18n.js", "text/javascript; charset=utf-8"),
                            ("/lang/en.js", "lang/en.js", "text/javascript; charset=utf-8"),
                            ("/lang/fa.js", "lang/fa.js", "text/javascript; charset=utf-8")):
        try:
            body = open(os.path.join(BASE, rel), "rb").read()
            out[url] = (body, ctype, '"' + hashlib.sha256(body).hexdigest()[:24] + '"')
        except OSError:
            pass
    return out


STATIC = _load_static()
STARTED_AT = int(time.time())


_status_cache = {}  # rng -> (ts, body bytes)
_status_refreshing = set()


def build_status_body(rng):
    """Full dashboard payload. Expensive (GitHub live + analytics);
    callers serve it through the SWR cache below."""
    with lock:
        c = db()
        jobs, running, running_jobs, totals = sync_jobs(c)
        m = metrics(c)
        samples = [dict(r) for r in c.execute(
            "SELECT * FROM samples WHERE ts>? ORDER BY ts",
            (time.time() - rng,))]
        samples, bucket = downsample(samples)
        a = analytics(c, running)
        extra = [running.get("repository")] if running else []
        extra += [r[0] for r in c.execute(
            "SELECT DISTINCT repository FROM jobs "
            "WHERE start > ? LIMIT 6", (time.time() - 14 * 86400,))]
        live = github_live(running, extra)
        persist_fleet_snapshot(c, live)
        live["queue_eta_min"] = queue_eta_min(live, a)
        live["steps_backfilled"] = _backfill_async()
        live["queue_reconciled"] = reconcile_queue(c, live)
        # Local Worker log often lacks the job display name ("—");
        # GitHub/webhook state knows it. Enrich, never overwrite real.
        _names = {str(r[0]): r[1] for r in c.execute(
            "SELECT run_id, job_name FROM queue_items "
            "WHERE status='in_progress' AND job_name != ''")}
        _cur = live.get("current") or {}
        if _cur.get("run_id") and _cur.get("job_name"):
            _names[str(_cur["run_id"])] = _cur["job_name"]
        for _rj in ([running] if running else []) + list(running_jobs):
            if _rj and _rj.get("job") in (None, "", "—"):
                _rj["job"] = _names.get(str(_rj.get("run_id")), "—")
        cur = live.get("current") or {}
        for st in cur.get("steps_list") or []:
            if st.get("status") == "completed" and st.get("duration_s") is not None:
                c.execute(
                    "INSERT OR REPLACE INTO steps VALUES(?,?,?,?,?,?,?)",
                    (str(cur.get("run_id")), cur.get("job_name") or "",
                     st["name"], cur.get("workflow") or "",
                     st["duration_s"], st.get("conclusion"),
                     int(time.time())))
        c.commit()
        a["disk_forecast"] = disk_forecast(
            [dict(r) for r in c.execute(
                "SELECT ts, disk_used FROM samples "
                "WHERE ts > ? ORDER BY ts",
                (time.time() - 7 * 86400,))], m["disk_total"])
        score, alerts = health_and_alerts(m, live, a)
        a["alert_history"] = record_alert_events(c, alerts)
        a["live_history"] = record_live_sample(c, live, score)
        a["disk_inventory"] = disk_inventory(c)
        a["versions"] = versions_info(c)
        _fs = live.get("fleet_summary") or {}
        a["capacity"] = capacity_model(
            a["live_history"].get("busy_snapshot_pct")
            if a["live_history"].get("samples_24h", 0) >= 10
            else a.get("busy_pct_7d"),
            a["live_history"].get("queue_wait_p95_min"),
            a["cost"]["minutes_30d"],
            online_hosts=_fs.get("online_hosts") if _fs else None,
            busy_hosts=_fs.get("busy_hosts") if _fs else None)
        body = json.dumps({
            "hosts": hosts_payload(c, live=live, local_metrics=m),
            "metrics": m, "samples": samples, "sample_bucket_s": bucket,
            "jobs": jobs, "running": running,
            "running_jobs": running_jobs, "totals": totals,
            "live": live, "analytics": a,
            "health": {"score": score, "alerts": alerts}},
            ensure_ascii=False).encode()
        c.close()
    return body


def _backfill_async():
    if _disk_cache.get("backfilling"):
        return "running"
    _disk_cache["backfilling"] = True

    def _run():
        try:
            cc = db()
            backfill_steps(cc)
            cc.close()
        except Exception:
            pass
        _disk_cache["backfilling"] = False
    threading.Thread(target=_run, daemon=True).start()
    return "scheduled"


def _persist_status(rng, body):
    try:
        c = db()
        c.execute("INSERT OR REPLACE INTO kv VALUES(?,?)",
                  (f"status_cache_{rng}",
                   json.dumps({"body": body.decode()})))
        c.commit(); c.close()
    except Exception:
        pass


def status_body_cached(rng):
    """Stale-while-revalidate: fresh <8s served directly; stale served
    instantly while one background thread rebuilds. Cold computes inline."""
    now = time.time()
    hit = _status_cache.get(rng)
    if hit and now - hit[0] < 8:
        return hit[1]
    if hit:
        if rng not in _status_refreshing:
            _status_refreshing.add(rng)

            def _refresh():
                try:
                    refresh_remote_hosts(load_hosts()[0], block=True)
                    body = build_status_body(rng)
                    _status_cache[rng] = (time.time(), body)
                    _persist_status(rng, body)
                except Exception:
                    pass
                _status_refreshing.discard(rng)
            threading.Thread(target=_refresh, daemon=True).start()
        return hit[1]
    # Cold after scale-to-zero wake: serve last persisted body instantly,
    # rebuild in background. Only a never-built range computes inline.
    try:
        c = db()
        row = c.execute("SELECT v FROM kv WHERE k=?",
                        (f"status_cache_{rng}",)).fetchone()
        c.close()
        if row:
            saved = json.loads(row[0])
            _status_cache[rng] = (0, saved["body"].encode())
            return status_body_cached(rng)
    except Exception:
        pass
    refresh_remote_hosts(load_hosts()[0], block=False)
    body = build_status_body(rng)
    _status_cache[rng] = (time.time(), body)
    _persist_status(rng, body)
    return body



_rate_buckets = {}
_rate_lock = threading.Lock()


def rate_ok(key, limit=240, window=60):
    """Per-key fixed-window limit for /api/v1 (agents poll; cap abuse)."""
    now = int(time.time())
    bucket = now // window
    with _rate_lock:
        for k in [k for k in _rate_buckets if k[1] < bucket]:
            del _rate_buckets[k]
        _rate_buckets[(key, bucket)] = _rate_buckets.get((key, bucket), 0) + 1
        return (_rate_buckets[(key, bucket)] <= limit,
                max(0, limit - _rate_buckets[(key, bucket)]))



def scale_to_zero_factors(c):
    """60 deep scale-to-zero factors: idle, wake, cpu, memory, disk,
    state — each measured or config-derived, never invented."""
    now = time.time()
    def proc(key, cast=float):
        try:
            for line in open("/proc/self/status"):
                if line.startswith(key):
                    return cast(line.split()[1])
        except Exception:
            pass
        return None
    rss_kb = proc("VmRSS") or 0
    threads = proc("Threads", int) or 0
    fds = len(os.listdir("/proc/self/fd")) if os.path.isdir("/proc/self/fd") else None
    try:
        load1 = os.getloadavg()[0]
    except Exception:
        load1 = None
    db_bytes = os.path.getsize(DB) if os.path.exists(DB) else 0
    wal = DB + "-wal"
    wal_bytes = os.path.getsize(wal) if os.path.exists(wal) else 0
    counts = {}
    for t in ("jobs", "samples", "webhook_events", "queue_items"):
        try:
            counts[t] = c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        except Exception:
            counts[t] = None
    idle_s = round(now - last_req, 1)
    up_s = round(now - PROC_START, 1)
    sock = bool(os.environ.get("LISTEN_FDS"))
    F = []
    def add(cat, name, value, unit, status="ok"):
        F.append({"n": len(F) + 1, "category": cat, "factor": name,
                  "value": value, "unit": unit, "status": status})
    # idle (1-10)
    add("idle", "idle_exit_s", IDLE_EXIT, "s", "ok" if IDLE_EXIT else "warn")
    add("idle", "seconds_since_last_request", idle_s, "s")
    add("idle", "seconds_until_exit", max(0, round(IDLE_EXIT - idle_s, 1)) if IDLE_EXIT else None, "s")
    add("idle", "socket_activation", sock, "bool", "ok" if sock else "info")
    add("idle", "process_uptime_s", up_s, "s")
    add("idle", "requests_this_wake", REQ_COUNT[0], "count")
    add("idle", "requests_per_minute_this_wake", round(60 * REQ_COUNT[0] / max(up_s, 1), 2), "rpm")
    add("idle", "watchdog_enabled", bool(IDLE_EXIT and sock), "bool")
    add("idle", "background_threads", threads, "count")
    add("idle", "open_file_descriptors", fds, "count")
    # wake (11-20)
    add("wake", "persisted_status_cache", bool(c.execute("SELECT 1 FROM kv WHERE k LIKE 'status_cache_%' LIMIT 1").fetchone()), "bool")
    add("wake", "analysis_cache_ttl_s", 30, "s")
    add("wake", "metrics_cache_ttl_s", 30, "s")
    add("wake", "disk_inventory_cache_ttl_s", 300, "s")
    add("wake", "versions_cache_ttl_s", 3600, "s")
    add("wake", "status_swr_fresh_s", 8, "s")
    add("wake", "github_etag_revalidation", True, "bool")
    add("wake", "webhook_no_github_poll", True, "bool")
    add("wake", "gzip_threshold_bytes", 1024, "bytes")
    add("wake", "etag_304_support", True, "bool")
    # cpu (21-30)
    add("cpu", "load1", load1, "load")
    add("cpu", "cpu_cores", os.cpu_count(), "count")
    add("cpu", "load_per_core", round(load1 / os.cpu_count(), 2) if load1 and os.cpu_count() else None, "ratio")
    add("cpu", "nice_level", os.nice(0), "nice")
    add("cpu", "stdlib_only", True, "bool")
    add("cpu", "no_background_sampling", True, "bool")
    add("cpu", "backfill_off_request_path", True, "bool")
    add("cpu", "disk_scan_async", True, "bool")
    add("cpu", "rate_limit_per_min", 240, "rpm")
    add("cpu", "webhook_body_cap_bytes", 1048576, "bytes")
    # memory (31-40)
    add("memory", "rss_mb", round(rss_kb / 1024, 1), "MB")
    add("memory", "rss_pct_of_4gb", round(100 * rss_kb / 4194304, 2), "%")
    add("memory", "zero_ram_when_asleep", sock, "bool")
    add("memory", "sqlite_wal", wal_bytes > 0, "bool")
    add("memory", "wal_bytes", wal_bytes, "bytes")
    add("memory", "db_bytes", db_bytes, "bytes")
    add("memory", "samples_rows", counts["samples"], "count")
    add("memory", "jobs_rows", counts["jobs"], "count")
    add("memory", "queue_items_rows", counts["queue_items"], "count")
    add("memory", "webhook_events_rows", counts["webhook_events"], "count")
    # disk (41-50)
    du = shutil.disk_usage("/")
    add("disk", "disk_pct", round(100 * du.used / du.total, 1), "%", "warn" if du.used / du.total > .9 else "ok")
    add("disk", "disk_free_gb", round(du.free / 1e9, 2), "GB")
    add("disk", "db_mb", round(db_bytes / 1048576, 2), "MB")
    add("disk", "sample_retention_days", SAMPLE_RETENTION_DAYS, "days")
    add("disk", "event_retention_days", 30, "days")
    add("disk", "queue_retention_days", 7, "days")
    add("disk", "cleanup_plan_available", True, "bool")
    add("disk", "repo_switch_clean_script", True, "bool")
    add("disk", "toolchains_never_deleted", True, "bool")
    add("disk", "reserve_last_gb_policy", True, "bool")
    # state/security (51-60)
    add("state", "api_key_auth_fail_closed", True, "bool")
    add("state", "webhook_hmac_verified", True, "bool")
    add("state", "webhook_dedupe_delivery_id", True, "bool")
    add("state", "multiple_revocable_keys", True, "bool")
    _fsnap = load_fleet_snapshot(c)
    _fsum = (_fsnap or {}).get("summary") or {}
    add("state", "fleet_busy_hosts", _fsum.get("busy_hosts"), "count",
        "ok" if _fsnap else "info")
    add("state", "fleet_online_hosts", _fsum.get("online_hosts"), "count",
        "ok" if _fsnap else "info")
    add("state", "version", APP_VERSION, "version")
    add("state", "repos_configured", len(REPOS), "count")
    add("state", "runner_name", effective_runner_name(), "name")
    add("state", "score_ok_factors", sum(1 for f in F if f["status"] == "ok"), "count")
    return {"ts": int(now), "factor_count": len(F),
            "categories": sorted({f["category"] for f in F}),
            "basis": "measured /proc + DB + config; config factors labelled by name",
            "factors": F}



DEBUG_CHECKS = [
 "db_integrity","db_wal_mode","db_size","jobs_count","samples_count",
 "queue_count","events_count","last_webhook_age","last_job_age",
 "runner_dir_exists","diag_dir_exists","token_file_exists",
 "api_key_file_exists","webhook_secret_exists","config_repos",
 "effective_runner","idle_exit","socket_activation","process_rss",
 "process_threads","open_fds","load1","disk_pct","disk_free",
 "db_wal_bytes","analysis_cache_age","metrics_cache_age",
 "disk_cache_age","status_cache_present","rate_limit_window",
 "github_token_present","version","python_version","hostname",
 "uptime_s","cpu_cores","repos_checked","queue_depth","running_count",
 "prs_in_flight","success_24h","failed_24h","median_24h","p95_24h",
 "throughput_24h","disk_top_reason","cleanup_reclaimable",
 "versions_runner","health_inputs","scale_factor_count"]


def kpis(c):
    """KPIs incl. fleet aggregates, cached 30s in kv."""
    now = time.time()
    row = c.execute("SELECT v FROM kv WHERE k='kpis'").fetchone()
    if row:
        cached = json.loads(row[0])
        if now - cached["ts"] < 30:
            return cached
    a = analysis(c); snap = queue_snapshot(c)
    inv = disk_inventory(c)
    try:
        _agg = fleet_aggregate(hosts_payload(
            c, snap=snap, local_metrics=cached_local_metrics(c)))
    except Exception:
        _agg = {}
    vals = [
        ("success_24h_pct", a["24h"]["success_pct"], "%"),
        ("success_7d_pct", a["7d"]["success_pct"], "%"),
        ("median_job_24h_min", a["24h"]["median_min"], "min"),
        ("p95_job_24h_min", a["24h"]["p95_min"], "min"),
        ("throughput_24h_per_hour", a["24h"]["throughput_per_hour"], "/h"),
        ("jobs_24h", a["24h"]["jobs"], "count"),
        ("failed_24h", a["24h"]["failed"], "count"),
        ("queue_depth", snap["queue_depth"], "count"),
        ("running_jobs", len(snap["running"]), "count"),
        ("prs_in_flight", len(snap["prs"]), "count"),
        ("next_eta_start_min", snap["queued"][0].get("eta_start_min") if snap["queued"] else 0, "min"),
        ("oldest_wait_min", max((q["wait_min"] for q in snap["queued"]), default=0), "min"),
        ("disk_pct", inv.get("disk_pct"), "%"),
        ("disk_free_gb", round((inv.get("disk_free") or 0) / 1e9, 2), "GB"),
        ("last_webhook_age_s", snap["last_webhook_age_s"], "s"),
        ("workflows_tracked", len(a.get("workflows_30d") or []), "count"),
        ("failure_categories_7d", len(a.get("failure_categories_7d") or {}), "count"),
        ("slowest_step_s", (a.get("slowest_steps") or [{}])[0].get("median_s"), "s"),
        ("fleet_active_hosts", _agg.get("active_hosts"), "count"),
        ("fleet_capacity_hours_24h", _agg.get("capacity_hours_24h"), "h/day"),
        ("fleet_cpu_cores_total", _agg.get("cpu_cores_total"), "count"),
        ("fleet_cpu_pct_weighted", _agg.get("cpu_pct_weighted"), "%"),
        ("fleet_ram_pct_weighted", _agg.get("ram_pct_weighted"), "%"),
        ("fleet_disk_avail_gb", round((_agg.get("disk_avail") or 0) / 1e9, 2)
         if _agg.get("disk_avail") is not None else None, "GB"),
        ("fleet_busy_hosts", _agg.get("busy_hosts"), "count"),
        ("fleet_idle_registrations", _agg.get("idle_registrations"), "count"),
    ]
    out = {"ts": int(now), "kpi_count": len(vals),
           "kpis": [{"n": i + 1, "kpi": k, "value": v, "unit": u}
                    for i, (k, v, u) in enumerate(vals)],
           "verdict": a.get("verdict"), "fleet": _agg}
    c.execute("INSERT OR REPLACE INTO kv VALUES('kpis',?)",
              (json.dumps(out),)); c.commit()
    return out


def debug_check(c, name):
    if name not in DEBUG_CHECKS:
        return None
    snap = queue_snapshot(c)
    vals = {
        "db_integrity": c.execute("PRAGMA integrity_check").fetchone()[0],
        "db_wal_mode": c.execute("PRAGMA journal_mode").fetchone()[0],
        "db_size": os.path.getsize(DB) if os.path.exists(DB) else 0,
        "jobs_count": c.execute("SELECT COUNT(*) FROM jobs").fetchone()[0],
        "samples_count": c.execute("SELECT COUNT(*) FROM samples").fetchone()[0],
        "queue_count": c.execute("SELECT COUNT(*) FROM queue_items").fetchone()[0],
        "events_count": c.execute("SELECT COUNT(*) FROM webhook_events").fetchone()[0],
        "last_webhook_age": snap["last_webhook_age_s"],
        "last_job_age": None,
        "runner_dir_exists": os.path.isdir(RUNNER_DIR),
        "diag_dir_exists": os.path.isdir(DIAG),
        "token_file_exists": os.path.isfile(TOKEN_FILE),
        "api_key_file_exists": os.path.isfile(API_KEY_FILE),
        "webhook_secret_exists": os.path.isfile(WEBHOOK_SECRET_FILE),
        "config_repos": REPOS, "effective_runner": effective_runner_name(),
        "idle_exit": IDLE_EXIT,
        "socket_activation": bool(os.environ.get("LISTEN_FDS")),
        "process_rss": None, "process_threads": threading.active_count(),
        "open_fds": len(os.listdir("/proc/self/fd")) if os.path.isdir("/proc/self/fd") else None,
        "load1": os.getloadavg()[0] if hasattr(os, "getloadavg") else None,
        "disk_pct": round(100 * shutil.disk_usage("/").used / shutil.disk_usage("/").total, 1),
        "disk_free": shutil.disk_usage("/").free,
        "db_wal_bytes": os.path.getsize(DB + "-wal") if os.path.exists(DB + "-wal") else 0,
        "analysis_cache_age": None, "metrics_cache_age": None,
        "disk_cache_age": None,
        "status_cache_present": bool(c.execute("SELECT 1 FROM kv WHERE k LIKE 'status_cache_%' LIMIT 1").fetchone()),
        "rate_limit_window": 240,
        "github_token_present": os.path.isfile(TOKEN_FILE),
        "version": APP_VERSION, "python_version": os.sys.version.split()[0],
        "hostname": socket.gethostname(),
        "uptime_s": round(time.time() - PROC_START, 1),
        "cpu_cores": os.cpu_count(), "repos_checked": REPOS,
        "queue_depth": snap["queue_depth"],
        "running_count": len(snap["running"]),
        "prs_in_flight": len(snap["prs"]),
        "success_24h": None, "failed_24h": None, "median_24h": None,
        "p95_24h": None, "throughput_24h": None,
        "disk_top_reason": None,
        "cleanup_reclaimable": None,
        "versions_runner": None,
        "health_inputs": None, "scale_factor_count": 60,
    }
    if name == "disk_top_reason":
        vals[name] = disk_inventory(c).get("top_reason")
    if name == "versions_runner":
        vals[name] = versions_info(c).get("runner")
    if name in ("success_24h", "failed_24h", "median_24h", "p95_24h",
                "throughput_24h", "last_job_age", "analysis_cache_age",
                "metrics_cache_age", "disk_cache_age", "process_rss",
                "cleanup_reclaimable", "health_inputs"):
        a = analysis(c)
        vals.update({"success_24h": a["24h"]["success_pct"],
                     "failed_24h": a["24h"]["failed"],
                     "median_24h": a["24h"]["median_min"],
                     "p95_24h": a["24h"]["p95_min"],
                     "throughput_24h": a["24h"]["throughput_per_hour"]})
    return {"check": name, "value": vals.get(name), "ts": int(time.time())}


class H(BaseHTTPRequestHandler):
    server_version = "SelfRunnerManager/" + APP_VERSION

    def log_message(self, *a):
        pass

    def send_body(self, body, ctype, extra=None, cache="no-store", etag=None,
                  status=200):
        if etag and self.headers.get("If-None-Match") == etag:
            self.send_response(304)
            self.send_header("ETag", etag)
            self.send_header("Cache-Control", cache)
            self.end_headers()
            return
        headers = {"Content-Type": ctype, "Cache-Control": cache,
                   "X-Content-Type-Options": "nosniff",
                   "Referrer-Policy": "no-referrer",
                   "X-Frame-Options": "SAMEORIGIN",
                   "Content-Security-Policy":
                       "default-src 'self'; script-src 'self' 'unsafe-inline'; "
                       "style-src 'self' 'unsafe-inline'; img-src 'self' data:; "
                       "connect-src 'self'; frame-ancestors 'self'"}
        if etag:
            headers["ETag"] = etag
        if "gzip" in (self.headers.get("Accept-Encoding") or "") and len(body) > 1024:
            body = gzip.compress(body, 6)
            headers["Content-Encoding"] = "gzip"
            headers["Vary"] = "Accept-Encoding"
        headers["Content-Length"] = str(len(body))
        headers.update(extra or {})
        self.send_response(status)
        for k, v in headers.items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_HEAD(self):
        self.do_GET()

    def do_POST(self):
        global last_req
        last_req = time.time(); REQ_COUNT[0] += 1
        u = urlparse(self.path)
        if u.path != "/api/webhook/github":
            self.send_body(b'{"error":"not_found"}',
                           "application/json", status=404)
            return
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0 or length > 1024 * 1024:
            self.send_body(b'{"error":"bad_length"}',
                           "application/json", status=400)
            return
        body = self.rfile.read(length)
        secret = read(WEBHOOK_SECRET_FILE).strip()
        if not secret:
            self.send_body(b'{"error":"webhook_not_configured"}',
                           "application/json", status=503)
            return
        if not verify_webhook_signature(
                secret, body, self.headers.get("X-Hub-Signature-256") or ""):
            self.send_body(b'{"error":"bad_signature"}',
                           "application/json", status=401)
            return
        try:
            payload = json.loads(body)
        except Exception:
            self.send_body(b'{"error":"bad_json"}',
                           "application/json", status=400)
            return
        with lock:
            c = db()
            result = handle_webhook(
                c, self.headers.get("X-GitHub-Event") or "", payload,
                self.headers.get("X-GitHub-Delivery") or "")
            c.close()
        self.send_body(json.dumps(result).encode(),
                       "application/json; charset=utf-8", status=202)

    def do_GET(self):
        global last_req
        last_req = time.time(); REQ_COUNT[0] += 1
        u = urlparse(self.path)
        if u.path == "/healthz":
            body = json.dumps({"ok": True, "version": APP_VERSION,
                               "runner": RUNNER_NAME,
                               "uptime_s": int(time.time()) - STARTED_AT}).encode()
            self.send_body(body, "application/json; charset=utf-8")
        elif u.path.startswith("/api/v1/"):
            _t0 = time.time()
            if not api_key_ok(self.headers):
                self.send_body(b'{"error":"unauthorized"}',
                               "application/json", status=401)
                return
            _key = hashlib.sha256(
                (self.headers.get("X-API-Key") or
                 self.headers.get("Authorization") or "").encode()
            ).hexdigest()[:16]
            _ok, _left = rate_ok(_key)
            if not _ok:
                self.send_body(b'{"error":"rate_limited"}',
                               "application/json", status=429,
                               extra={"Retry-After": "60"})
                return
            if u.path in ("/api/v1/hosts", "/api/v1/fleet"):
                # Poll remotes (parallel, cached) BEFORE the lock so a
                # slow/dead host never stalls other API callers.
                refresh_remote_hosts(load_hosts()[0], block=True)
            with lock:
                c = db()
                snap = None if u.path == "/api/v1/host-metrics" \
                    else queue_snapshot(c)
                _q = parse_qs(u.query)
                _repo = (_q.get("repo") or [""])[0]
                if u.path == "/api/v1/host-metrics":
                    _dp = (_q.get("disk_paths") or [""])[0]
                    out = host_metrics(
                        c, parse_disk_paths_param(_dp) if _dp else None)
                elif u.path == "/api/v1/hosts":
                    out = hosts_payload(
                        c, snap=snap, local_metrics=cached_local_metrics(c))
                elif u.path == "/api/v1/fleet":
                    out = fleet_payload(c, snap=snap,
                                        host=(_q.get("host") or [""])[0]
                                        or None)
                    if (_q.get("aggregate") or [""])[0] == "1":
                        out = {"ts": out["ts"],
                               "aggregate": out["aggregate"]}
                elif u.path == "/api/v1/queue":
                    out = snap
                    if _repo:
                        out = {**snap,
                               "running": [x for x in snap["running"]
                                           if x["repo"] == _repo],
                               "queued": [x for x in snap["queued"]
                                          if x["repo"] == _repo],
                               "prs": [x for x in snap["prs"]
                                       if x["repo"] == _repo]}
                        out["queue_depth"] = len(out["queued"])
                elif u.path == "/api/v1/prs":
                    _prs = [x for x in snap["prs"]
                            if not _repo or x["repo"] == _repo]
                    out = {"ts": snap["ts"], "prs": _prs,
                           "queue_depth": snap["queue_depth"]}
                elif u.path == "/api/v1/analysis":
                    out = analysis(c)
                    _sec = (_q.get("sections") or [""])[0]
                    if _sec:
                        _keep = {x.strip() for x in _sec.split(",")}
                        out = {k: v for k, v in out.items()
                               if k in _keep or k in ("ts", "basis")}
                elif u.path == "/api/v1/disk":
                    out = disk_inventory(c, force="refresh" in u.query)
                elif u.path == "/api/v1/versions":
                    out = versions_info(c)
                elif u.path == "/api/v1/cleanup-plan":
                    out = cleanup_plan_from(
                        disk_inventory(c), bool(snap["running"]))
                elif u.path == "/api/v1/jobs":
                    lim = max(1, min(200, int((_q.get("limit") or ["50"])[0] or 50)))
                    _sql = ("SELECT workflow,job,repository,run_id,branch,"
                            "start,end,duration_min,result,pr_number "
                            "FROM jobs WHERE 1=1")
                    _args = []
                    for _f, _col in (("repo", "repository"),
                                     ("result", "result"),
                                     ("workflow", "workflow")):
                        _v = (_q.get(_f) or [""])[0]
                        if _v:
                            _sql += f" AND {_col}=?"; _args.append(_v)
                    _before = (_q.get("before") or [""])[0]
                    if _before:
                        _sql += " AND start<?"; _args.append(int(_before))
                    _rows = [dict(r) for r in c.execute(
                        _sql + " ORDER BY start DESC LIMIT ?",
                        (*_args, lim))]
                    out = {"jobs": _rows, "count": len(_rows),
                           "next_before": _rows[-1]["start"] if len(_rows) == lim else None}
                elif u.path == "/api/v1/workflows":
                    _days = max(1, min(90, int((_q.get("days") or ["30"])[0] or 30)))
                    _since = time.time() - _days * 86400
                    _by = {}
                    for r in c.execute(
                            "SELECT workflow,duration_min,result FROM jobs "
                            "WHERE start>? AND result IN ('Succeeded','Failed')",
                            (_since,)):
                        _by.setdefault(r[0], []).append(r)
                    out = {"days": _days, "workflows": [
                        {"workflow": wf, "n": len(v),
                         "success_pct": round(100 * sum(
                             1 for x in v if x[2] == "Succeeded") / len(v), 1),
                         "median_min": round(percentile(
                             [x[1] for x in v], 50), 2),
                         "p95_min": round(percentile(
                             [x[1] for x in v], 95), 2),
                         "total_min": round(sum(x[1] for x in v), 1)}
                        for wf, v in sorted(_by.items(),
                                            key=lambda kv: -len(kv[1]))]}
                elif u.path == "/api/v1/scale-to-zero":
                    out = scale_to_zero_factors(c)
                    _cat = (_q.get("category") or [""])[0]
                    if _cat:
                        out = {**out, "factors": [f for f in out["factors"]
                                                   if f["category"] == _cat]}
                elif u.path == "/api/v1/kpis":
                    out = kpis(c)
                elif u.path.startswith("/api/v1/debug/"):
                    out = debug_check(c, u.path.rsplit("/", 1)[-1])
                    if out is None:
                        c.close()
                        self.send_body(b'{"error":"unknown_check"}',
                                       "application/json", status=404)
                        return
                elif u.path == "/api/v1/summary":
                    _a = analysis(c)
                    out = {"version": APP_VERSION, "ts": snap["ts"],
                           "runner": effective_runner_name(),
                           "state": "busy" if snap["running"] else
                                    ("queued" if snap["queued"] else "idle"),
                           "queue_depth": snap["queue_depth"],
                           "prs_in_flight": len(snap["prs"]),
                           "fleet": snap.get("fleet"),
                           "last_webhook_age_s": snap["last_webhook_age_s"],
                           "24h": _a.get("24h"), "disk": _a.get("disk"),
                           "verdict": _a.get("verdict")}
                elif u.path == "/api/v1/events":
                    lim = min(100, int(parse_qs(u.query).get(
                        "limit", ["20"])[0] or 20))
                    _ev = (_q.get("event") or [""])[0]
                    _sql = ("SELECT delivery,event,action,repo,ts,summary "
                            "FROM webhook_events WHERE 1=1")
                    _args = []
                    if _ev:
                        _sql += " AND event=?"; _args.append(_ev)
                    if _repo:
                        _sql += " AND repo=?"; _args.append(_repo)
                    _before = (_q.get("before") or [""])[0]
                    if _before:
                        _sql += " AND ts<?"; _args.append(int(_before))
                    out = {"events": [dict(r) for r in c.execute(
                        _sql + " ORDER BY ts DESC LIMIT ?",
                        (*_args, lim))]}
                elif u.path in ("/api/v1/status", "/api/v1/health"):
                    m = cached_local_metrics(c)
                    totals = c.execute(
                        "SELECT COUNT(*), COALESCE(SUM(duration_min),0), "
                        "SUM(result='Succeeded'), SUM(result='Failed') "
                        "FROM jobs").fetchone()
                    out = {
                        "version": APP_VERSION, "ts": snap["ts"],
                        "runner": effective_runner_name(),
                        "state": "busy" if snap["running"] else
                                 ("queued" if snap["queued"] else "idle"),
                        "source": "webhook",
                        "last_webhook_age_s": snap["last_webhook_age_s"],
                        "current": snap["running"][0] if snap["running"] else None,
                        "queue_depth": snap["queue_depth"],
                        "next_eta_start_min": (snap["queued"][0].get("eta_start_min")
                                               if snap["queued"] else 0),
                        "fleet": snap.get("fleet"),
                        "hosts": hosts_summary(hosts_payload(
                            c, snap=snap, local_metrics=m)),
                        "prs_in_flight": len(snap["prs"]),
                        "server": {"hostname": m["hostname"],
                                   "cpu_pct": m["cpu_pct"],
                                   "ram_pct": round(100 * m["ram_used"] / m["ram_total"], 1) if m["ram_total"] else None,
                                   "disk_pct": m["disk_pct"],
                                   "disk_free": m.get("disk_avail"),
                                   "uptime_s": m["uptime_s"],
                                   "load": m["load"],
                                   "traffic_used": (m.get("rx_total") or 0) + (m.get("tx_total") or 0),
                                   "traffic_quota": m.get("quota_bytes")},
                        "totals": {"jobs": totals[0],
                                   "minutes": round(totals[1], 1),
                                   "success": totals[2] or 0,
                                   "failed": totals[3] or 0}}
                else:
                    c.close()
                    self.send_body(b'{"error":"not_found"}',
                                   "application/json", status=404)
                    return
                c.close()
            _etag = '"' + hashlib.sha256(json.dumps(
                out, sort_keys=True, ensure_ascii=False,
                default=str).encode()).hexdigest()[:24] + '"'
            out = {**out, "_server_ms": round((time.time() - _t0) * 1000, 1),
                   "_server_ts": int(time.time())}
            self.send_body(
                json.dumps(out, ensure_ascii=False,
                           separators=(",", ":")).encode(),
                "application/json; charset=utf-8", etag=_etag,
                extra={"X-RateLimit-Remaining": str(_left),
                       "X-Request-Id": hashlib.sha256(
                           f"{_t0}{_key}".encode()).hexdigest()[:12]})
        elif u.path in ("/api/kpis", "/api/scale-to-zero"):
            with lock:
                c = db()
                out = kpis(c) if u.path == "/api/kpis" else scale_to_zero_factors(c)
                c.close()
            body = json.dumps(out, ensure_ascii=False,
                              separators=(",", ":")).encode()
            etag = '"' + hashlib.sha256(body).hexdigest()[:24] + '"'
            self.send_body(body, "application/json; charset=utf-8",
                           cache="private, max-age=30", etag=etag)
        elif u.path == "/api/status":
            _r = parse_qs(u.query).get("range", ["86400"])[0]
            rng = {"1h": 3600, "24h": 86400, "7d": 604800, "14d": 1209600,
                   "30d": 2592000}.get(_r)
            if rng is None:
                try:
                    rng = int(_r)
                except ValueError:
                    rng = 86400
            rng = min(max(rng, 300), SAMPLE_RETENTION_DAYS * 86400)
            body = status_body_cached(rng)
            self.send_body(body, "application/json; charset=utf-8",
                           cache="private, max-age=5")
        elif u.path == "/api/openapi.json":
            paths = {p_: {"get": {"summary": p_}} for p_ in (
                "/healthz", "/api/status", "/api/summary", "/api/jobs",
                "/api/metrics", "/api/export.csv", "/api/export.json",
                "/api/backup.db", "/api/selftest",
                "/api/v1/status", "/api/v1/queue", "/api/v1/prs",
                "/api/v1/events", "/api/v1/disk", "/api/v1/versions",
                "/api/v1/cleanup-plan", "/api/v1/analysis", "/api/v1/jobs",
                "/api/v1/workflows", "/api/v1/summary", "/api/v1/scale-to-zero",
                "/api/v1/hosts", "/api/v1/host-metrics",
                "/api/webhook/github")}
            body = json.dumps({"openapi": "3.0.3",
                               "info": {"title": "Self Runner Manager",
                                        "version": APP_VERSION},
                               "paths": paths}).encode()
            self.send_body(body, "application/json; charset=utf-8",
                           cache="public, max-age=3600")
        elif u.path == "/api/selftest":
            checks = {}
            try:
                c = db()
                checks["db"] = c.execute("SELECT 1").fetchone()[0] == 1
                checks["jobs"] = c.execute(
                    "SELECT COUNT(*) FROM jobs").fetchone()[0]
                c.close()
            except Exception as e:
                checks["db"] = False
                checks["db_error"] = type(e).__name__
            checks["diag_dir"] = os.path.isdir(DIAG)
            checks["runner_dir"] = os.path.isdir(RUNNER_DIR)
            checks["token_file"] = os.path.isfile(TOKEN_FILE)
            checks["effective_runner"] = effective_runner_name()
            checks["version"] = APP_VERSION
            ok = bool(checks.get("db"))
            self.send_body(json.dumps({"ok": ok, "checks": checks}).encode(),
                           "application/json; charset=utf-8",
                           status=200 if ok else 503)
        elif u.path == "/manifest.webmanifest":
            body = json.dumps({
                "name": "Self Runner Manager", "short_name": "Runner",
                "start_url": "/", "display": "standalone",
                "background_color": "#0b0f17", "theme_color": "#0b0f17",
                "icons": [{"src": "data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 100 100'%3E%3Ccircle cx='50' cy='50' r='38' fill='%2334d399'/%3E%3C/svg%3E",
                           "sizes": "any", "type": "image/svg+xml"}]}).encode()
            self.send_body(body, "application/manifest+json",
                           cache="public, max-age=86400")
        elif u.path == "/api/summary":
            with lock:
                c = db()
                jobs, running, running_jobs, totals = sync_jobs(c)
                m = metrics(c)
                a = analytics(c, running)
                extra = [running.get("repository")] if running else []
                live = github_live(running, extra)
                persist_fleet_snapshot(c, live)
                score, alerts = health_and_alerts(m, live, a)
                c.close()
            body = json.dumps({
                "version": APP_VERSION, "runner": effective_runner_name(),
                "state": live["state"], "source": live["source"],
                "health": score, "alerts": alerts,
                "cpu_pct": m["cpu_pct"], "disk_pct": m["disk_pct"],
                "queue": len(live["queued"]),
                "queue_for_runner": live.get("queue_for_runner"),
                "queue_for_fleet": live.get("queue_for_fleet"),
                "fleet_state": live.get("fleet_state"),
                "fleet_summary": live.get("fleet_summary"),
                "queue_eta_min": queue_eta_min(live, a),
                "eta": a["insights"].get("eta"),
                "totals": totals, "busy_pct_7d": a["busy_pct_7d"],
                "cost": a["cost"],
                "failure_reasons": a["failure_reasons"]},
                ensure_ascii=False).encode()
            self.send_body(body, "application/json; charset=utf-8")
        elif u.path == "/api/jobs":
            q = parse_qs(u.query)
            limit = min(max(int(q.get("limit", ["100"])[0] or 100), 1), 1000) \
                if (q.get("limit", [""])[0]).isdigit() else 100
            offset = int(q["offset"][0]) if q.get("offset", [""])[0].isdigit() else 0
            where, args = [], []
            if q.get("workflow"):
                where.append("workflow=?"); args.append(q["workflow"][0])
            if q.get("result"):
                where.append("result=?"); args.append(q["result"][0])
            if q.get("q"):
                where.append("(workflow LIKE ? OR job LIKE ? OR branch LIKE ? "
                             "OR pr_title LIKE ?)")
                args += ["%" + q["q"][0] + "%"] * 4
            clause = (" WHERE " + " AND ".join(where)) if where else ""
            with lock:
                c = db(); sync_jobs(c)
                total = c.execute("SELECT COUNT(*) FROM jobs" + clause,
                                  args).fetchone()[0]
                rows = [dict(r) for r in c.execute(
                    "SELECT * FROM jobs" + clause +
                    " ORDER BY start DESC LIMIT ? OFFSET ?",
                    args + [limit, offset])]
                c.close()
            self.send_body(json.dumps({"total": total, "limit": limit,
                                       "offset": offset, "jobs": rows},
                                      ensure_ascii=False).encode(),
                           "application/json; charset=utf-8")
        elif u.path == "/api/backup.db":
            if not auth_ok(self.headers, u.query):
                self.send_body(b'{"error":"unauthorized"}',
                               "application/json", status=401)
                return
            with lock:
                c = db(); sync_jobs(c)
                try:
                    body = c.serialize()
                except Exception:
                    import tempfile
                    fd, tmp = tempfile.mkstemp(suffix=".db")
                    os.close(fd)
                    dst = sqlite3.connect(tmp)
                    c.backup(dst); dst.close()
                    body = open(tmp, "rb").read(); os.unlink(tmp)
                c.close()
            self.send_body(body, "application/octet-stream",
                           {"Content-Disposition":
                            "attachment; filename=runner-status.db"})
        elif u.path == "/api/metrics":
            if not auth_ok(self.headers, u.query):
                self.send_body(b'{"error":"unauthorized"}',
                               "application/json", status=401)
                return
            with lock:
                c = db()
                m = metrics(c)
                tot = c.execute(
                    "SELECT COUNT(*) n, COALESCE(SUM(duration_min),0) mins,"
                    " SUM(result='Succeeded') ok, SUM(result='Failed') bad"
                    " FROM jobs").fetchone()
                c.close()
            lines = [
                "# HELP runner_cpu_pct CPU percent over the last window",
                "# TYPE runner_cpu_pct gauge",
                f"runner_cpu_pct {m['cpu_pct']}",
                f"runner_ram_used_bytes {m['ram_used']}",
                f"runner_ram_total_bytes {m['ram_total']}",
                f"runner_disk_used_bytes {m['disk_used']}",
                f"runner_disk_avail_bytes {m['disk_avail']}",
                f"runner_disk_pct {m['disk_pct']}",
                f"runner_rx_rate_bytes {m['rx_rate']}",
                f"runner_tx_rate_bytes {m['tx_rate']}",
                f"runner_rx_total_bytes {m['rx_total']}",
                f"runner_tx_total_bytes {m['tx_total']}",
                f"runner_quota_bytes {m['quota_bytes']}",
                f"runner_load1 {m['load'][0]}",
                f"runner_jobs_total {tot['n']}",
                f"runner_job_minutes_total {round(tot['mins'], 1)}",
                f"runner_jobs_succeeded_total {tot['ok'] or 0}",
                f"runner_jobs_failed_total {tot['bad'] or 0}",
                f"runner_cpu_steal_pct {m['cpu_steal_pct']}",
                f"runner_cpu_iowait_pct {m['cpu_iowait_pct']}",
                f"runner_net_errors_total {m['net_errors_total']}",
                f"runner_net_drops_total {m['net_drops_total']}",
                f'runner_up{{version="{APP_VERSION}"}} 1',
            ]
            self.send_body(("\n".join(lines) + "\n").encode(),
                           "text/plain; version=0.0.4; charset=utf-8")
        elif u.path in ("/api/export.csv", "/api/export.json"):
            if not auth_ok(self.headers, u.query):
                self.send_body(b'{"error":"unauthorized"}',
                               "application/json", status=401)
                return
            with lock:
                c = db(); sync_jobs(c)
                rows = [dict(r) for r in c.execute(
                    "SELECT * FROM jobs ORDER BY start")]
                c.close()
            if u.path.endswith(".csv"):
                buf = io.StringIO()
                fields = list(rows[0].keys()) if rows else ["id", "workflow", "start"]
                w = csv.DictWriter(buf, fieldnames=fields)
                w.writeheader()
                for r in rows:
                    w.writerow({k: csv_safe(v) for k, v in r.items()})
                self.send_body(buf.getvalue().encode(),
                               "text/csv; charset=utf-8",
                               {"Content-Disposition":
                                "attachment; filename=runner-jobs.csv"})
            else:
                self.send_body(json.dumps(rows, ensure_ascii=False).encode(),
                               "application/json; charset=utf-8",
                               {"Content-Disposition":
                                "attachment; filename=runner-jobs.json"})
        elif u.path in STATIC:
            body, ctype, etag = STATIC[u.path]
            self.send_body(body, ctype, cache="public, max-age=300, "
                           "stale-while-revalidate=86400", etag=etag)
        else:
            self.send_body(b'{"error":"not_found"}',
                           "application/json; charset=utf-8", status=404)


def idle_watchdog():
    while True:
        time.sleep(10)
        if time.time() - last_req > IDLE_EXIT:
            os._exit(0)


if __name__ == "__main__":
    # Idle exit is for systemd socket activation (scale-to-zero) only;
    # RUNNER_IDLE_EXIT=0 disables it (Docker/macOS/Windows runs).
    if IDLE_EXIT > 0 and os.environ.get("LISTEN_FDS"):
        threading.Thread(target=idle_watchdog, daemon=True).start()
    if os.environ.get("LISTEN_FDS"):
        sock = socket.fromfd(3, socket.AF_INET, socket.SOCK_STREAM)
        srv = ThreadingHTTPServer(("0.0.0.0", 80), H, bind_and_activate=False)
        srv.socket = sock
        srv.server_bind = lambda: None
        srv.serve_forever()
    else:
        port = int(os.environ.get("RUNNER_PORT", "8080"))
        ThreadingHTTPServer(("0.0.0.0", port), H).serve_forever()
