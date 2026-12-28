# Self Runner Manager

A professional, webhook-fed manager for GitHub Actions **self-hosted
runners** — built for businesses, first customer ourselves. Bilingual
(EN/FA) live dashboard (BUSY/IDLE/OFFLINE, current job with PR/run links,
step checklist, queue with ETA, resources, traffic, analytics, SLOs,
capacity model, disk inventory), plus a fast **API v1** and **MCP server**
so agents see queue position/ETA and queue work instead of waiting for
the runner to go idle. Stdlib-only Python + SQLite, systemd socket
activation, scale-to-zero.

**Persian README:** [README.fa.md](README.fa.md)

## Features

- **Live runner banner** — BUSY / IDLE / OFFLINE / UNKNOWN, current workflow
  + job, branch, event, start time (Tehran), elapsed timer, queued runs,
  **current step (x/y) and a median-based ETA** from similar past jobs.
  PR number/title links straight to that PR; run links to the exact run page.
  Historical and longest-job rows link to their PR/run too.
- **Resources** — CPU / RAM / swap / disk gauges with sparklines, per-core
  CPU, runner listener/worker processes, disk I/O, PSI pressure, CPU temp,
  resource history (1h / 24h / 7d / 30d, gap-aware charts), live network
  rate, disk breakdown treemap.
- **Health score + alerts** — offline runner, disk/RAM/swap pressure, load,
  quota projection, long queue waits and failure spikes, computed
  server-side and shown bilingually.
- **Machine-readable** — `/healthz` and Prometheus `/api/metrics` alongside
  `/api/status`; gzip + ETag on responses; multi-repo support
  (`RUNNER_REPO=owner/a,owner/b`).
- **Traffic** — cumulative usage vs quota (default 5 TB / 30 days), daily burn,
  30-day forecast cone, quota run-out estimate.
- **Job analytics** — per-workflow minutes/average/p95/success, heatmap
  (hour × weekday), 12-week calendar, donuts, stacked daily minutes,
  timeline, duration histogram + scatter with p50/p95, Sankey flow,
  treemaps, radar, box plots, cumulative mountain, radial clock, 3D bars,
  today-vs-yesterday, CPU×duration correlation, auto insights.
- **Export** — CSV / JSON of job history, chart PNG export, print report.
- **Bilingual** — English is the main/default language; Persian (فارسی) is
  fully available via the language switcher (choice persists, RTL for fa).
  All UI strings live in two files: [`lang/en.js`](lang/en.js) and
  [`lang/fa.js`](lang/fa.js) — keys stay in sync, no hardcoded UI text.
- **Scale-to-zero** — systemd socket activation: with no visitor there is
  **no process at all** (zero RAM/CPU, the whole server stays free for CI).
  First visit wakes it in ~1s; it exits after 120s idle. While open it uses
  ~25–35 MB RAM at low priority. Resource samples are recorded only while
  the page is open — no fabricated data, ever.
- **Stdlib only** — one Python file (`app.py`), SQLite for history, no
  libraries, no build step. GitHub API responses are cached 12s in-process
  and only fetched while the page is being viewed.

## Accuracy (v2)

Numbers are only useful if they are true, so v2 fixes the quiet lies:

- CPU/network rates state their **measurement window**; the first request
  after wake-up takes a short real sample instead of reporting 0%.
- Traffic counts **physical interfaces only** (tunnels/bridges/veth would
  double-count the same bytes) and survives counter resets per direction.
- Job minutes are **split across the hours/days they actually ran in**;
  success % excludes cancelled/unknown from the denominator; busy % is the
  union of job intervals (never above 100).
- A queued run is labelled **"for this runner"** only when a queued job's
  labels are a subset of this runner's labels (GitHub jobs API); queue wait
  times are shown. When GitHub is unreachable the page says so and marks
  the data as local-only instead of guessing.
- Disk % is df-style (reserved blocks excluded); sizes use honest binary
  units (GiB/TiB — a 5 TB quota displays as 4.5 TiB); the runner version
  comes from the listener assembly, not the runner name.
- Worker logs are parsed once and cached by mtime/size; samples are
  bucket-averaged server-side for long ranges; charts break at sample
  gaps instead of drawing fake lines across them.
- Unit tests cover the accuracy logic (`python3 -m unittest discover -s tests`)
  and CI runs them plus JS syntax and EN/FA key-sync checks.

## Wave 3

- **Rotation-proof repo discovery** — the runner rotates between repos, so
  live state checks the configured repos *plus* where the runner actually
  is (running job's repo and recent history), instead of reporting
  "runner not found" after a rotation.
- **Step checklist** with per-step durations, **queue ETA** (when a new job
  would start), **failure classification** (timeout/disk/network/build/
  test/… from the first error line), **workflow regression flags**
  (7-day median vs previous 7 days), **hosted-equivalent cost saved**
  estimate, busy-% last 7 days.
- CPU **steal/iowait**, inode %, network errors/drops, per-interface rates,
  clock skew vs GitHub.
- API: `/api/summary`, `/api/jobs` (filter/paginate), `/api/backup.db`,
  PWA manifest; optional token auth for export/metrics/backup
  (`RUNNER_AUTH_TOKEN_FILE`).

## Wave 4

Runner **fleet view** (every runner in the checked repos, grouped by
host — `host-<name>` label, else the prefix before `-runner`; parallel
capacity and queue ETAs count distinct eligible hosts, never
registrations, and the capacity model scales with the measured online
host count), **runner update
check** against the latest actions/runner release, **slowest steps**
history (observed step durations persisted), **disk-full forecast** from
the sample trend, **duration outliers** (MAD-based), CSP header,
`/api/openapi.json` and `/api/selftest`.

Future work is planned as 40 scoped, quality-gated waves in
[`WAVES.md`](WAVES.md) — capability and accuracy per wave, never
lines-of-code padding.

## API, Webhooks & MCP (for agents and businesses)

The runner is a product: other agents and businesses must read its state
**fast**, without polling GitHub. GitHub webhooks push state in; a small
API and an MCP server serve it out. Scale-to-zero still holds — a webhook
or API call wakes the app, idle exits it.

### Webhook (inbound, async)

`POST /api/webhook/github` — HMAC-SHA256 verified
(`X-Hub-Signature-256`, secret in `RUNNER_WEBHOOK_SECRET_FILE`, fail-closed),
deduplicated by delivery id, answers **202** immediately after recording
state. No GitHub API calls in the handler. Subscribe repos to
`workflow_job`, `workflow_run`, `pull_request`, `ping`. Queue state is a
state machine (`queued → in_progress → completed`) keyed by job id.

### API v1 (outbound, API-key auth)

Header `X-API-Key: <key>` (or `Authorization: Bearer <key>`); key in
`RUNNER_API_KEY_FILE`, fail-closed unless `RUNNER_API_ALLOW_OPEN=1`.

| Endpoint | Returns |
|---|---|
| `GET /api/v1/status` | busy/idle, current job, queue depth, next ETA, server CPU/RAM/disk/traffic, totals, webhook freshness |
| `GET /api/v1/queue` | running job (elapsed, ETA finish) + queued jobs (position, wait, ETA start/finish, labels, PR) + PR grouping |
| `GET /api/v1/prs` | PRs in flight with queued/running counts and ETA to green |
| `GET /api/v1/events?limit=20` | recent webhook events |
| `GET /api/v1/health` | liveness + status payload |

ETAs use each workflow's median duration from local history and are
labelled with their basis. Work should be **queued, not waited on**:
read `/api/v1/queue`, see position and ETA, and let the runner drain it.

### MCP server

`mcp_server.py` (stdio, stdlib-only) exposes `runner_status`,
`runner_queue`, `runner_prs`, `runner_events`, `runner_health`:

```json
{"mcpServers": {"self-runner-manager": {
  "command": "python3", "args": ["/path/to/mcp_server.py"],
  "env": {"RUNNER_API_BASE": "https://runner.example.com",
          "RUNNER_API_KEY": "<your key>"}}}}
```

### Disk, versions, cleanup (wave 16)

`GET /api/v1/disk` — precise inventory of every cache/toolchain/work dir
(bytes, why it exists, cleanup class `safe_now` / `on_repo_switch` /
`keep`, top reason the disk fills). `GET /api/v1/versions` — exact
runner/app/OS/kernel/tool versions. `GET /api/v1/cleanup-plan` —
reclaimable bytes now vs on repo switch, itemised. MCP mirrors these as
`runner_disk`, `runner_versions`, `runner_cleanup_plan`.

**Repo-switch policy:** when a repo's work finishes and the next repo
arrives, clean the previous repo's caches once
(`scripts/runner-repo-switch-clean.sh <prev-repo>`, dry-run default,
refuses under a running job): trivy DB, per-repo cargo target/npm,
`_work` checkouts, apt/journal, docker dangling images. Keep toolchains.
No daily prune timers. The 19GB disk fills because caches from every
repo accumulate; switching without cleaning is the bug.

### Analysis + performance (waves 17–18)

`GET /api/v1/analysis` / MCP `runner_analysis`: one-call precise summary —
queue, 24h/7d success + median + p95 + throughput, per-workflow 30d
precision, slowest steps, failure categories, disk days-to-full, and
action verdicts. Every v1 response carries `_server_ms` + `_server_ts`;
MCP adds `_meta.fetch_ms`.

Measured server time (live, 2026-12-25): queue **1.2ms**, disk/versions
**1.2ms**, analysis **12ms**, status **15ms** warm. Dashboard
`/api/status` uses stale-while-revalidate (8s fresh, stale served
instantly, one background rebuild), the last body is persisted so the
first paint after a scale-to-zero wake is instant (wake 1.24s end-to-end
vs 4.9s cold compute), step-history backfill runs off the request path,
JSON is compact + gzip + ETag. Webhook intake answers 202 in ~40ms with
zero GitHub calls; queue ETA basis is workflow median duration.

## How it works

```
browser ──► systemd socket (:80) ──► app.py (starts on first connection)
                                        ├─ /            index.html + i18n.js + lang/*.js
                                        ├─ /api/status  metrics + jobs + live GitHub state
                                        └─ SQLite       jobs / samples history
app.py reads the runner's local Worker logs (_diag) for job history and the
GitHub API (token from a mode-600 file) for live busy/queue/PR data.
```

API v1 filters: `queue?repo=owner/repo`, `prs?repo=`, `events?event=&repo=&limit=`, `analysis?sections=queue,verdict`. Responses carry `ETag` (send `If-None-Match` for 304), `X-RateLimit-Remaining` (240/min per key) and `X-Request-Id`. MCP v4 adds `resources/list|read` (`runner://status|queue|analysis|disk`), `prompts/list|get` (`queue-work`, `disk-check`), read-only annotations, output schemas and `structuredContent`.

## Releases & platforms

Every release publishes per-platform bundles plus a multi-arch Docker
image, so any runner — 2 cores or 16, 4GB RAM or 64GB — can use it:

| Platform | Bundle | Service integration |
|---|---|---|
| Linux amd64 / arm64 | `...-linux-amd64.tar.gz` / `...-linux-arm64.tar.gz` | systemd socket activation (scale-to-zero) via `install.sh` |
| macOS arm64 / x64 | `...-macos-arm64.tar.gz` / `...-macos-x64.tar.gz` | `run.sh`, or launchd |
| Windows x64 | `...-windows-x64.tar.gz` | `run.bat`, or NSSM service |
| Docker | `ghcr.io/opselon/self-runner-manager:latest` | `docker run -p 8080:8080 -v srm-data:/data -e RUNNER_REPO=your-org/your-repo ghcr.io/opselon/self-runner-manager` |

The app is stdlib-only Python 3.10+; bundles differ only in launcher.
Configuration is fully env-driven (`config.example.env`): repos, runner
name/dir, quota, timezone offset, SLO target, cost rates — nothing is
hardcoded to one server. Checksums in `SHA256SUMS.txt` per release.

## Install

On the runner server, as root:

```sh
git clone https://github.com/Opselon/self-runner-manager.git
cd self-runner-manager
sudo ./install.sh
# GitHub token (repo scope, read-only is enough for runner/run status):
sudo install -m 600 -o runner-status /dev/stdin /etc/runner-status/token <<< "YOUR_TOKEN"
```

Then point your domain/reverse proxy at the server's port 80 (or change
`ListenStream` in `systemd/runner-status.socket`).

## Configuration

All settings are environment variables — see
[`config.example.env`](config.example.env): repo, runner name, token file,
DB path, runner dirs, traffic quota, idle-exit seconds.
**Secrets are never committed**: the token lives only in the mode-600 token
file on the server; `.gitignore` excludes token/DB/env files.

## Languages

| File | Language |
|---|---|
| `lang/en.js` | English (main / default) |
| `lang/fa.js` | Persian — فارسی (RTL) |

To add a language: copy `lang/en.js`, translate every value, register it in
`i18n.js`.

## License

MIT
