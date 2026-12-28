# Wave roadmap — 40 waves, quality-gated

Rule for every wave: **real capability + accuracy + tests + live verification**.
Lines of code are an outcome, never a target — padding this app with
generated bulk would slow the 2-core runner it monitors, break
scale-to-zero economics, and bury the logic that must stay auditable.
Each wave ships only when: unit tests pass, CI is green, the live page is
verified against real runner data, and EN/FA strings stay in sync.

Done: v1 bilingual status · v2 accuracy/power · v3 rotation-proof
discovery, steps, queue ETA, failure reasons, regression, cost ·
v3.1 effective runner name · v4 fleet, update check, slowest steps,
disk forecast, outliers, OpenAPI/selftest · v5 step backfill ·
v6 duration reconciliation · v7 alert history · v8 live snapshots ·
v9 SLOs · v10 capacity model · v11 job traffic · v12 cache effectiveness ·
v13 webhook receiver · v14 API v1 + key auth · v15 MCP server
(wave 21 webhook pulled forward on owner order) · v16 disk/versions/
cleanup-plan + MCP v2 + repo-switch cache policy · v17 analysis API +
MCP v3 · v18 performance (SWR status cache, persisted wake paint).

| Wave | Scope |
|---|---|
| 5 ✅ | Step-history backfill from GitHub jobs API for recent completed runs |
| 6 ✅ | Job duration reconciliation: GitHub job time vs local Worker-log time |
| 7 ✅ | Alert history timeline (transitions recorded, shown in UI) |
| 8 ✅ | Live snapshots history: queue wait / busy sampled while page open |
| 9 ✅ | Workflow SLOs: success target, error budget burn |
| 10 ✅ | Capacity model: when a second runner pays off (queue wait p95) |
| 11 ✅ | Per-job traffic estimate from sample deltas during the job |
| 12 ✅ | Cache effectiveness: CI cache hit/size trend per workflow |
| 13 | Flaky-job detection: same workflow+PR fail→pass without code change |
| 14 | PR-level view: all runs of a PR, total CI time to green |
| 15 | Branch leaderboard: minutes, failure rate, queue wait by branch |
| 16 | Actor leaderboard: who/what triggers the most CI minutes |
| 17 | Schedule analysis: cron workflows, off-peak shifting suggestions |
| 18 | Runner label coverage matrix vs queued job labels |
| 19 | Ephemeral-runner mode support (JIT config awareness) |
| 20 | Multi-host fleet aggregation (several status instances, one page) |
| 21 ✅ | Webhook receiver (done early as v13) |
| 22 | Optional Telegram alert bridge (offline/disk/queue thresholds) |
| 23 | Signed webhook alerts (generic, HMAC) |
| 24 | Data export: Parquet/NDJSON + scheduled backup verification |
| 25 | Retention policies: downsample old samples, archive old jobs |
| 26 | Query API v2: time-range analytics endpoints |
| 27 | Chart annotations: deploys/restarts/rotations on timelines |
| 28 | Compare periods UI: this week vs last week, any metric |
| 29 | Accessibility pass: keyboard nav, ARIA, contrast, reduced motion |
| 30 | Mobile PWA install + offline shell + push-ready manifest |
| 31 | i18n: third language pack + pluralisation rules |
| 32 | Theming: custom accent, density, chart palette choices |
| 33 | Embeddable badge SVG (runner status for READMEs) |
| 34 | Public read-only mode vs admin mode split |
| 35 | Audit log for admin actions |
| 36 | Config UI with validation (no SSH needed for common settings) |
| 37 | Self-update check + one-click upgrade with rollback |
| 38 | Plugin hooks: custom metric collectors (shell/HTTP) |
| 39 | Anomaly detection v2: seasonal baselines per workflow |
| 40 | Forecast suite: queue, disk, traffic, cost — 30/90-day cones |
| 41 | Final hardening: load test, fuzz parsers, security review, docs |
| 42 | v10 release: migration guide, screenshots, announcement README |
| 43 | Post-release: feedback fixes and performance budget enforcement |
| 44 | Long-term: archive mode for retired runners (read-only history) |

- v23 fleet: aggregate capacity (hosts*24 h/day), add-node onboarding, MCP fleet/capacity, fleet UI search/filter/sort.
