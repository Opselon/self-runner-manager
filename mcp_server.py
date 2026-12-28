#!/usr/bin/env python3
"""Self Runner Manager MCP server (stdio, JSON-RPC 2.0, stdlib only).

Gives agents instant runner truth without GitHub polling: status, queue
with per-job ETA, PRs in flight, recent webhook events, jobs history.

Env:
  RUNNER_API_BASE  default http://127.0.0.1 (your instance URL)
  RUNNER_API_KEY   API key for /api/v1/* (required by the server)

MCP client config:
  {"mcpServers": {"self-runner-manager": {
      "command": "python3", "args": ["/path/to/mcp_server.py"],
      "env": {"RUNNER_API_BASE": "http://127.0.0.1",
              "RUNNER_API_KEY": "<your key>"}}}}
"""
import json
import os
import sys
import time
import urllib.request

BASE = os.environ.get("RUNNER_API_BASE", "http://127.0.0.1").rstrip("/")
KEY = os.environ.get("RUNNER_API_KEY", "")
if not KEY:
    for _p in (os.environ.get("RUNNER_API_KEY_FILE", ""),
               os.path.expanduser("~/.config/self-runner-manager/api-key"),
               "/etc/runner-status/api-key"):
        try:
            KEY = open(_p).read().strip()
            if KEY:
                break
        except OSError:
            pass

TOOLS = [
    {"name": "runner_status",
     "description": "Fast runner status: busy/idle, current job, queue depth, "
                    "next ETA, server CPU/RAM/disk, totals. Webhook-fed, "
                    "no GitHub polling.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_queue",
     "description": "Precise queue: running job with ETA to finish, queued "
                    "jobs with position, wait time, ETA to start/finish "
                    "(workflow-median based), grouped PRs.",
     "inputSchema": {"type": "object", "properties": {
         "repo": {"type": "string",
                  "description": "filter to owner/repo"}}}},
    {"name": "runner_prs",
     "description": "PRs currently in flight on the runner with queued/"
                    "running job counts and ETA to green.",
     "inputSchema": {"type": "object", "properties": {
         "repo": {"type": "string",
                  "description": "filter to owner/repo"}}}},
    {"name": "runner_events",
     "description": "Recent GitHub webhook events received by the runner "
                    "manager (workflow_job/run, pull_request, ping).",
     "inputSchema": {"type": "object", "properties": {
         "limit": {"type": "integer", "default": 20, "maximum": 100}}}},
    {"name": "runner_disk",
     "description": "Precise disk inventory: every cache/toolchain/work "
                    "dir with bytes, why it exists, cleanup class "
                    "(safe_now/on_repo_switch/keep), top reason disk fills.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_versions",
     "description": "Exact installed versions: runner agent, app, OS, "
                    "kernel, python/git/docker/node/npm/rustc/cargo/go.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_cleanup_plan",
     "description": "Reclaimable bytes now vs on repo switch, itemised "
                    "with reasons and the cleanup policy. Plan only.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_analysis",
     "description": "Precise analytic summary in one fast call: queue, "
                    "24h/7d success+median+p95+throughput, per-workflow "
                    "30d precision, slowest steps, failure categories, "
                    "disk + days-to-full, action verdicts.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_summary",
     "description": "One-call summary: state, queue depth, PRs, 24h "
                    "success/median/p95, disk, action verdicts.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_jobs",
     "description": "Job history with filters and cursor pagination "
                    "(next_before).",
     "inputSchema": {"type": "object", "properties": {
         "repo": {"type": "string"}, "result": {"type": "string",
                  "enum": ["Succeeded", "Failed"]},
         "workflow": {"type": "string"},
         "limit": {"type": "integer", "default": 50, "maximum": 200},
         "before": {"type": "integer"}}}},
    {"name": "runner_workflows",
     "description": "Per-workflow n/success/median/p95/total minutes "
                    "over N days.",
     "inputSchema": {"type": "object", "properties": {
         "days": {"type": "integer", "default": 30, "maximum": 90}}}},
    {"name": "runner_scale_to_zero",
     "description": "60 deep scale-to-zero factors (idle/wake/cpu/"
                    "memory/disk/state), measured, optional category filter.",
     "inputSchema": {"type": "object", "properties": {
         "category": {"type": "string",
                      "enum": ["idle", "wake", "cpu", "memory",
                               "disk", "state"]}}}},
    {"name": "runner_hosts",
     "description": "Multi-host view: every server (local + registry "
                    "remotes) in identical form — CPU/RAM/swap/disk/"
                    "load/uptime/traffic, registrations online/busy/"
                    "idle, current job per registration (repo/PR/"
                    "workflow/elapsed/ETA), queue eligible per host.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_fleet",
     "description": "Fleet aggregate across ACTIVE hosts only "
                    "(unavailable hosts excluded): capacity_hours_24h "
                    "= active_hosts*24, summed cores/RAM/swap/disk, "
                    "weighted CPU/RAM/disk %, busy/idle hosts and "
                    "registrations, queue depth/drain slots, plus "
                    "per-host breakdown. Optional host=<name> narrows "
                    "to one host.",
     "inputSchema": {"type": "object", "properties": {
         "host": {"type": "string"}}}},
    {"name": "runner_capacity",
     "description": "Capacity only: active hosts, capacity hours/day "
                    "(hosts*24), core-hours/day, idle registrations "
                    "(drain slots), queue depth. Use before queueing "
                    "work to size parallelism.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_health",
     "description": "Health view: same payload as runner_status, for "
                    "liveness checks before queueing work.",
     "inputSchema": {"type": "object", "properties": {}}},
]

for _t in TOOLS:
    _t["annotations"] = {"readOnlyHint": True, "destructiveHint": False,
                         "idempotentHint": True, "openWorldHint": False}
    _t["outputSchema"] = {"type": "object"}

RESOURCES = [
    {"uri": "runner://status", "name": "Runner status",
     "mimeType": "application/json"},
    {"uri": "runner://queue", "name": "Runner queue with ETA",
     "mimeType": "application/json"},
    {"uri": "runner://analysis", "name": "Runner analysis",
     "mimeType": "application/json"},
    {"uri": "runner://disk", "name": "Disk inventory",
     "mimeType": "application/json"},
    {"uri": "runner://hosts", "name": "Multi-host resources + jobs",
     "mimeType": "application/json"},
    {"uri": "runner://fleet", "name": "Fleet aggregate + hosts",
     "mimeType": "application/json"},
]
PROMPTS = [
    {"name": "queue-work",
     "description": "Decide whether to queue CI work now: read analysis "
                    "+ queue, never wait for idle.",
     "arguments": [{"name": "repo", "required": False}]},
    {"name": "disk-check",
     "description": "Check disk pressure and the safe cleanup plan "
                    "before a big build.",
     "arguments": []},
]

DEBUG_CHECKS = ['db_integrity', 'db_wal_mode', 'db_size', 'jobs_count', 'samples_count', 'queue_count', 'events_count', 'last_webhook_age', 'last_job_age', 'runner_dir_exists', 'diag_dir_exists', 'token_file_exists', 'api_key_file_exists', 'webhook_secret_exists', 'config_repos', 'effective_runner', 'idle_exit', 'socket_activation', 'process_rss', 'process_threads', 'open_fds', 'load1', 'disk_pct', 'disk_free', 'db_wal_bytes', 'analysis_cache_age', 'metrics_cache_age', 'disk_cache_age', 'status_cache_present', 'rate_limit_window', 'github_token_present', 'version', 'python_version', 'hostname', 'uptime_s', 'cpu_cores', 'repos_checked', 'queue_depth', 'running_count', 'prs_in_flight', 'success_24h', 'failed_24h', 'median_24h', 'p95_24h', 'throughput_24h', 'disk_top_reason', 'cleanup_reclaimable', 'versions_runner', 'health_inputs', 'scale_factor_count']
for _n in DEBUG_CHECKS:
    TOOLS.append({"name": "debug_" + _n,
                  "description": f"Debug check: {_n} (live, read-only).",
                  "inputSchema": {"type": "object", "properties": {}}})

for _t in TOOLS:  # debug tools annotations
    _t.setdefault("annotations", {"readOnlyHint": True,
                                  "destructiveHint": False,
                                  "idempotentHint": True,
                                  "openWorldHint": False})
    _t.setdefault("outputSchema", {"type": "object"})

ROUTES = {"runner_status": "/api/v1/status",
          "runner_queue": "/api/v1/queue",
          "runner_prs": "/api/v1/prs",
          "runner_health": "/api/v1/health",
          "runner_disk": "/api/v1/disk",
          "runner_versions": "/api/v1/versions",
          "runner_cleanup_plan": "/api/v1/cleanup-plan",
          "runner_analysis": "/api/v1/analysis",
          "runner_summary": "/api/v1/summary",
          "runner_jobs": "/api/v1/jobs",
          "runner_workflows": "/api/v1/workflows",
          "runner_scale_to_zero": "/api/v1/scale-to-zero",
          "runner_hosts": "/api/v1/hosts",
          "runner_fleet": "/api/v1/fleet"}


def fetch(path):
    req = urllib.request.Request(BASE + path, headers={
        "X-API-Key": KEY, "Accept": "application/json",
        "User-Agent": "self-runner-manager-mcp/1.0"})
    last = None
    timeout = float(os.environ.get("RUNNER_API_TIMEOUT", "60"))
    for attempt in range(3):
        try:
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read())
        except Exception as e:  # scale-to-zero wake / transient close
            last = e
            time.sleep(0.4 * (attempt + 1))
    raise last


def call_tool(name, args):
    if name in ("runner_queue", "runner_prs") and (args or {}).get("repo"):
        return fetch(ROUTES[name] + "?repo=" +
                     urllib.request.quote(str(args["repo"]), safe=""))
    if name == "runner_events":
        limit = max(1, min(100, int((args or {}).get("limit") or 20)))
        return fetch(f"/api/v1/events?limit={limit}")
    if name in ("runner_jobs", "runner_workflows", "runner_scale_to_zero"):
        args = args or {}
        qs = "&".join(f"{k}={urllib.request.quote(str(v), safe='')}"
                      for k, v in args.items() if v not in (None, ""))
        return fetch(ROUTES[name] + ("?" + qs if qs else ""))
    if name == "runner_fleet" and (args or {}).get("host"):
        return fetch("/api/v1/fleet?host=" +
                     urllib.request.quote(str(args["host"]), safe=""))
    if name == "runner_capacity":
        data = fetch("/api/v1/fleet?aggregate=1")
        agg = data.get("aggregate") or {}
        return {"ts": data.get("ts"),
                **{k: agg.get(k) for k in (
                    "active_hosts", "capacity_hours_24h",
                    "capacity_core_hours_24h", "cpu_cores_total",
                    "idle_registrations", "busy_registrations",
                    "queue_depth", "drain_slots", "host_names")}}
    if name.startswith("debug_"):
        return fetch("/api/v1/debug/" + name[6:])
    if name in ROUTES:
        return fetch(ROUTES[name])
    raise ValueError(f"unknown tool {name}")


def handle(req):
    """One JSON-RPC request dict -> response dict or None (notification)."""
    method = req.get("method") or ""
    rid = req.get("id")
    if method == "initialize":
        result = {"protocolVersion": "2024-11-05",
                  "capabilities": {"tools": {}, "resources": {},
                                   "prompts": {}},
                  "serverInfo": {"name": "self-runner-manager",
                                 "version": "8.0.0"}}
    elif method == "tools/list":
        result = {"tools": TOOLS}
    elif method == "tools/call":
        params = req.get("params") or {}
        try:
            t0 = time.time()
            data = call_tool(params.get("name") or "",
                             params.get("arguments") or {})
            if isinstance(data, dict):
                data["_meta"] = {
                    "tool": params.get("name"),
                    "fetch_ms": round((time.time() - t0) * 1000),
                    "source": "webhook-fed API, no GitHub poll"}
            result = {"content": [{"type": "text",
                                   "text": json.dumps(data, ensure_ascii=False)}],
                      "structuredContent": data if isinstance(data, dict) else {},
                      "isError": False}
        except Exception as e:
            result = {"content": [{"type": "text",
                                   "text": f"error: {type(e).__name__}: {e}"}],
                      "isError": True}
    elif method == "resources/list":
        result = {"resources": RESOURCES}
    elif method == "resources/read":
        uri = (req.get("params") or {}).get("uri") or ""
        tool = {"runner://status": "runner_status",
                "runner://queue": "runner_queue",
                "runner://analysis": "runner_analysis",
                "runner://disk": "runner_disk",
                "runner://hosts": "runner_hosts",
                "runner://fleet": "runner_fleet"}.get(uri)
        if not tool:
            return {"jsonrpc": "2.0", "id": rid, "error": {
                "code": -32602, "message": f"unknown resource {uri}"}}
        try:
            data = call_tool(tool, {})
            result = {"contents": [{"uri": uri,
                                    "mimeType": "application/json",
                                    "text": json.dumps(data, ensure_ascii=False)}]}
        except Exception as e:
            result = {"contents": [{"uri": uri, "mimeType": "text/plain",
                                    "text": f"error: {e}"}]}
    elif method == "prompts/list":
        result = {"prompts": PROMPTS}
    elif method == "prompts/get":
        name = (req.get("params") or {}).get("name") or ""
        repo = ((req.get("params") or {}).get("arguments") or {}).get("repo", "")
        texts = {
            "queue-work": "Call runner_analysis then runner_queue"
                          + (f" for repo {repo}" if repo else "")
                          + ". Queue the work now with its ETA; never wait "
                            "for the runner to go idle.",
            "disk-check": "Call runner_disk and runner_cleanup_plan. "
                          "Report top reason, reclaimable now vs on repo "
                          "switch; never delete toolchains or a queued "
                          "repo's cache."}
        if name not in texts:
            return {"jsonrpc": "2.0", "id": rid, "error": {
                "code": -32602, "message": f"unknown prompt {name}"}}
        result = {"description": name, "messages": [{
            "role": "user",
            "content": {"type": "text", "text": texts[name]}}]}
    elif method == "ping":
        result = {}
    elif rid is None:
        return None
    else:
        return {"jsonrpc": "2.0", "id": rid,
                "error": {"code": -32601, "message": f"unknown method {method}"}}
    if rid is None:
        return None
    return {"jsonrpc": "2.0", "id": rid, "result": result}


def main():
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue
        resp = handle(req)
        if resp is not None:
            sys.stdout.write(json.dumps(resp) + "\n")
            sys.stdout.flush()


if __name__ == "__main__":
    main()
