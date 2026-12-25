#!/usr/bin/env python3
"""Self Runner Manager MCP server (stdio, JSON-RPC 2.0, stdlib only).

Gives agents instant runner truth without GitHub polling: status, queue
with per-job ETA, PRs in flight, recent webhook events, jobs history.

Env:
  RUNNER_API_BASE  default https://runner.zarvunoe.ir
  RUNNER_API_KEY   API key for /api/v1/* (required by the server)

MCP client config:
  {"mcpServers": {"self-runner-manager": {
      "command": "python3", "args": ["/path/to/mcp_server.py"],
      "env": {"RUNNER_API_BASE": "https://runner.zarvunoe.ir",
              "RUNNER_API_KEY": "<your key>"}}}}
"""
import json
import os
import sys
import time
import urllib.request

BASE = os.environ.get("RUNNER_API_BASE", "https://runner.zarvunoe.ir").rstrip("/")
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
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "runner_prs",
     "description": "PRs currently in flight on the runner with queued/"
                    "running job counts and ETA to green.",
     "inputSchema": {"type": "object", "properties": {}}},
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
    {"name": "runner_health",
     "description": "Health view: same payload as runner_status, for "
                    "liveness checks before queueing work.",
     "inputSchema": {"type": "object", "properties": {}}},
]

ROUTES = {"runner_status": "/api/v1/status",
          "runner_queue": "/api/v1/queue",
          "runner_prs": "/api/v1/prs",
          "runner_health": "/api/v1/health",
          "runner_disk": "/api/v1/disk",
          "runner_versions": "/api/v1/versions",
          "runner_cleanup_plan": "/api/v1/cleanup-plan",
          "runner_analysis": "/api/v1/analysis"}


def fetch(path):
    req = urllib.request.Request(BASE + path, headers={
        "X-API-Key": KEY, "Accept": "application/json",
        "User-Agent": "self-runner-manager-mcp/1.0"})
    last = None
    for _ in range(3):
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                return json.loads(r.read())
        except Exception as e:  # scale-to-zero wake / transient close
            last = e
    raise last


def call_tool(name, args):
    if name == "runner_events":
        limit = max(1, min(100, int((args or {}).get("limit") or 20)))
        return fetch(f"/api/v1/events?limit={limit}")
    if name in ROUTES:
        return fetch(ROUTES[name])
    raise ValueError(f"unknown tool {name}")


def handle(req):
    """One JSON-RPC request dict -> response dict or None (notification)."""
    method = req.get("method") or ""
    rid = req.get("id")
    if method == "initialize":
        result = {"protocolVersion": "2024-11-05",
                  "capabilities": {"tools": {}},
                  "serverInfo": {"name": "self-runner-manager",
                                 "version": "3.0.0"}}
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
                      "isError": False}
        except Exception as e:
            result = {"content": [{"type": "text",
                                   "text": f"error: {type(e).__name__}: {e}"}],
                      "isError": True}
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
