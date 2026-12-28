#!/usr/bin/env python3
"""Add a runner node to the fleet (idempotent, 1 -> 100 nodes).

Two halves, both safe to re-run:

1. On the HUB: register the node in hosts.json and create its
   dedicated read-only key file (mode 600, value never printed):

     python3 scripts/add-node.py register \
       --hosts-file /etc/runner-status/hosts.json \
       --name node-b --label "Node B" \
       --metrics-url http://node-b.example.com:18080/api/v1/host-metrics \
       --key-file /etc/runner-status/node-b-api-key \
       --city "City, Country" --provider Provider --role CI

   Re-running updates the same entry in place; the key file is
   created once and never overwritten. The hub re-reads hosts.json
   on every poll, so no restart is needed. The node appears in the
   UI/API/MCP only while its agent answers (active-only), and every
   aggregate (capacity hours, cores, RAM, disk, queue) includes it
   automatically.

2. On the NODE: install the read-only host-metrics agent (this same
   app, agent mode) as a systemd service:

     sudo python3 scripts/add-node.py agent \
       --app /opt/runner-status/app.py --port 18080 \
       --key-file /etc/runner-status/api-key --name node-b

   Copy the hub-generated key value into the node's key file through
   your secret channel (never chat/git). Restrict the agent port to
   the hub's IP in your firewall; the key is read-only metrics only.
"""
import argparse
import json
import os
import secrets
import sys


def register(args):
    hosts = []
    if os.path.exists(args.hosts_file):
        with open(args.hosts_file) as f:
            data = json.load(f)
        hosts = data.get("hosts", []) if isinstance(data, dict) else data
    entry = {"name": args.name, "label": args.label or args.name,
             "metrics_url": args.metrics_url, "key_file": args.key_file,
             "stale_after_s": args.stale_after_s,
             "disk_paths": [{"label": "root", "path": "/"}]}
    for k in ("city", "provider", "role", "flag"):
        if getattr(args, k):
            entry[k] = getattr(args, k)
    for i, h in enumerate(hosts):
        if h.get("name") == args.name:
            hosts[i] = {**h, **entry}
            break
    else:
        hosts.append(entry)
    tmp = args.hosts_file + ".tmp"
    with open(tmp, "w") as f:
        json.dump({"hosts": hosts}, f, indent=2, ensure_ascii=False)
    os.replace(tmp, args.hosts_file)
    if not os.path.exists(args.key_file):
        fd = os.open(args.key_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                     0o600)
        with os.fdopen(fd, "w") as f:
            f.write(secrets.token_urlsafe(32) + "\n")
        print(f"key created: {args.key_file} (600, value not printed)")
    else:
        print(f"key exists, kept: {args.key_file}")
    print(f"registered {args.name} in {args.hosts_file} "
          f"({len(hosts)} hosts); hub picks it up on next poll, "
          "no restart. Node shows only while its agent answers.")


def agent(args):
    unit = f"""[Unit]
Description=Self Runner Manager host-metrics agent (read-only)
After=network.target
[Service]
ExecStart=/usr/bin/python3 {args.app}
Environment=RUNNER_PORT={args.port}
Environment=RUNNER_API_KEY_FILE={args.key_file}
Environment=RUNNER_HOST_NAME={args.name}
Environment=RUNNER_IDLE_EXIT=0
User={args.user}
Nice=10
NoNewPrivileges=yes
PrivateTmp=yes
ProtectSystem=strict
[Install]
WantedBy=multi-user.target
"""
    path = "/etc/systemd/system/runner-status-agent.service"
    with open(path, "w") as f:
        f.write(unit)
    print(f"wrote {path}")
    print("next: systemctl daemon-reload && "
          "systemctl enable --now runner-status-agent")
    print(f"firewall: allow tcp/{args.port} from the hub IP only; "
          f"put the hub key value in {args.key_file} (600).")


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("register", help="hub side: hosts.json + key")
    r.add_argument("--hosts-file", required=True)
    r.add_argument("--name", required=True)
    r.add_argument("--label", default="")
    r.add_argument("--metrics-url", required=True)
    r.add_argument("--key-file", required=True)
    r.add_argument("--city", default="")
    r.add_argument("--provider", default="")
    r.add_argument("--role", default="")
    r.add_argument("--flag", default="")
    r.add_argument("--stale-after-s", type=int, default=300)
    r.set_defaults(fn=register)
    a = sub.add_parser("agent", help="node side: systemd agent unit")
    a.add_argument("--app", default="/opt/runner-status/app.py")
    a.add_argument("--port", type=int, default=18080)
    a.add_argument("--key-file", default="/etc/runner-status/api-key")
    a.add_argument("--name", required=True)
    a.add_argument("--user", default="runner-status")
    a.set_defaults(fn=agent)
    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
