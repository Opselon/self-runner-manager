#!/bin/sh
# Install Self Runner Manager on the runner server (run as root).
set -e
id runner-status >/dev/null 2>&1 || useradd --system --no-create-home runner-status
install -d /opt/runner-status/lang /var/lib/runner-status /etc/runner-status
install -m 644 app.py index.html i18n.js /opt/runner-status/
install -m 644 lang/en.js lang/fa.js /opt/runner-status/lang/
install -m 644 systemd/runner-status.socket systemd/runner-status.service /etc/systemd/system/
chown -R runner-status /var/lib/runner-status
# GitHub token: create /etc/runner-status/token yourself (mode 600, owner runner-status).
systemctl daemon-reload
systemctl enable runner-status.socket
systemctl restart runner-status.socket
echo "Installed. Put the GitHub token in /etc/runner-status/token (chmod 600)."
