#!/bin/sh
set -e
[ ! -d /run/systemd/system ] || systemctl daemon-reload || true
# Só o "apt purge" apaga a credencial e a fila. No rpm elas ficam até alguém apagar.
if [ "$1" = purge ]; then
  rm -rf /var/lib/centralops-agent
  rm -f /etc/centralops-agent/token /etc/centralops-agent/agent.env
  rmdir /etc/centralops-agent 2>/dev/null || true
fi
