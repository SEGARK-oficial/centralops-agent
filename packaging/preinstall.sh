#!/bin/sh
# Antes de copiar os arquivos: eles pertencem ao grupo criado aqui.
set -e
nologin=/usr/sbin/nologin
[ -x "$nologin" ] || nologin=/sbin/nologin
getent group centralops-agent >/dev/null || groupadd --system centralops-agent
getent passwd centralops-agent >/dev/null || useradd --system --gid centralops-agent \
  --no-create-home --home-dir /var/lib/centralops-agent --shell "$nologin" centralops-agent
