#!/bin/sh
set -e
# Remoção: "remove" no deb, 0 no rpm. Na atualização o serviço continua no ar.
case "$1" in
  remove | 0) [ ! -d /run/systemd/system ] || systemctl disable --now centralops-agent.service || true ;;
esac
