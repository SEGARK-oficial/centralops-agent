#!/bin/sh
set -e
# Fora da lista de arquivos do pacote: o registro altera este arquivo, e o dpkg
# perguntaria ao administrador qual versão manter.
env=/etc/centralops-agent/agent.env
if [ ! -e $env ]; then
  (umask 027 && cat >$env) <<'FIM'
# Preenchido por "centralops-agent enroll". Atrás de um proxy, tire o # antes do registro:
# HTTPS_PROXY=http://proxy.example.com:3128
FIM
  chgrp centralops-agent $env
fi
# Só aumenta: quem já usa um valor maior fica com o dele. Em contêiner não há permissão.
rmem=/proc/sys/net/core/rmem_max
if [ "$(cat $rmem 2>/dev/null || echo 8388608)" -lt 8388608 ]; then
  (echo 8388608 >$rmem) 2>/dev/null || true
fi
if [ -d /run/systemd/system ]; then
  systemctl daemon-reload
  systemctl try-restart centralops-agent.service || true # atualização: só se já estava no ar
fi
if [ ! -s /etc/centralops-agent/token ]; then
  cat <<'FIM'

Falta registrar este servidor. Crie um agente na tela Agentes do CentralOps e rode:
  sudo centralops-agent enroll --url https://<endereço do CentralOps> --code <código>
  sudo systemctl enable --now centralops-agent

FIM
fi
