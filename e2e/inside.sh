#!/bin/bash
# Roda dentro do sistema de teste, como root. Ver run.sh.
set -euo pipefail
kind=$1 cfg=/etc/centralops-agent svc=centralops-agent
step() { echo "== $*"; }
die() { echo "FALHOU: $*" >&2; journalctl -u $svc --no-pager -n 40 >&2 || true; exit 1; }
until_ok() { local what=$1; shift; for _ in $(seq 60); do "$@" >/dev/null 2>&1 && return; sleep 0.5; done; die "$what"; }
pkg() { if [ "$kind" = deb ]; then apt-get install -y -qq "/e2e/$1.deb" 2>&1; else dnf install -y "/e2e/$1.rpm" 2>&1; fi; }
last() { tail -1 /tmp/servidor.log; }
field() { last | sed -nE "s/.*\"$1\":\"?([^,\"}]*).*/\1/p"; }
is() { [ "$(field "$1")" = "$2" ]; }
server() {
  nohup /e2e/bench servidor -ca /tmp/ca.pem -host localhost >>/tmp/servidor.log 2>/tmp/servidor.err &
  srv=$!; sleep 1
}

step "instala sem ligar nada"
pkg antigo >/tmp/e || die "instalação: $(cat /tmp/e)"
grep -q "centralops-agent enroll" /tmp/e || die "a instalação não diz o próximo passo: $(cat /tmp/e)"
systemctl is-active -q $svc && die "o serviço subiu sem registro"
systemctl is-enabled -q $svc && die "o serviço ficou habilitado sem registro"
systemd-analyze verify /usr/lib/systemd/system/$svc.service >/tmp/e 2>&1 || true
grep -i "$svc" /tmp/e && die "unit com aviso"
systemctl start $svc 2>/dev/null && die "o serviço aceitou subir sem registro"
systemctl status $svc >/tmp/e 2>&1 || true
grep -qi "assert" /tmp/e || die "o status não explica a falta do registro"

step "registra"
server
if centralops-agent enroll --url https://localhost --code coe_7_bancada >/tmp/e 2>&1; then die "aceitou CA desconhecida"; fi
grep -q -- --ca-file /tmp/e || die "a mensagem não fala de --ca-file: $(cat /tmp/e)"
cp /tmp/ca.pem $cfg/ca.pem
centralops-agent enroll --url https://localhost --code coe_7_bancada --ca-file $cfg/ca.pem
[ "$(stat -c '%U:%G %a' $cfg/token)" = "root:centralops-agent 640" ] || die "permissão do token: $(stat -c '%U:%G %a' $cfg/token)"
if centralops-agent enroll --url https://localhost --code coe_7_bancada 2>/tmp/e; then die "o código valeu duas vezes"; fi
grep -q "já usado" /tmp/e || die "mensagem de código repetido: $(cat /tmp/e)"

step "sobe sem root e recebe em UDP e TCP"
systemctl enable --now $svc 2>/dev/null
until_ok "porta 514 aberta" sh -c "ss -lun | grep -q ':514 ' && ss -ltn | grep -q ':514 '"
[ "$(ps -o user= -C centralops-agent | cut -c1-9)" = centralops ] || [ "$(stat -c %U /proc/"$(systemctl show -p MainPID --value $svc)")" = centralops-agent ] || die "roda como outro usuário"
/e2e/bench gerador -addr 127.0.0.1:514 -eps 2000 -seg 2 >/dev/null
/e2e/bench gerador -rede tcp -addr 127.0.0.1:514 -eps 2000 -seg 1 -de 4000 >/dev/null
until_ok "6000 eventos no servidor: $(last)" is unicos 6000

# Num serviço saudável o log não tem aviso (o do buffer depende do rmem_max do host).
journalctl -u $svc --no-pager -o cat | grep -E "	(warn|error)	" | grep -v rmem_max && die "aviso no log de um serviço saudável"

step "o sinal de vida leva os números certos"
beat() { systemctl restart $svc; }  # o primeiro sinal sai 3 s depois da subida
until_ok "sinal" sh -c "tail -1 /tmp/servidor.log | grep -q '\"sinal\":{'"
beat; sleep 1
/e2e/bench gerador -addr 127.0.0.1:514 -eps 500 -seg 1 -de 6000 >/dev/null
until_ok "received_events=500 no sinal: $(last)" is received_events 500
is queue_capacity_bytes 1073741824 || die "capacidade da fila: $(last)"
for f in kernel_drops queue_bytes oldest_batch_age_s os_name hostname; do [ -n "$(field $f)" ] || die "$f fora do sinal: $(last)"; done
old_version=$(field version)

step "kill -9: o systemd religa"
pid=$(systemctl show -p MainPID --value $svc); kill -9 "$pid"
until_ok "religar" sh -c "systemctl is-active -q $svc && [ \$(systemctl show -p MainPID --value $svc) != $pid ] && ss -lun | grep -q ':514 '"

step "atualiza: config, credencial e fila ficam"
sed -i 's/^      max_bytes: .*/      max_bytes: 536870912/' $cfg/config.yaml; systemctl restart $svc
until_ok "porta depois da mudança" sh -c "ss -lun | grep -q ':514 '"
kill $srv; wait $srv 2>/dev/null || true
/e2e/bench gerador -addr 127.0.0.1:514 -eps 1000 -seg 1 -de 6500 >/dev/null; sleep 2  # ficam na fila
sums=$(sha256sum $cfg/config.yaml $cfg/token $cfg/agent.env)
pkg novo >/tmp/e || die "atualização: $(cat /tmp/e)"
grep -q "Falta registrar" /tmp/e && die "a atualização pediu registro de novo"
[ "$sums" = "$(sha256sum $cfg/config.yaml $cfg/token $cfg/agent.env)" ] || die "a atualização mexeu na configuração"
until_ok "serviço no ar depois da atualização" sh -c "systemctl is-active -q $svc && ss -lun | grep -q ':514 '"
systemctl is-enabled -q $svc || die "deixou de estar habilitado"
: >/tmp/servidor.log; server; systemctl daemon-reload
# A CA mudou com o servidor novo: o agente precisa dela, como numa troca de certificado.
cp /tmp/ca.pem $cfg/ca.pem; systemctl restart $svc
until_ok "a fila da versão antiga sair pela nova: $(last)" is unicos 1000
until_ok "sinal da versão nova" sh -c "tail -1 /tmp/servidor.log | grep -q '\"sinal\":{'"
[ "$(field version)" != "$old_version" ] || die "a versão não mudou: $old_version"

step "remove"
if [ "$kind" = deb ]; then
  apt-get remove -y -qq centralops-agent >/dev/null 2>&1; [ -s $cfg/token ] || die "remove apagou a credencial"
else
  dnf remove -y -q centralops-agent >/dev/null 2>&1; [ -s $cfg/token ] || die "remove apagou a credencial"
fi
ss -lun | grep -q ':514 ' && die "a porta continua aberta"
[ ! -e /usr/bin/centralops-agent ] || die "o binário ficou"
if [ "$kind" = deb ]; then
  apt-get purge -y -qq centralops-agent >/dev/null 2>&1
  if [ -e $cfg/token ] || [ -e /var/lib/centralops-agent ]; then die "purge deixou a credencial ou a fila"; fi
fi
echo "OK: $kind"
