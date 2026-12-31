#!/bin/bash
# Instala, registra, usa, atualiza e remove o pacote num sistema com systemd.
#   e2e/run.sh <deb|rpm> <imagem> <pacote antigo> <pacote novo>
#   e2e/run.sh deb debian:12 dist-antigo/….deb dist/….deb
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
kind=$1 image=$2 old=$(realpath "$3") new=$(realpath "$4")
name=centralops-agent-e2e-$$ work=$(mktemp -d)
trap 'docker rm -f "$name" >/dev/null 2>&1 || true; docker rmi -f "$name" >/dev/null 2>&1 || true; rm -rf "$work"' EXIT

(cd "$here/.." && CGO_ENABLED=0 GOOS=linux GOARCH="${GOARCH:-$(go env GOARCH)}" go build -o "$work/bench" ./bench)
cp "$here/inside.sh" "$work/"; cp "$old" "$work/antigo.$kind"; cp "$new" "$work/novo.$kind"
case $kind in
  deb) setup='apt-get update -qq && apt-get install -y -qq systemd systemd-sysv iproute2 procps >/dev/null && apt-get clean' ;;
  rpm) setup='dnf install -y -q systemd iproute procps-ng >/dev/null && dnf clean all -q' ;;
esac
docker build -q -t "$name" - >/dev/null <<EOF
FROM $image
RUN $setup
STOPSIGNAL SIGRTMIN+3
CMD ["/usr/lib/systemd/systemd"]
EOF
docker run -d --name "$name" --privileged --cgroupns=private --tmpfs /run --tmpfs /tmp:exec -v "$work:/e2e:ro" "$name" >/dev/null
for _ in $(seq 60); do docker exec "$name" systemctl is-system-running 2>/dev/null | grep -qE 'running|degraded' && break; sleep 0.5; done
docker exec "$name" bash /e2e/inside.sh "$kind"
