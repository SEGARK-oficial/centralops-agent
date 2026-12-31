#!/bin/sh
# Junta as licenças das bibliotecas que entram no binário: vai dentro do pacote.
set -eu
cd "$(dirname "$0")/.."
GOOS=linux go list -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}}{{end}}{{end}}' . | sort -u |
  while read -r path version dir; do
    found=$(find "$dir" -maxdepth 1 -type f \( -iname 'licen[sc]e*' -o -iname 'copying*' -o -iname 'notice*' \) | sort)
    [ -n "$found" ] || { echo "sem licença: $path" >&2; exit 1; }
    printf '%s\n%s %s\n%s\n\n' "$(printf '=%.0s' $(seq 80))" "$path" "$version" "$(printf '=%.0s' $(seq 80))"
    echo "$found" | while read -r f; do cat "$f"; echo; done
  done
