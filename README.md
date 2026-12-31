# Agente do CentralOps

Um serviço pequeno que fica na rede do cliente, recebe syslog dos equipamentos e entrega ao [CentralOps](https://github.com/SEGARK-oficial/CentralOps) por HTTPS.

Use quando os equipamentos não alcançam o CentralOps direto, ou quando você não quer perder log se a internet cair. O agente guarda tudo em disco e envia quando a conexão volta.

- A conexão é sempre de dentro para fora. Você não abre porta nenhuma para a internet.
- Um agente atende vários equipamentos. O CentralOps separa cada um pelo IP de origem.
- A tela **Agentes** do CentralOps mostra se ele está no ar, quanto recebe, quanto tem na fila e se perdeu alguma coisa.

Precisa do CentralOps em versão com a tela **Agentes**.

## Instalar

1. No CentralOps, abra **Agentes**, crie um agente para o cliente e copie o código de registro. Ele vale 1 hora e serve para um servidor.

2. Baixe o pacote na [página de versões](https://github.com/SEGARK-oficial/centralops-agent/releases/latest) e instale.

   Debian e Ubuntu:

   ```bash
   sudo apt install ./centralops-agent_*_linux_amd64.deb
   ```

   Red Hat, Rocky, Alma, Oracle e Amazon Linux:

   ```bash
   sudo dnf install ./centralops-agent_*_linux_amd64.rpm
   ```

   Em servidor ARM, use o arquivo `arm64`.

3. Registre o servidor e ligue o serviço:

   ```bash
   sudo centralops-agent enroll --url https://centralops.example.com --code coe_...
   sudo systemctl enable --now centralops-agent
   ```

4. Libere a porta 514 no firewall do servidor, só para a rede dos equipamentos. No Red Hat e parentes:

   ```bash
   sudo firewall-cmd --permanent --add-rich-rule='rule family=ipv4 source address=10.0.0.0/24 port port=514 protocol=udp accept'
   sudo firewall-cmd --permanent --add-rich-rule='rule family=ipv4 source address=10.0.0.0/24 port port=514 protocol=tcp accept'
   sudo firewall-cmd --reload
   ```

5. Aponte os equipamentos para o IP do servidor, porta 514, UDP ou TCP. Se puder escolher, use TCP: em UDP ninguém avisa quando um pacote se perde no caminho.

Em menos de um minuto o agente aparece **no ar** na tela.

### Sistemas testados

Cada versão passa por instalação, registro, recebimento, queda, atualização e remoção em Debian 12, Ubuntu 22.04 e 24.04, Rocky Linux 9, AlmaLinux 8 e Amazon Linux 2023.

Um servidor com 1 CPU e 1 GB de memória basta. Reserve 2 GB de disco livre para a fila.

## No dia a dia

| Para | Rode |
|---|---|
| Ver se está no ar | `systemctl status centralops-agent` |
| Ver o log | `journalctl -u centralops-agent -f` |
| Ver os números | `curl -s http://127.0.0.1:18514/metrics` |
| Atualizar | baixe o pacote novo e repita o `apt install` ou o `dnf install` |
| Trocar a credencial | gere outro código na tela e rode o `enroll` de novo; não precisa reiniciar |

A atualização mantém a configuração, a credencial e a fila. O serviço reinicia sozinho.

## Configurar

O padrão serve para a maioria. O que você pode querer mudar fica em `/etc/centralops-agent/config.yaml`:

- **Fila em disco** (`max_bytes`): 1 GiB comprimido, perto de 5 a 10 GiB de log. Quando enche, o TCP espera e o UDP perde. A perda aparece na tela.
- **Syslog com TLS**: tire o `#` do bloco `tls` e informe o certificado e a chave.

Depois de mudar, rode `sudo systemctl restart centralops-agent`.

**CentralOps com CA interna:** acrescente `--ca-file /etc/centralops-agent/ca.pem` ao `enroll`.

**Atrás de um proxy:** antes do `enroll`, preencha `HTTPS_PROXY` em `/etc/centralops-agent/agent.env`.

## Se algo não funcionar

- **O serviço não sobe e fala em "Assertion failed":** falta o registro. Rode o `enroll`.
- **"address already in use":** outro programa já usa a porta 514, quase sempre o rsyslog. Veja com `sudo ss -lunp 'sport = :514'`. Desligue a recepção dele ou mude a porta do agente.
- **O agente está no ar, mas o log não aparece:** abra o agente na tela e veja **Origens sem cadastro**. O equipamento está chegando, mas nenhuma fonte tem o IP dele.
- **"o CentralOps recusou este agente":** ele foi revogado ou registrado em outro servidor. Gere outro código e rode o `enroll`. Os eventos continuam guardados.
- **Avisa que o buffer UDP é menor que o pedido:** confira `sysctl net.core.rmem_max`. O pacote ajusta para 8 MiB; em contêiner, o ajuste precisa ser feito no servidor.

## O que pode se perder

| Situação | Perda |
|---|---|
| CentralOps fora do ar ou internet caída | Nenhuma, até a fila encher |
| Fila cheia | TCP: nenhuma, o equipamento espera. UDP: o que passar do limite |
| Servidor desligado de repente | Cerca de 1 segundo de eventos |
| Agente reiniciando | UDP: o que chegar nesse intervalo |

O mesmo lote pode chegar duas vezes ao CentralOps depois de uma queda. Ele reconhece a repetição pelo número do lote e descarta.

## Remover

```bash
sudo apt purge centralops-agent    # apaga também a credencial e a fila
sudo dnf remove centralops-agent   # a credencial e a fila ficam
```

No Red Hat, para apagar o resto: `sudo rm -rf /etc/centralops-agent /var/lib/centralops-agent`.

Revogue o agente na tela do CentralOps se o servidor não vai mais ser usado.

## Conferir o pacote

O arquivo `SHA256SUMS` de cada versão é assinado pelo GitHub Actions deste repositório:

```bash
cosign verify-blob SHA256SUMS --bundle SHA256SUMS.sigstore.json \
  --certificate-identity-regexp '^https://github.com/SEGARK-oficial/centralops-agent/' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
sha256sum --check --ignore-missing SHA256SUMS
```

## Desenvolver

É uma distribuição do [OpenTelemetry Collector](https://opentelemetry.io/docs/collector/) em Go, com três componentes nossos:

- `syslogreceiver`: recebe UDP, TCP e TLS e separa as mensagens com a mesma regra do servidor.
- `centralopsexporter`: grava em disco, envia e só apaga depois da confirmação.
- `heartbeat`: manda o sinal de vida.

```bash
go test -race ./...                                      # no Linux, para cobrir os sockets
goreleaser release --snapshot --clean --skip=sign,sbom   # pacotes em dist/
e2e/run.sh deb debian:12 <pacote antigo> <pacote novo>   # precisa de Docker
bench/run.sh carga 10000                                 # carga
```

Para lançar uma versão, crie a tag `vX.Y.Z` na `main`. O GitHub Actions testa, monta, assina e publica.

Commits precisam de `Signed-off-by` (`git commit -s`).

## Licença

[AGPL-3.0](LICENSE), a mesma do CentralOps. As licenças das bibliotecas vão dentro do pacote, em `/usr/share/doc/centralops-agent`.
