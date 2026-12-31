// Package syslogreceiver recebe syslog por UDP, TCP e TLS e entrega em lotes.
//
// É próprio porque os receptores do contrib (v0.167.0) não servem: o udp_log abre
// um socket só, sem SO_REUSEPORT, sem SO_RCVBUF e sem contar o que o kernel
// descarta; o tcp_log não entende contagem de octetos nem mensagem de várias linhas.
//
// A linha segue crua para o servidor: quem interpreta syslog é ele, num lugar só.
package syslogreceiver

import (
	"context"
	"errors"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
)

// Type é o nome do componente na configuração do Collector.
var Type = component.MustNewType("centralops_syslog")

// Config do receptor: ao menos um de udp, tcp e tls.
type Config struct {
	UDP configoptional.Optional[UDPConfig] `mapstructure:"udp"`
	TCP configoptional.Optional[TCPConfig] `mapstructure:"tcp"`
	TLS configoptional.Optional[TLSConfig] `mapstructure:"tls"`
	// MaxMessageBytes corta a mensagem, em TCP e TLS. É o mesmo teto do servidor.
	MaxMessageBytes int         `mapstructure:"max_message_bytes"`
	Batch           BatchConfig `mapstructure:"batch"`
}

// UDPConfig do receptor UDP.
type UDPConfig struct {
	Endpoint string `mapstructure:"endpoint"`
	// Sockets na mesma porta (SO_REUSEPORT, só Linux). O kernel escolhe o socket pelo
	// par de endereços: um remetente único cai sempre no mesmo.
	Sockets int `mapstructure:"sockets"`
	// ReceiveBufferBytes é o SO_RCVBUF pedido por socket. O kernel corta em
	// net.core.rmem_max, a menos que o processo tenha CAP_NET_ADMIN.
	ReceiveBufferBytes int `mapstructure:"receive_buffer_bytes"`
}

// TCPConfig de uma porta TCP. Acima dos limites a conexão nova é fechada.
type TCPConfig struct {
	Endpoint            string `mapstructure:"endpoint"`
	MaxConnections      int    `mapstructure:"max_connections"`
	MaxConnectionsPerIP int    `mapstructure:"max_connections_per_ip"`
}

// TLSConfig: a porta TCP mais o certificado (cert_file, key_file, client_ca_file…).
type TLSConfig struct {
	TCPConfig              `mapstructure:",squash"`
	configtls.ServerConfig `mapstructure:",squash"`
}

// BatchConfig: o lote sai no primeiro limite atingido. O servidor aceita 600
// requisições por minuto por agente, então lote pequeno demais vira 429.
type BatchConfig struct {
	MaxEvents     int           `mapstructure:"max_events"`
	MaxBytes      int           `mapstructure:"max_bytes"`
	FlushInterval time.Duration `mapstructure:"flush_interval"`
}

func (c *TCPConfig) validate(name string) error {
	if c.Endpoint == "" || c.MaxConnections < 1 || c.MaxConnectionsPerIP < 1 {
		return errors.New(name + ": endpoint é obrigatório, e max_connections e max_connections_per_ip precisam ser maiores que zero")
	}
	return nil
}

// Validate implementa xconfmap.Validator.
func (c *Config) Validate() error {
	var errs []error
	if !c.UDP.HasValue() && !c.TCP.HasValue() && !c.TLS.HasValue() {
		errs = append(errs, errors.New("defina ao menos um de udp, tcp e tls"))
	}
	if u := c.UDP.Get(); u != nil {
		if u.Endpoint == "" {
			errs = append(errs, errors.New("udp.endpoint é obrigatório"))
		}
		if u.Sockets < 1 || u.ReceiveBufferBytes < 1 {
			errs = append(errs, errors.New("udp.sockets e udp.receive_buffer_bytes precisam ser maiores que zero"))
		}
	}
	if t := c.TCP.Get(); t != nil {
		errs = append(errs, t.validate("tcp"))
	}
	if t := c.TLS.Get(); t != nil {
		errs = append(errs, t.TCPConfig.validate("tls"))
		if t.CertFile == "" || t.KeyFile == "" {
			errs = append(errs, errors.New("tls: cert_file e key_file são obrigatórios"))
		}
	}
	if c.MaxMessageBytes < 1024 || c.MaxMessageBytes > 1<<20 {
		errs = append(errs, errors.New("max_message_bytes precisa ficar entre 1024 e 1048576 (teto do servidor)"))
	}
	if c.Batch.MaxEvents < 1 || c.Batch.MaxEvents > 20_000 {
		errs = append(errs, errors.New("batch.max_events precisa ficar entre 1 e 20000 (teto do servidor)"))
	}
	if c.Batch.MaxBytes < 1 || c.Batch.FlushInterval <= 0 {
		errs = append(errs, errors.New("batch.max_bytes e batch.flush_interval precisam ser maiores que zero"))
	}
	return errors.Join(errs...)
}

// NewFactory registra o receptor no Collector.
func NewFactory() receiver.Factory {
	return receiver.NewFactory(Type, createDefaultConfig,
		receiver.WithLogs(createLogs, component.StabilityLevelBeta))
}

func createDefaultConfig() component.Config {
	tcp := TCPConfig{Endpoint: "0.0.0.0:514", MaxConnections: 1000, MaxConnectionsPerIP: 100}
	tls := TLSConfig{TCPConfig: tcp, ServerConfig: configtls.NewDefaultServerConfig()}
	tls.Endpoint = "0.0.0.0:6514"
	return &Config{
		UDP:             configoptional.Default(UDPConfig{Endpoint: "0.0.0.0:514", Sockets: 2, ReceiveBufferBytes: 8 << 20}),
		TCP:             configoptional.Default(tcp),
		TLS:             configoptional.Default(tls),
		MaxMessageBytes: 64 << 10,
		Batch: BatchConfig{
			MaxEvents:     5000,
			MaxBytes:      4 << 20,
			FlushInterval: time.Second,
		},
	}
}

func createLogs(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Logs) (receiver.Logs, error) {
	return newSyslogReceiver(set, cfg.(*Config), next)
}
