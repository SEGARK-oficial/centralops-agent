// Package heartbeat avisa o CentralOps, a cada minuto, que o agente está vivo:
// versão, sistema, volume recebido, perda e tamanho da fila.
//
// Os números vêm das métricas do próprio agente, lidas na porta local. Assim a tela
// mostra os mesmos valores que o administrador vê com curl no servidor dele.
package heartbeat

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/SEGARK-oficial/centralops-agent/internal/credential"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/extension"
	"go.uber.org/zap"
)

// Type é o nome do componente na configuração do Collector.
var Type = component.MustNewType("centralops_heartbeat")

// Config do sinal de vida.
type Config struct {
	// endpoint (https://host/api/ingest/agent/heartbeat), tls, proxy_url, timeout…
	confighttp.ClientConfig `mapstructure:",squash"`

	TokenFile string `mapstructure:"token_file"`
	// MetricsURL são as métricas deste agente (service.telemetry.metrics).
	MetricsURL string        `mapstructure:"metrics_url"`
	Interval   time.Duration `mapstructure:"interval"`
}

// Validate implementa xconfmap.Validator.
func (c *Config) Validate() error {
	var errs []error
	if u, err := url.Parse(c.Endpoint); err != nil || u.Scheme != "https" || u.Host == "" {
		errs = append(errs, errors.New("endpoint precisa ser https://<host>/api/ingest/agent/heartbeat"))
	}
	if c.TokenFile == "" || c.MetricsURL == "" {
		errs = append(errs, errors.New("token_file e metrics_url são obrigatórios"))
	}
	if c.Interval < 10*time.Second || c.Interval > 2*time.Minute {
		// O servidor dá o agente como sem sinal depois de 3 minutos.
		errs = append(errs, errors.New("interval precisa ficar entre 10s e 2m"))
	}
	return errors.Join(errs...)
}

// NewFactory registra a extensão no Collector.
func NewFactory() extension.Factory {
	return extension.NewFactory(Type, func() component.Config {
		client := confighttp.NewDefaultClientConfig()
		client.Timeout = 15 * time.Second
		return &Config{ClientConfig: client, Interval: time.Minute}
	}, func(_ context.Context, set extension.Settings, cfg component.Config) (extension.Extension, error) {
		return &beater{cfg: cfg.(*Config), set: set, firstAfter: 3 * time.Second}, nil
	}, component.StabilityLevelBeta)
}

type beater struct {
	cfg        *Config
	set        extension.Settings
	client     *http.Client
	started    time.Time
	firstAfter time.Duration // as métricas só respondem depois que o serviço subiu
	cancel     context.CancelFunc
	done       chan struct{}
}

func (b *beater) Start(ctx context.Context, host component.Host) error {
	client, err := b.cfg.ToClient(ctx, host.GetExtensions(), b.set.TelemetrySettings)
	if err != nil {
		return err
	}
	b.client, b.started, b.done = client, time.Now().UTC(), make(chan struct{})
	ctx, b.cancel = context.WithCancel(context.Background())
	go b.run(ctx)
	return nil
}

func (b *beater) Shutdown(context.Context) error {
	if b.cancel != nil {
		b.cancel()
		<-b.done
	}
	return nil
}

func (b *beater) run(ctx context.Context) {
	defer close(b.done)
	failing := false
	for wait := b.firstAfter; ; wait = b.cfg.Interval*9/10 + rand.N(b.cfg.Interval/5) {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		// Só a mudança vai para o log: servidor fora do ar por horas é uma linha, não centenas.
		switch err := b.beat(ctx); {
		case ctx.Err() != nil:
			return
		case err != nil && !failing:
			failing = true
			b.set.Logger.Warn("o CentralOps não recebeu o sinal deste agente", zap.Error(err))
		case err == nil && failing:
			failing = false
			b.set.Logger.Info("o CentralOps voltou a receber o sinal deste agente")
		}
	}
}

type report struct {
	Version   string    `json:"version"`
	Hostname  string    `json:"hostname,omitempty"`
	OS        string    `json:"os"`
	Arch      string    `json:"arch"`
	OSName    string    `json:"os_name,omitempty"`
	StartedAt time.Time `json:"started_at"`
	// Ponteiros: medida que faltou não vai, e a tela mostra "sem dado" em vez de zero.
	Received      *int64 `json:"received_events,omitempty"`
	KernelDrops   *int64 `json:"kernel_drops,omitempty"`
	Lost          *int64 `json:"lost_events,omitempty"`
	QueueBytes    *int64 `json:"queue_bytes,omitempty"`
	QueueCapacity *int64 `json:"queue_capacity_bytes,omitempty"`
	OldestAge     *int64 `json:"oldest_batch_age_s,omitempty"`
}

func (b *beater) beat(ctx context.Context) error {
	token, err := credential.Read(b.cfg.TokenFile)
	if err != nil {
		return err
	}
	host, _ := os.Hostname()
	r := report{
		Version: b.set.BuildInfo.Version, Hostname: host, OS: runtime.GOOS, Arch: runtime.GOARCH,
		OSName: osName("/etc/os-release"), StartedAt: b.started,
	}
	if m, err := b.metrics(ctx); err != nil {
		b.set.Logger.Warn("não foi possível ler as métricas locais; o sinal vai sem elas", zap.Error(err))
	} else {
		r.Received = m["centralops_agent_received_events"]
		r.KernelDrops = m["centralops_agent_udp_kernel_drops"]
		r.Lost = m["centralops_agent_lost_events"]
		r.QueueBytes = m["otelcol_exporter_queue_size"]
		r.QueueCapacity = m["otelcol_exporter_queue_capacity"]
		r.OldestAge = m["centralops_agent_oldest_batch_age_seconds"]
	}
	body, err := json.Marshal(r)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", b.set.BuildInfo.Command+"/"+b.set.BuildInfo.Version)
	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("servidor respondeu %s: %.200q", resp.Status, answer)
	}
	return nil
}

// metrics soma as séries de cada nome, no formato de texto do Prometheus. O sufixo
// "_total" sai: ele aparece ou não conforme a opção without_type_suffix do Collector.
func (b *beater) metrics(ctx context.Context) (map[string]*int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, b.cfg.MetricsURL, nil)
	if err != nil {
		return nil, err
	}
	// Cliente próprio: o do CentralOps pode ter proxy, e isto é a própria máquina.
	resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(resp.Status)
	}
	return sumSeries(resp.Body)
}

func sumSeries(r io.Reader) (map[string]*int64, error) {
	out := map[string]*int64{}
	sc := bufio.NewScanner(r)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, rest, labeled := strings.Cut(line, "{")
		if labeled {
			// O valor vem depois do último "}": rótulo pode conter esse caractere.
			rest = rest[strings.LastIndexByte(rest, '}')+1:]
		} else {
			name, rest, _ = strings.Cut(line, " ")
		}
		name = strings.TrimSuffix(name, "_total")
		value, _, _ := strings.Cut(strings.TrimSpace(rest), " ")
		f, err := strconv.ParseFloat(value, 64)
		if err != nil || f != f {
			continue
		}
		if out[name] == nil {
			out[name] = new(int64)
		}
		*out[name] += int64(f)
	}
	return out, sc.Err()
}

func osName(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	for line := range strings.Lines(string(raw)) {
		if v, ok := strings.CutPrefix(line, "PRETTY_NAME="); ok {
			return strings.Trim(strings.TrimSpace(v), `"'`)
		}
	}
	return ""
}
