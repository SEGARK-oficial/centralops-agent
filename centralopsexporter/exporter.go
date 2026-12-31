package centralopsexporter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/SEGARK-oficial/centralops-agent/internal/credential"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/config/configretry"
	"go.opentelemetry.io/collector/config/configstorage"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exporterhelper/xexporterhelper"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

var errTooLarge = errors.New("servidor respondeu 413")

// maxRetryInterval também é o teto do Retry-After: o exporterhelper corta nele o
// que o servidor pedir. O CentralOps pede no máximo 60 s.
const maxRetryInterval = time.Minute

type logsExporter struct {
	exporter.Logs // fila, retentativa e métricas do exporterhelper

	cfg      *Config
	settings component.TelemetrySettings
	agent    string
	client   *http.Client
	stop     context.CancelFunc
	stopped  context.Context
	rejected metric.Int64Counter

	mu       sync.Mutex
	inFlight map[string]int64 // id do lote -> quando entrou na fila
	warnedAt time.Time
}

func newLogsExporter(ctx context.Context, set exporter.Settings, cfg *Config) (exporter.Logs, error) {
	e := &logsExporter{cfg: cfg, settings: set.TelemetrySettings, agent: set.BuildInfo.Command + "/" + set.BuildInfo.Version,
		inFlight: map[string]int64{}}
	e.stopped, e.stop = context.WithCancel(context.Background())
	meter := set.MeterProvider.Meter(Type.String())
	var errC, errG error
	e.rejected, errC = meter.Int64Counter("centralops_agent_rejected_events",
		metric.WithDescription("Eventos que o servidor recusou dentro de um lote aceito (207), por motivo."))
	_, errG = meter.Int64ObservableGauge("centralops_agent_oldest_batch_age_seconds",
		metric.WithDescription("Idade do lote mais antigo ainda não confirmado pelo servidor."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			o.Observe(e.oldestAge(time.Now()))
			return nil
		}))
	if err := errors.Join(errC, errG); err != nil {
		return nil, err
	}

	retry := configretry.NewDefaultBackOffConfig()
	retry.InitialInterval = time.Second
	retry.MaxInterval = maxRetryInterval
	retry.MaxElapsedTime = 0 // sem limite

	queue := exporterhelper.NewDefaultQueueConfig()
	queue.Sizer = exporterhelper.RequestSizerTypeBytes
	queue.QueueSize = cfg.Queue.MaxBytes
	queue.NumConsumers = cfg.Queue.Consumers
	queue.BlockOnOverflow = true
	queue.StorageID = configoptional.Some(configstorage.ID(cfg.Queue.Storage))
	queue.Batch = configoptional.None[exporterhelper.BatchConfig]()

	var err error
	e.Logs, err = xexporterhelper.NewLogsRequest(ctx, set, newBatch, e.push,
		exporterhelper.WithStart(e.startClient),
		exporterhelper.WithRetry(retry),
		// O timeout é por POST (cliente HTTP), não pelo lote: um 413 vira vários POSTs.
		exporterhelper.WithTimeout(exporterhelper.TimeoutConfig{}),
		xexporterhelper.WithQueueBatch(configoptional.Some(queue),
			xexporterhelper.QueueBatchSettings{Encoding: encoding{set.Logger}}))
	return e, err
}

func (e *logsExporter) startClient(ctx context.Context, host component.Host) error {
	if _, err := credential.Read(e.cfg.TokenFile); err != nil {
		return fmt.Errorf("agente sem registro (rode centralops-agent enroll): %w", err)
	}
	client, err := e.cfg.ToClient(ctx, host.GetExtensions(), e.settings)
	if err != nil {
		return err
	}
	// Seguir um 302 trocaria o POST por GET, e o 200 da página de destino
	// apagaria da fila um lote que ninguém gravou.
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	e.client = client
	return nil
}

// Start protege os lotes em voo durante a retomada da fila (ver guard.go).
func (e *logsExporter) Start(ctx context.Context, host component.Host) error {
	g := &recoveryGuard{}
	if err := e.Logs.Start(ctx, guardedHost{Host: host, storage: e.cfg.Queue.Storage, guard: g}); err != nil {
		return err
	}
	return g.release(ctx)
}

// Shutdown interrompe os POSTs em andamento; os lotes deles continuam em disco.
func (e *logsExporter) Shutdown(ctx context.Context) error {
	e.stop()
	return e.Logs.Shutdown(ctx)
}

// ConsumeLogs só volta com o lote gravado em disco. A fila cheia já bloqueia no
// exporterhelper; aqui o disco cheio passa a bloquear também, em vez de descartar.
func (e *logsExporter) ConsumeLogs(ctx context.Context, logs plog.Logs) error {
	for {
		err := e.Logs.ConsumeLogs(ctx, logs)
		if err == nil || consumererror.IsPermanent(err) {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Second):
		}
	}
}

// push envia o lote. Erro nunca é "permanente" para o exporterhelper: isso
// apagaria o lote da fila. 400, 401, 404… são retentados até alguém corrigir.
func (e *logsExporter) push(ctx context.Context, r xexporterhelper.Request) error {
	b := r.(*batch)
	e.track(b.part)
	for len(b.pending) > 0 {
		p := b.pending[0]
		err := e.post(ctx, p)
		switch {
		case err == nil:
			b.pending = b.pending[1:]
		case errors.Is(err, errTooLarge) && p.Items > 1:
			first, second, serr := p.split()
			if serr != nil {
				return serr
			}
			e.settings.Logger.Warn("lote recusado por tamanho, dividindo",
				zap.String("batch_id", p.ID), zap.Int("events", p.Items), zap.Int("bytes", len(p.body)))
			b.pending = append([]part{first, second}, b.pending[1:]...)
		default:
			return fmt.Errorf("lote %s: %w", p.ID, err)
		}
	}
	e.untrack(b.part)
	return nil
}

// track segue os lotes em envio. A fila sai em ordem, então o mais antigo de todos
// está sempre entre eles, inclusive enquanto espera a próxima tentativa.
func (e *logsExporter) track(p part) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.inFlight[p.ID] = p.At
}

func (e *logsExporter) untrack(p part) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.inFlight, p.ID)
}

func (e *logsExporter) oldestAge(now time.Time) int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	oldest := now.Unix()
	for _, at := range e.inFlight {
		if at > 0 { // zero: gravado por uma versão sem o campo
			oldest = min(oldest, at)
		}
	}
	return now.Unix() - oldest
}

func (e *logsExporter) post(ctx context.Context, p part) error {
	token, err := credential.Read(e.cfg.TokenFile)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(e.stopped, cancel)()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.cfg.Endpoint, bytes.NewReader(p.body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-ndjson")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", e.agent)
	req.Header.Set("X-CentralOps-Batch-Id", p.ID)
	resp, err := e.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return err
	}
	switch {
	case resp.StatusCode/100 == 2:
		return e.confirm(ctx, p, body)
	case resp.StatusCode == http.StatusRequestEntityTooLarge:
		return errTooLarge
	case resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden:
		err = fmt.Errorf("o CentralOps recusou este agente (%s); os eventos continuam em disco até ele ser registrado de novo", resp.Status)
	default:
		err = fmt.Errorf("servidor respondeu %s: %.200q", resp.Status, body)
	}
	if wait := retryAfter(resp.Header.Get("Retry-After")); wait > 0 {
		return exporterhelper.NewThrottleRetry(err, wait)
	}
	return err
}

// confirm só aceita o 2xx que veio mesmo do endpoint de ingestão: um proxy que
// responda 200 com uma página qualquer não pode esvaziar a fila.
func (e *logsExporter) confirm(ctx context.Context, p part, body []byte) error {
	var r struct {
		Accepted    *int64 `json:"accepted"`
		ParseErrors int64  `json:"parse_errors"`
		TypeErrors  int64  `json:"type_errors"`
		Oversized   int64  `json:"oversized"`
		// Origem sem fonte cadastrada e linha que nenhuma regra classificou.
		UnknownSource int64  `json:"unknown_source"`
		Unclassified  int64  `json:"unclassified"`
		Detail        string `json:"error_detail"`
	}
	if err := json.Unmarshal(body, &r); err != nil || r.Accepted == nil {
		return fmt.Errorf("resposta 2xx não é do endpoint de ingestão: %.200q", body)
	}
	var refused int64
	for _, x := range []struct {
		reason string
		n      int64
	}{
		{"invalid", r.ParseErrors + r.TypeErrors}, {"oversized", r.Oversized},
		{"unknown_source", r.UnknownSource}, {"unclassified", r.Unclassified},
	} {
		if x.n > 0 {
			refused += x.n
			e.rejected.Add(ctx, x.n, metric.WithAttributes(attribute.String("reason", x.reason)))
		}
	}
	if refused > 0 && e.warnNow() {
		e.settings.Logger.Warn("o CentralOps descartou parte do lote",
			zap.Int64("unknown_source", r.UnknownSource), zap.Int64("unclassified", r.Unclassified),
			zap.Int64("oversized", r.Oversized), zap.Int64("invalid", r.ParseErrors+r.TypeErrors), zap.String("detail", r.Detail))
	}
	return nil
}

// warnNow: um equipamento sem cadastro repetiria o aviso a cada lote.
func (e *logsExporter) warnNow() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if time.Since(e.warnedAt) < time.Minute {
		return false
	}
	e.warnedAt = time.Now()
	return true
}

// retryAfter aceita as duas formas da RFC 9110: segundos ou data.
func retryAfter(v string) time.Duration {
	if s, err := strconv.Atoi(v); err == nil {
		return time.Duration(s) * time.Second
	}
	if at, err := http.ParseTime(v); err == nil {
		return time.Until(at)
	}
	return 0
}
