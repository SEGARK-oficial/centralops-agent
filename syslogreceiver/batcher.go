package syslogreceiver

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

// queuedBatches é a folga, em lotes, entre ler o socket e gravar em disco: cobre um
// fsync lento sem deixar a memória crescer além de poucos lotes.
const queuedBatches = 4

// batcher junta as linhas de todos os sockets e conexões em lotes, porque cada
// lote vira um fsync e uma requisição. Fila de saída cheia bloqueia add: no TCP o
// remetente espera, no UDP o kernel descarta e a métrica acusa.
type batcher struct {
	cfg    BatchConfig
	next   consumer.Logs
	logger *zap.Logger
	lost   metric.Int64Counter

	mu      sync.Mutex
	logs    plog.Logs
	records plog.LogRecordSlice
	bytes   int

	out  chan plog.Logs
	stop chan struct{}
	wg   sync.WaitGroup
}

func newBatcher(cfg BatchConfig, next consumer.Logs, logger *zap.Logger, lost metric.Int64Counter) *batcher {
	b := &batcher{cfg: cfg, next: next, logger: logger, lost: lost, out: make(chan plog.Logs, queuedBatches), stop: make(chan struct{})}
	b.reset()
	return b
}

func (b *batcher) reset() {
	b.logs = plog.NewLogs()
	b.records = b.logs.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
	b.records.EnsureCapacity(min(b.cfg.MaxEvents, 1024))
	b.bytes = 0
}

// start grava os lotes até close. ctx só é cancelado no fim da tolerância do
// encerramento; até lá, uma fila cheia no exportador segura o lote aqui.
func (b *batcher) start(ctx context.Context) {
	out := b.out // close zera o campo
	b.wg.Go(func() {
		for logs := range out {
			if err := b.next.ConsumeLogs(ctx, logs); err != nil {
				n := logs.LogRecordCount()
				b.lost.Add(context.Background(), int64(n))
				b.logger.Error("lote perdido antes de chegar ao disco", zap.Int("events", n), zap.Error(err))
			}
		}
	})
	go func() {
		t := time.NewTicker(b.cfg.FlushInterval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				b.flush()
			case <-b.stop:
				return
			}
		}
	}()
}

// add copia a linha: o buffer de leitura volta ao socket em seguida.
func (b *batcher) add(line []byte, transport, peer string, at time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	r := b.records.AppendEmpty()
	r.Body().SetStr(string(line))
	r.SetObservedTimestamp(pcommon.NewTimestampFromTime(at))
	r.Attributes().PutStr("net.transport", transport)
	r.Attributes().PutStr("net.peer.ip", peer)
	b.bytes += len(line)
	if b.records.Len() >= b.cfg.MaxEvents || b.bytes >= b.cfg.MaxBytes {
		b.flushLocked()
	}
}

func (b *batcher) flush() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.flushLocked()
}

func (b *batcher) flushLocked() {
	if b.records.Len() == 0 || b.out == nil {
		return
	}
	b.out <- b.logs
	b.reset()
}

// close drena o que está em memória. Só depois que ninguém mais chama add.
func (b *batcher) close() {
	close(b.stop)
	b.mu.Lock()
	b.flushLocked()
	close(b.out)
	b.out = nil // um tique atrasado do flush não escreve em canal fechado
	b.mu.Unlock()
	b.wg.Wait()
}
