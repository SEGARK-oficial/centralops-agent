package syslogreceiver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
)

const (
	maxDatagram = 64 << 10
	// shutdownGrace: quanto o encerramento espera uma fila cheia abrir espaço
	// antes de desistir do que só existe em memória. Cabe nos 10 s do Docker.
	shutdownGrace = 5 * time.Second
)

type syslogReceiver struct {
	cfg       *Config
	settings  receiver.Settings
	batcher   *batcher
	streams   []*streamListener
	conns     []*net.UDPConn
	readers   sync.WaitGroup
	cancel    context.CancelFunc
	received  map[string]receivedCounter // por transporte
	truncated metric.Int64Counter
	meter     metric.Meter
}

type receivedCounter struct {
	metric.Int64Counter
	attrs metric.AddOption
}

func newSyslogReceiver(set receiver.Settings, cfg *Config, next consumer.Logs) (*syslogReceiver, error) {
	r := &syslogReceiver{cfg: cfg, settings: set, meter: set.MeterProvider.Meter(Type.String())}
	received, errR := r.meter.Int64Counter("centralops_agent_received_events",
		metric.WithDescription("Eventos syslog recebidos, por transporte."))
	lost, errL := r.meter.Int64Counter("centralops_agent_lost_events",
		metric.WithDescription("Eventos perdidos entre a memória e a fila em disco."))
	truncated, errT := r.meter.Int64Counter("centralops_agent_truncated_events",
		metric.WithDescription("Mensagens cortadas em max_message_bytes."))
	if err := errors.Join(errR, errL, errT); err != nil {
		return nil, err
	}
	r.truncated = truncated
	r.received = map[string]receivedCounter{}
	for _, t := range []string{"udp", "tcp", "tls"} {
		r.received[t] = receivedCounter{received, metric.WithAttributeSet(attribute.NewSet(attribute.String("transport", t)))}
	}
	r.batcher = newBatcher(cfg.Batch, next, set.Logger, lost)
	return r, nil
}

func (r *syslogReceiver) Start(startCtx context.Context, _ component.Host) error {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.batcher.start(ctx)
	if tcp := r.cfg.TCP.Get(); tcp != nil {
		if err := r.listenStream(ctx, *tcp, "tcp", nil); err != nil {
			return err
		}
	}
	if t := r.cfg.TLS.Get(); t != nil {
		tlsCfg, err := t.LoadTLSConfig(startCtx)
		if err != nil {
			return fmt.Errorf("tls: %w", err)
		}
		if err := r.listenStream(ctx, t.TCPConfig, "tls", tlsCfg); err != nil {
			return err
		}
	}
	udp := r.cfg.UDP.Get()
	if udp == nil {
		return nil
	}
	endpoint := udp.Endpoint
	for range udp.Sockets {
		conn, err := listenUDP(ctx, endpoint, udp.Sockets > 1)
		if err != nil {
			return err
		}
		r.conns = append(r.conns, conn)
		endpoint = conn.LocalAddr().String() // porta 0: os demais usam a que saiu
		r.setReceiveBuffer(conn, udp.ReceiveBufferBytes)
	}
	if err := r.observeDrops(); err != nil {
		return err
	}
	for _, conn := range r.conns {
		r.readers.Go(func() { r.read(conn) })
	}
	return nil
}

// accept entrega uma mensagem já separada ao lote.
func (r *syslogReceiver) accept(line []byte, transport, peer string) {
	r.batcher.add(line, transport, peer, time.Now())
	c := r.received[transport]
	c.Add(context.Background(), 1, c.attrs)
}

func (r *syslogReceiver) countTruncated(n int) {
	if n > 0 {
		r.truncated.Add(context.Background(), int64(n))
	}
}

// setReceiveBuffer registra o que o kernel DEU, não o que foi pedido: acima de
// rmem_max ele corta sem erro, e o corte só aparece como perda numa rajada.
func (r *syslogReceiver) setReceiveBuffer(conn *net.UDPConn, want int) {
	got, err := setReceiveBuffer(conn, want)
	log := r.settings.Logger.With(zap.Stringer("endpoint", conn.LocalAddr()),
		zap.Int("requested_bytes", want), zap.Int("effective_bytes", got))
	switch {
	case err != nil:
		log.Warn("não foi possível ajustar o buffer do socket UDP", zap.Error(err))
	case got < want:
		log.Warn("buffer do socket UDP menor que o pedido: aumente net.core.rmem_max")
	default:
		log.Info("socket UDP pronto")
	}
}

func (r *syslogReceiver) observeDrops() error {
	_, err := r.meter.Int64ObservableCounter("centralops_agent_udp_kernel_drops",
		metric.WithDescription("Datagramas que o kernel descartou por buffer cheio."),
		metric.WithInt64Callback(func(_ context.Context, o metric.Int64Observer) error {
			var total int64
			for _, conn := range r.conns {
				n, err := kernelDrops(conn)
				if err != nil {
					// Socket fechado ou sistema sem o contador: melhor não ter a
					// série do que publicar um zero que ninguém mediu.
					return nil
				}
				total += int64(n)
			}
			o.Observe(total)
			return nil
		}))
	return err
}

func (r *syslogReceiver) read(conn *net.UDPConn) {
	buf := make([]byte, maxDatagram) // um por socket, reaproveitado a cada leitura
	var lastAddr netip.Addr
	var peer string
	for {
		n, from, err := conn.ReadFromUDPAddrPort(buf)
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			r.settings.Logger.Warn("erro de leitura no socket UDP", zap.Error(err))
			time.Sleep(10 * time.Millisecond) // erro persistente não vira laço quente
			continue
		}
		if a := from.Addr(); a != lastAddr {
			lastAddr, peer = a, a.Unmap().WithZone("").String()
		}
		r.datagram(buf[:n], peer)
	}
}

// datagram: a RFC 5426 manda uma mensagem por datagrama, mas há remetente que junta
// várias. A regra do TCP separa as que têm <PRI> e mantém a quebra de linha interna.
func (r *syslogReceiver) datagram(data []byte, peer string) {
	line := bytes.TrimRight(data, "\r\n\x00")
	if len(line) == 0 {
		return
	}
	if line[0] == '<' && bytes.IndexAny(line, "\n\x00") < 0 && len(line) <= r.cfg.MaxMessageBytes {
		r.accept(line, "udp", peer) // o caso comum, sem copiar
		return
	}
	f := framer{max: r.cfg.MaxMessageBytes}
	emit := func(m []byte) { r.accept(m, "udp", peer) }
	f.feed(data, emit)
	f.flush(emit)
	r.countTruncated(f.truncated)
}

func (r *syslogReceiver) Shutdown(context.Context) error {
	if r.cancel == nil {
		return nil // nunca subiu
	}
	defer time.AfterFunc(shutdownGrace, r.cancel).Stop()
	for _, conn := range r.conns {
		_ = conn.Close()
	}
	var stopping sync.WaitGroup
	for _, s := range r.streams {
		stopping.Go(s.shutdown)
	}
	stopping.Wait()
	r.readers.Wait()
	r.batcher.close()
	r.cancel()
	return nil
}
