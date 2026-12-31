package syslogreceiver

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

const (
	handshakeTimeout = 10 * time.Second
	// No encerramento cada conexão lê o que já chegou até drainIdle de silêncio. Quem
	// não para de enviar é cortado em drainLimit.
	drainIdle  = 100 * time.Millisecond
	drainLimit = 2 * time.Second
	// logEvery limita o aviso que um remetente mal configurado repetiria sem fim.
	logEvery = time.Minute
)

// streamListener atende uma porta TCP ou TLS.
type streamListener struct {
	r         *syslogReceiver
	cfg       TCPConfig
	transport string
	tls       *tls.Config // nil em TCP
	listener  net.Listener
	wg        sync.WaitGroup
	stopAt    atomic.Int64 // limite do encerramento, em ns; zero = no ar

	mu    sync.Mutex
	conns map[net.Conn]string // conexão -> IP
	perIP map[string]int

	refused, handshake throttle
}

func (r *syslogReceiver) listenStream(ctx context.Context, cfg TCPConfig, transport string, tlsCfg *tls.Config) error {
	// Derruba em ~2 min a conexão cujo outro lado sumiu. Não há corte por ociosidade:
	// fonte quieta é normal, e fechar faria o remetente perder a próxima mensagem.
	lc := net.ListenConfig{KeepAliveConfig: net.KeepAliveConfig{
		Enable: true, Idle: time.Minute, Interval: 15 * time.Second, Count: 4,
	}}
	l, err := lc.Listen(ctx, "tcp", cfg.Endpoint)
	if err != nil {
		return err
	}
	s := &streamListener{
		r: r, cfg: cfg, transport: transport, tls: tlsCfg, listener: l,
		conns: map[net.Conn]string{}, perIP: map[string]int{},
	}
	r.streams = append(r.streams, s)
	s.wg.Go(s.accept)
	r.settings.Logger.Info("porta pronta", zap.String("transport", transport), zap.Stringer("endpoint", l.Addr()))
	return nil
}

func (s *streamListener) accept() {
	for {
		conn, err := s.listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			s.r.settings.Logger.Warn("não foi possível aceitar a conexão", zap.String("transport", s.transport), zap.Error(err))
			time.Sleep(time.Second) // sem descritores: insistir só queima CPU
			continue
		}
		ip := peerIP(conn.RemoteAddr())
		if !s.admit(conn, ip) {
			_ = conn.Close()
			if s.refused.allow() {
				s.r.settings.Logger.Warn("limite de conexões atingido, conexão recusada",
					zap.String("transport", s.transport), zap.String("peer", ip),
					zap.Int("max_connections", s.cfg.MaxConnections), zap.Int("max_connections_per_ip", s.cfg.MaxConnectionsPerIP))
			}
			continue
		}
		s.wg.Go(func() {
			defer s.release(conn, ip)
			s.serve(conn, ip)
		})
	}
}

func (s *streamListener) admit(conn net.Conn, ip string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopAt.Load() != 0 || len(s.conns) >= s.cfg.MaxConnections || s.perIP[ip] >= s.cfg.MaxConnectionsPerIP {
		return false
	}
	s.conns[conn] = ip
	s.perIP[ip]++
	return true
}

func (s *streamListener) release(conn net.Conn, ip string) {
	_ = conn.Close()
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.conns, conn)
	if s.perIP[ip]--; s.perIP[ip] == 0 {
		delete(s.perIP, ip)
	}
}

func (s *streamListener) serve(raw net.Conn, ip string) {
	conn := raw
	if s.tls != nil {
		tc := tls.Server(raw, s.tls)
		ctx, cancel := context.WithTimeout(context.Background(), handshakeTimeout)
		err := tc.HandshakeContext(ctx)
		cancel()
		if err != nil {
			if s.handshake.allow() {
				s.r.settings.Logger.Warn("falha no TLS com o equipamento", zap.String("peer", ip), zap.Error(err))
			}
			return
		}
		conn = tc
	}
	f := framer{max: s.r.cfg.MaxMessageBytes}
	emit := func(m []byte) { s.r.accept(m, s.transport, ip) }
	defer func() {
		f.flush(emit)
		s.r.countTruncated(f.truncated)
	}()
	buf := make([]byte, 32<<10)
	for {
		var deadline time.Time
		if w := f.wait(); w > 0 {
			deadline = time.Now().Add(w)
		}
		_ = conn.SetReadDeadline(deadline)
		// Depois do SetReadDeadline: assim o prazo do encerramento sempre vence.
		if s.stopAt.Load() != 0 {
			_ = conn.SetReadDeadline(s.drainDeadline())
		}
		n, err := conn.Read(buf)
		f.feed(buf[:n], emit)
		if errors.Is(err, os.ErrDeadlineExceeded) && s.stopAt.Load() == 0 {
			f.flush(emit)
			continue
		}
		if err != nil {
			return
		}
	}
}

// shutdown para de aceitar e espera as conexões lerem o que já chegou: para o
// remetente, isso foi entregue.
func (s *streamListener) shutdown() {
	s.stopAt.Store(time.Now().Add(drainLimit).UnixNano())
	_ = s.listener.Close()
	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.SetReadDeadline(s.drainDeadline())
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *streamListener) drainDeadline() time.Time {
	idle, limit := time.Now().Add(drainIdle), time.Unix(0, s.stopAt.Load())
	if limit.Before(idle) {
		return limit
	}
	return idle
}

func peerIP(addr net.Addr) string {
	ap, err := netip.ParseAddrPort(addr.String())
	if err != nil {
		return addr.String()
	}
	return ap.Addr().Unmap().WithZone("").String()
}

// throttle deixa passar um aviso por logEvery.
type throttle struct{ last atomic.Int64 }

func (t *throttle) allow() bool {
	now, last := time.Now().UnixNano(), t.last.Load()
	return (last == 0 || now-last >= int64(logEvery)) && t.last.CompareAndSwap(last, now)
}
