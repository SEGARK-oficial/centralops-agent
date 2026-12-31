package syslogreceiver

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

const lostMetric = "centralops_agent_lost_events"

func load(t *testing.T, conf map[string]any) *Config {
	t.Helper()
	cfg := createDefaultConfig().(*Config)
	if err := confmap.NewFromStringMap(conf).Unmarshal(cfg); err != nil {
		t.Fatal(err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return cfg
}

// start sobe o receptor nas portas livres do loopback.
func start(t *testing.T, cfg *Config, next consumer.Logs) (*syslogReceiver, *componenttest.Telemetry) {
	t.Helper()
	tel := componenttest.NewTelemetry()
	set := receivertest.NewNopSettings(Type)
	set.TelemetrySettings = tel.NewTelemetrySettings()
	set.ID = component.NewID(Type)
	r, err := newSyslogReceiver(set, cfg, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	return r, tel
}

func send(t *testing.T, network, addr string, lines ...string) {
	t.Helper()
	c, err := net.Dial(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for _, l := range lines {
		if _, err := c.Write([]byte(l)); err != nil {
			t.Fatal(err)
		}
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatal("não aconteceu: ", what)
}

type line struct{ body, transport, peer string }

func lines(batches []plog.Logs) (out []line) {
	for _, b := range batches {
		for _, rl := range b.ResourceLogs().All() {
			for _, sl := range rl.ScopeLogs().All() {
				for _, r := range sl.LogRecords().All() {
					tr, _ := r.Attributes().Get("net.transport")
					ip, _ := r.Attributes().Get("net.peer.ip")
					out = append(out, line{r.Body().Str(), tr.Str(), ip.Str()})
				}
			}
		}
	}
	return out
}

// UDP e TCP saem no MESMO lote, com origem e transporte, e a linha segue crua.
func TestUDPAndTCPShareTheBatch(t *testing.T) {
	cfg := load(t, map[string]any{
		"udp":   map[string]any{"endpoint": "127.0.0.1:0", "sockets": 1},
		"tcp":   map[string]any{"endpoint": "127.0.0.1:0"},
		"batch": map[string]any{"max_events": 4, "flush_interval": "1h"},
	})
	sink := &consumertest.LogsSink{}
	r, _ := start(t, cfg, sink)
	defer func() { _ = r.Shutdown(context.Background()) }()

	send(t, "udp", r.conns[0].LocalAddr().String(), "<13>um\r\n", "\n", "<13>dois \x00")
	send(t, "tcp", r.streams[0].listener.Addr().String(), "<13>três\n<13>quatro\n")
	eventually(t, "um lote de 4", func() bool { return sink.LogRecordCount() == 4 })
	if n := len(sink.AllLogs()); n != 1 {
		t.Fatalf("queria 1 lote, vieram %d", n)
	}
	got := lines(sink.AllLogs())
	for _, want := range []line{
		{"<13>um", "udp", "127.0.0.1"}, {"<13>dois ", "udp", "127.0.0.1"},
		{"<13>três", "tcp", "127.0.0.1"}, {"<13>quatro", "tcp", "127.0.0.1"},
	} {
		if !slices.Contains(got, want) {
			t.Errorf("faltou %+v em %+v", want, got)
		}
	}
}

func TestBatchLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		batch map[string]any
		want  []int
	}{
		"eventos": {map[string]any{"max_events": 2, "flush_interval": "1h"}, []int{2, 2}},
		"bytes":   {map[string]any{"max_bytes": 25, "flush_interval": "1h"}, []int{3}},
		"tempo":   {map[string]any{"flush_interval": "20ms"}, []int{4}},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := load(t, map[string]any{"udp": map[string]any{"endpoint": "127.0.0.1:0", "sockets": 1}, "batch": tc.batch})
			sink := &consumertest.LogsSink{}
			b := newBatcher(cfg.Batch, sink, componenttest.NewNopTelemetrySettings().Logger, nil)
			for range 4 {
				b.add([]byte("dez bytes!"), "udp", "192.0.2.10", time.Now())
			}
			b.start(t.Context())
			defer b.close()
			eventually(t, name, func() bool {
				var got []int
				for _, l := range sink.AllLogs() {
					got = append(got, l.LogRecordCount())
				}
				return slices.Equal(got, tc.want)
			})
		})
	}
}

// Fila cheia a jusante segura o TCP; quando ela abre, nada faltou.
func TestTCPBackpressureLosesNothing(t *testing.T) {
	const total = 500
	open := make(chan struct{})
	sink := &consumertest.LogsSink{}
	next, _ := consumer.NewLogs(func(ctx context.Context, l plog.Logs) error {
		<-open
		return sink.ConsumeLogs(ctx, l)
	})
	cfg := load(t, map[string]any{
		"tcp":   map[string]any{"endpoint": "127.0.0.1:0"},
		"batch": map[string]any{"max_events": 10, "flush_interval": "10ms"},
	})
	r, _ := start(t, cfg, next)
	defer func() { _ = r.Shutdown(context.Background()) }()
	msgs := make([]string, total)
	for i := range msgs {
		msgs[i] = fmt.Sprintf("<13>seq=%d\n", i)
	}
	send(t, "tcp", r.streams[0].listener.Addr().String(), msgs...)
	time.Sleep(300 * time.Millisecond)
	if n := sink.LogRecordCount(); n != 0 {
		t.Fatalf("%d eventos passaram pela fila fechada", n)
	}
	close(open)
	eventually(t, "todos os eventos", func() bool { return sink.LogRecordCount() >= total })
	seen := map[string]bool{}
	for _, l := range lines(sink.AllLogs()) {
		seen[l.body] = true
	}
	if len(seen) != total {
		t.Fatalf("%d eventos distintos, queria %d", len(seen), total)
	}
}

// tlsFiles grava um certificado de servidor e devolve o cliente que confia nele.
func tlsFiles(t *testing.T) (cert, key string, client *tls.Config) {
	t.Helper()
	s := httptest.NewUnstartedServer(nil)
	s.StartTLS()
	defer s.Close()
	pool := x509.NewCertPool()
	pool.AddCert(s.Certificate())
	der, err := x509.MarshalPKCS8PrivateKey(s.TLS.Certificates[0].PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	cert, key = filepath.Join(dir, "srv.crt"), filepath.Join(dir, "srv.key")
	for path, block := range map[string]*pem.Block{
		cert: {Type: "CERTIFICATE", Bytes: s.Certificate().Raw}, key: {Type: "PRIVATE KEY", Bytes: der},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return cert, key, &tls.Config{RootCAs: pool, ServerName: "example.com"}
}

// Contagem de octetos, mensagem de várias linhas e silêncio no meio, em TCP e TLS.
func TestStreamFraming(t *testing.T) {
	cert, key, client := tlsFiles(t)
	cfg := load(t, map[string]any{
		"tcp":   map[string]any{"endpoint": "127.0.0.1:0"},
		"tls":   map[string]any{"endpoint": "127.0.0.1:0", "cert_file": cert, "key_file": key},
		"batch": map[string]any{"flush_interval": "10ms"},
	})
	for i, name := range []string{"tcp", "tls"} {
		t.Run(name, func(t *testing.T) {
			sink := &consumertest.LogsSink{}
			r, _ := start(t, cfg, sink)
			defer func() { _ = r.Shutdown(context.Background()) }()
			conn, err := net.Dial("tcp", r.streams[i].listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			if name == "tls" {
				conn = tls.Client(conn, client)
			}
			defer conn.Close()
			write := func(s string) {
				if _, err := conn.Write([]byte(s)); err != nil {
					t.Fatal(err)
				}
			}
			write("9 <13>a\nb\nc<13>sem tamanho\ncontinua\n")
			// O silêncio fecha a segunda mensagem sem a conexão fechar...
			eventually(t, "duas mensagens", func() bool { return sink.LogRecordCount() == 2 })
			// ...e a conexão continua servindo depois dele.
			write("<13>depois\n<13>fim\x00")
			eventually(t, "quatro mensagens", func() bool { return sink.LogRecordCount() == 4 })
			var got []string
			for _, l := range lines(sink.AllLogs()) {
				if l.transport != name || l.peer != "127.0.0.1" {
					t.Errorf("origem errada: %+v", l)
				}
				got = append(got, l.body)
			}
			wantFrames(t, got, "<13>a\nb\nc", "<13>sem tamanho\ncontinua", "<13>depois", "<13>fim")
		})
	}
}

func TestDatagramWithSeveralMessages(t *testing.T) {
	cfg := load(t, map[string]any{
		"udp":   map[string]any{"endpoint": "127.0.0.1:0", "sockets": 1},
		"batch": map[string]any{"flush_interval": "10ms"},
	})
	sink := &consumertest.LogsSink{}
	r, _ := start(t, cfg, sink)
	defer func() { _ = r.Shutdown(context.Background()) }()
	send(t, "udp", r.conns[0].LocalAddr().String(), "<13>um\n<13>dois\ncontinua\n", "9 <13>três", "sem pri")
	eventually(t, "quatro mensagens", func() bool { return sink.LogRecordCount() == 4 })
	var got []string
	for _, l := range lines(sink.AllLogs()) {
		got = append(got, l.body)
	}
	wantFrames(t, got, "<13>um", "<13>dois\ncontinua", "<13>três", "sem pri")
}

func active(r *syslogReceiver) int {
	r.streams[0].mu.Lock()
	defer r.streams[0].mu.Unlock()
	return len(r.streams[0].conns)
}

func TestConnectionLimitPerIP(t *testing.T) {
	cfg := load(t, map[string]any{"tcp": map[string]any{"endpoint": "127.0.0.1:0", "max_connections_per_ip": 2}})
	r, _ := start(t, cfg, &consumertest.LogsSink{})
	defer func() { _ = r.Shutdown(context.Background()) }()
	s := r.streams[0]
	open := func() net.Conn {
		c, err := net.Dial("tcp", s.listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	first := open()
	open()
	eventually(t, "duas conexões", func() bool { return active(r) == 2 })
	third := open()
	_ = third.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := third.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("a terceira conexão ficou aberta: %v", err)
	}
	first.Close()
	eventually(t, "a vaga voltar", func() bool { return active(r) == 1 })
	open()
	eventually(t, "a conexão nova", func() bool { return active(r) == 2 })
}

// Encerrar entrega o que o kernel já recebeu: para o remetente, ele foi entregue.
func TestShutdownReadsWhatAlreadyArrived(t *testing.T) {
	const total = 20_000
	cfg := load(t, map[string]any{"tcp": map[string]any{"endpoint": "127.0.0.1:0"}, "batch": map[string]any{"flush_interval": "1h"}})
	sink := &consumertest.LogsSink{}
	r, _ := start(t, cfg, sink)
	var all strings.Builder
	for i := range total {
		fmt.Fprintf(&all, "<13>seq=%d\n", i)
	}
	conn, err := net.Dial("tcp", r.streams[0].listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close() // continua aberta durante o encerramento
	eventually(t, "a conexão ser atendida", func() bool { return active(r) == 1 })
	if _, err := conn.Write([]byte(all.String())); err != nil {
		t.Fatal(err)
	}
	if err := r.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := sink.LogRecordCount(); n != total {
		t.Fatalf("entregou %d de %d", n, total)
	}
}

// Um remetente que não para não pode segurar o encerramento.
func TestShutdownCutsASenderThatNeverStops(t *testing.T) {
	cfg := load(t, map[string]any{"tcp": map[string]any{"endpoint": "127.0.0.1:0"}})
	r, _ := start(t, cfg, &consumertest.LogsSink{})
	conn, err := net.Dial("tcp", r.streams[0].listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	go func() {
		for {
			if _, err := conn.Write([]byte("<13>x\n")); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	eventually(t, "a conexão ser atendida", func() bool { return active(r) == 1 })
	began := time.Now()
	if err := r.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > drainLimit+time.Second {
		t.Fatalf("encerrou em %s", took)
	}
}

func TestShutdownFlushesMemory(t *testing.T) {
	cfg := load(t, map[string]any{
		"udp":   map[string]any{"endpoint": "127.0.0.1:0", "sockets": 1},
		"batch": map[string]any{"flush_interval": "1h"},
	})
	sink := &consumertest.LogsSink{}
	r, tel := start(t, cfg, sink)
	send(t, "udp", r.conns[0].LocalAddr().String(), "<13>a", "<13>b")
	eventually(t, "leitura do socket", func() bool {
		return sum(t, tel, "centralops_agent_received_events") == 2
	})
	if err := r.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := sink.LogRecordCount(); n != 2 {
		t.Fatalf("o encerramento entregou %d de 2", n)
	}
}

// Encerrar com a fila cheia não pode travar o processo; o que só existia em
// memória é contado, não some calado.
func TestShutdownWithFullQueueCountsLoss(t *testing.T) {
	next, _ := consumer.NewLogs(func(ctx context.Context, _ plog.Logs) error {
		<-ctx.Done()
		return errors.New("fila cheia")
	})
	cfg := load(t, map[string]any{
		"udp":   map[string]any{"endpoint": "127.0.0.1:0", "sockets": 1},
		"batch": map[string]any{"max_events": 1},
	})
	r, tel := start(t, cfg, next)
	send(t, "udp", r.conns[0].LocalAddr().String(), "<13>a", "<13>b", "<13>c")
	eventually(t, "leitura do socket", func() bool {
		return sum(t, tel, "centralops_agent_received_events") == 3
	})
	began := time.Now()
	if err := r.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > shutdownGrace+2*time.Second {
		t.Fatalf("encerrou em %s", took)
	}
	if n := sum(t, tel, lostMetric); n != 3 {
		t.Fatalf("contou %d perdidos, queria 3", n)
	}
}

func TestValidate(t *testing.T) {
	udp := map[string]any{"endpoint": "127.0.0.1:0"}
	for name, conf := range map[string]map[string]any{
		"sem fonte":           {},
		"udp sem porta":       {"udp": map[string]any{"endpoint": ""}},
		"zero sockets":        {"udp": map[string]any{"endpoint": "127.0.0.1:0", "sockets": 0}},
		"acima do servidor":   {"udp": udp, "batch": map[string]any{"max_events": 20001}},
		"sem intervalo":       {"udp": udp, "batch": map[string]any{"flush_interval": "0s"}},
		"lote de zero bytes":  {"udp": udp, "batch": map[string]any{"max_bytes": 0}},
		"lote de zero linhas": {"udp": udp, "batch": map[string]any{"max_events": 0}},
		"tcp sem porta":       {"tcp": map[string]any{"endpoint": ""}},
		"tcp sem conexões":    {"tcp": map[string]any{"max_connections": 0}},
		"tls sem certificado": {"tls": map[string]any{"endpoint": "127.0.0.1:0"}},
		"mensagem gigante":    {"udp": udp, "max_message_bytes": 2 << 20},
	} {
		cfg := createDefaultConfig().(*Config)
		if err := confmap.NewFromStringMap(conf).Unmarshal(cfg); err != nil {
			t.Fatal(err)
		}
		if cfg.Validate() == nil {
			t.Errorf("%s: aceito", name)
		}
	}
}

func sum(t *testing.T, tel *componenttest.Telemetry, name string) (total int64) {
	t.Helper()
	m, err := tel.GetMetric(name)
	if err != nil {
		return 0
	}
	for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
		total += p.Value
	}
	return total
}
