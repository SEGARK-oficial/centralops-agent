package heartbeat

import (
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/extension/extensiontest"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

const exposition = `# HELP centralops_agent_received_events_total Eventos
# TYPE centralops_agent_received_events_total counter
centralops_agent_received_events_total{transport="tcp"} 200
centralops_agent_received_events_total{transport="udp",x="a} b"} 1.5e+03
centralops_agent_udp_kernel_drops 7
otelcol_exporter_queue_size{exporter="centralops"} 4096
otelcol_exporter_queue_capacity{exporter="centralops"} 1.073741824e+09
centralops_agent_oldest_batch_age_seconds 12
quebrada{ NaN
`

type server struct {
	*httptest.Server
	bodies chan map[string]any
	status chan int // o que responder a cada sinal; vazio = 200
}

func newServer(t *testing.T) *server {
	s := &server{bodies: make(chan map[string]any, 10), status: make(chan int, 10)}
	s.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		if body == nil {
			body = map[string]any{}
		}
		body["authorization"] = r.Header.Get("Authorization")
		select {
		case code := <-s.status:
			w.WriteHeader(code)
		default:
			fmt.Fprint(w, `{"ok":true}`)
		}
		s.bodies <- body
	}))
	t.Cleanup(s.Close)
	return s
}

func newBeater(t *testing.T, s *server, metricsURL string) (*beater, *observer.ObservedLogs) {
	t.Helper()
	dir := t.TempDir()
	ca, token := filepath.Join(dir, "ca.pem"), filepath.Join(dir, "token")
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: s.Certificate().Raw})
	for path, data := range map[string][]byte{ca: block, token: []byte("coa_7_teste\n")} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	cfg.Endpoint, cfg.TLS.CAFile, cfg.TokenFile, cfg.MetricsURL = s.URL, ca, token, metricsURL
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	cfg.Interval = 20 * time.Millisecond
	set := extensiontest.NewNopSettings(Type)
	set.BuildInfo = component.BuildInfo{Command: "centralops-agent", Version: "1.2.3"}
	core, logs := observer.New(zap.InfoLevel)
	set.Logger = zap.New(core)
	ext, err := NewFactory().Create(t.Context(), set, cfg)
	if err != nil {
		t.Fatal(err)
	}
	b := ext.(*beater)
	b.firstAfter = time.Millisecond
	return b, logs
}

func (s *server) next(t *testing.T) map[string]any {
	t.Helper()
	select {
	case b := <-s.bodies:
		return b
	case <-time.After(5 * time.Second):
		t.Fatal("nenhum sinal em 5 s")
		return nil
	}
}

func start(t *testing.T, b *beater) {
	t.Helper()
	if err := b.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Shutdown(t.Context()) })
}

func TestBeatCarriesTheLocalMetrics(t *testing.T) {
	metrics := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, exposition) }))
	defer metrics.Close()
	s := newServer(t)
	b, _ := newBeater(t, s, metrics.URL)
	start(t, b)
	got := s.next(t)
	for key, want := range map[string]any{
		"authorization": "Bearer coa_7_teste", "version": "1.2.3",
		"received_events": 1700.0, "kernel_drops": 7.0,
		"queue_bytes": 4096.0, "queue_capacity_bytes": 1073741824.0, "oldest_batch_age_s": 12.0,
	} {
		if got[key] != want {
			t.Errorf("%s = %v, queria %v", key, got[key], want)
		}
	}
	// Medida que não existe não vai: zero seria afirmar que nada se perdeu.
	if v, sent := got["lost_events"]; sent {
		t.Errorf("lost_events = %v sem a métrica existir", v)
	}
	if _, err := time.Parse(time.RFC3339, got["started_at"].(string)); err != nil {
		t.Error(err)
	}
}

func TestBeatGoesOutWithoutMetrics(t *testing.T) {
	s := newServer(t)
	b, _ := newBeater(t, s, "http://127.0.0.1:1/metrics")
	start(t, b)
	got := s.next(t)
	if _, sent := got["received_events"]; sent || got["version"] != "1.2.3" {
		t.Fatalf("sinal errado: %v", got)
	}
}

// Horas de servidor fora não enchem o log: uma linha quando para, outra quando volta.
func TestOnlyChangesAreLogged(t *testing.T) {
	metrics := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer metrics.Close()
	s := newServer(t)
	for range 4 {
		s.status <- http.StatusServiceUnavailable
	}
	b, logs := newBeater(t, s, metrics.URL)
	start(t, b)
	for range 6 {
		s.next(t)
	}
	_ = b.Shutdown(t.Context())
	var got []string
	for _, e := range logs.All() {
		got = append(got, e.Message)
	}
	if len(got) != 2 || !strings.Contains(got[0], "não recebeu") || !strings.Contains(got[1], "voltou") {
		t.Fatalf("log: %q", got)
	}
}

func TestValidate(t *testing.T) {
	for name, change := range map[string]func(*Config){
		"sem TLS":            func(c *Config) { c.Endpoint = "http://centralops.example.com" },
		"sem token":          func(c *Config) { c.TokenFile = "" },
		"sem métricas":       func(c *Config) { c.MetricsURL = "" },
		"passa do sem sinal": func(c *Config) { c.Interval = 5 * time.Minute },
	} {
		cfg := NewFactory().CreateDefaultConfig().(*Config)
		cfg.Endpoint, cfg.TokenFile, cfg.MetricsURL = "https://centralops.example.com", "/token", "http://127.0.0.1:1"
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		if change(cfg); cfg.Validate() == nil {
			t.Errorf("%s: aceito", name)
		}
	}
}

func TestOSName(t *testing.T) {
	path := filepath.Join(t.TempDir(), "os-release")
	if err := os.WriteFile(path, []byte("ID=debian\nPRETTY_NAME=\"Debian GNU/Linux 12 (bookworm)\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := osName(path); got != "Debian GNU/Linux 12 (bookworm)" {
		t.Fatalf("veio %q", got)
	}
}
