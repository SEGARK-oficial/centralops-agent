package main

import (
	"bytes"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// fakeCore responde ao registro e guarda o que recebeu.
type fakeCore struct {
	*httptest.Server
	status int
	reply  string
	got    []map[string]string
}

func newFakeCore(t *testing.T) *fakeCore {
	c := &fakeCore{status: 200, reply: `{"agent_id":7,"name":"Matriz","token":"coa_7_segredo"}`}
	c.Server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		body := map[string]string{"path": r.URL.Path}
		_ = json.Unmarshal(raw, &body)
		c.got = append(c.got, body)
		if c.status == http.StatusFound {
			w.Header().Set("Location", c.URL+"/outro")
		}
		w.WriteHeader(c.status)
		_, _ = io.WriteString(w, c.reply)
	}))
	t.Cleanup(c.Close)
	return c
}

func (c *fakeCore) enrollment(t *testing.T) *enrollment {
	t.Helper()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	block := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.Certificate().Raw})
	if err := os.WriteFile(ca, block, 0o600); err != nil {
		t.Fatal(err)
	}
	return &enrollment{url: c.URL + "/", code: "coe_7_abc_def", caFile: ca, configDir: t.TempDir(), storageDir: t.TempDir()}
}

func read(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestEnrollWritesCredentialAndKeepsOtherSettings(t *testing.T) {
	c := newFakeCore(t)
	e := c.enrollment(t)
	envPath, tokenPath := filepath.Join(e.configDir, "agent.env"), filepath.Join(e.configDir, "token")
	if err := os.WriteFile(envPath, []byte("# do administrador\nNO_PROXY=10.0.0.0/8\nCENTRALOPS_URL=\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := e.run(&out); err != nil {
		t.Fatal(err)
	}
	if got := read(t, tokenPath); got != "coa_7_segredo\n" {
		t.Fatalf("token %q", got)
	}
	want := "# do administrador\nNO_PROXY=10.0.0.0/8\nCENTRALOPS_URL=" + c.URL + "\nCENTRALOPS_AGENT_ID=7\nCENTRALOPS_CA_FILE=" + e.caFile + "\n"
	if got := read(t, envPath); got != want {
		t.Fatalf("\nveio  %q\nqueria %q", got, want)
	}
	for _, p := range []string{envPath, tokenPath} {
		if info, _ := os.Stat(p); info.Mode().Perm() != 0o640 {
			t.Errorf("%s com permissão %v", p, info.Mode())
		}
	}
	if entries, _ := os.ReadDir(e.configDir); len(entries) != 2 {
		t.Errorf("sobrou arquivo temporário: %v", entries)
	}
	if strings.Contains(out.String(), "segredo") || !strings.Contains(out.String(), `"Matriz"`) || !strings.Contains(out.String(), "systemctl restart") {
		t.Errorf("saída: %s", out.String())
	}
	if len(c.got) != 1 || c.got[0]["code"] != "coe_7_abc_def" || c.got[0]["path"] != "/api/ingest/agent/enroll" || c.got[0]["hostname"] == "" {
		t.Errorf("pedido: %v", c.got)
	}
}

// Erro não pode gastar o código à toa nem estragar um registro que já funciona.
func TestEnrollFailureChangesNothing(t *testing.T) {
	for name, tc := range map[string]struct {
		change func(*fakeCore, *enrollment)
		want   string
		sent   int
	}{
		"código recusado":   {func(c *fakeCore, _ *enrollment) { c.status = 401 }, "já usado", 1},
		"excesso":           {func(c *fakeCore, _ *enrollment) { c.status = 429 }, "tentativas", 1},
		"CentralOps antigo": {func(c *fakeCore, _ *enrollment) { c.status = 404 }, "versão", 1},
		"redirecionamento":  {func(c *fakeCore, _ *enrollment) { c.status = 302 }, "302", 1},
		"página qualquer":   {func(c *fakeCore, _ *enrollment) { c.reply = "<html>" }, "não veio do CentralOps", 1},
		"código cortado":    {func(_ *fakeCore, e *enrollment) { e.code = "coe_7" }, "coe_", 0},
		"token no lugar":    {func(_ *fakeCore, e *enrollment) { e.code = "coa_7_x" }, "coe_", 0},
		"sem https":         {func(_ *fakeCore, e *enrollment) { e.url = "http://centralops.example.com" }, "https://", 0},
		"pasta inexistente": {func(_ *fakeCore, e *enrollment) { e.configDir += "/nada" }, "sudo", 0},
		"CA desconhecida":   {func(_ *fakeCore, e *enrollment) { e.caFile = "" }, "--ca-file", 0},
	} {
		t.Run(name, func(t *testing.T) {
			c := newFakeCore(t)
			c.Config.ErrorLog = nil
			e := c.enrollment(t)
			before := "coa_antigo\n"
			_ = os.WriteFile(filepath.Join(e.configDir, "token"), []byte(before), 0o640)
			dir := e.configDir
			tc.change(c, e)
			err := e.run(io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("erro %v, queria algo com %q", err, tc.want)
			}
			if got := read(t, filepath.Join(dir, "token")); got != before {
				t.Fatalf("o token anterior virou %q", got)
			}
			if len(c.got) != tc.sent {
				t.Fatalf("%d pedidos, queria %d", len(c.got), tc.sent)
			}
		})
	}
}

// Fila de um agente não pode sair com a credencial de outro, que pode ser de outro cliente.
func TestEnrollRefusesAnotherAgentsQueue(t *testing.T) {
	c := newFakeCore(t)
	e := c.enrollment(t)
	if err := e.run(io.Discard); err != nil {
		t.Fatal(err)
	}
	queue := filepath.Join(e.storageDir, "exporter_centralops__logs")
	if err := os.WriteFile(queue, []byte("eventos"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := e.run(&out); err != nil { // o mesmo agente, com código novo
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "restart") {
		t.Errorf("pediu reinício sem precisar: %s", out.String())
	}
	e.code = "coe_8_abc"
	sent := len(c.got)
	if err := e.run(io.Discard); err == nil || !strings.Contains(err.Error(), "agente 7") {
		t.Fatalf("trocou de agente com fila no disco: %v", err)
	}
	if len(c.got) != sent {
		t.Fatal("o código foi gasto antes da recusa")
	}
	if err := os.Remove(queue); err != nil {
		t.Fatal(err)
	}
	if err := e.run(io.Discard); err != nil {
		t.Fatal(err)
	}
}

func TestEnrollReadsTheCodeFromStdin(t *testing.T) {
	c := newFakeCore(t)
	e := c.enrollment(t)
	cmd := command()
	cmd.SetArgs([]string{"enroll", "--url", e.url, "--ca-file", e.caFile, "--config-dir", e.configDir, "--storage-dir", e.storageDir})
	cmd.SetIn(strings.NewReader("coe_7_digitado\n"))
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	if c.got[0]["code"] != "coe_7_digitado" {
		t.Fatalf("pedido: %v", c.got)
	}
}

// A configuração do pacote tem de ser aceita por este binário, com e sem CA própria.
func TestPackagedConfigIsValid(t *testing.T) {
	t.Setenv(envURL, "https://centralops.example.com")
	for _, ca := range []string{"", "/etc/centralops-agent/ca.pem"} {
		t.Setenv(envCA, ca)
		raw := read(t, "packaging/config.yaml")
		path := filepath.Join(t.TempDir(), "config.yaml")
		if err := os.WriteFile(path, []byte(strings.ReplaceAll(raw, storageDir, t.TempDir())), 0o600); err != nil {
			t.Fatal(err)
		}
		cmd := command()
		cmd.SetArgs([]string{"validate", "--config=file:" + path})
		if err := cmd.Execute(); err != nil {
			t.Fatalf("CA %q: %v", ca, err)
		}
	}
}

func TestTokenCannotComeFromTheCommandLine(t *testing.T) {
	cmd := command()
	cmd.SetArgs([]string{"validate", "--config=file:packaging/config.yaml", "--set=exporters.centralops.token_file=/x"})
	cmd.SetErr(io.Discard)
	if cmd.Execute() == nil {
		t.Fatal("--set foi aceito")
	}
}
