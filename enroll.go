package main

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/spf13/cobra"
)

// Variáveis de agent.env, que o systemd entrega ao serviço.
const (
	envURL     = "CENTRALOPS_URL"
	envCA      = "CENTRALOPS_CA_FILE"
	envAgentID = "CENTRALOPS_AGENT_ID"
)

type enrollment struct {
	url, code, caFile     string
	configDir, storageDir string
}

func enrollCommand() *cobra.Command {
	e := enrollment{}
	cmd := &cobra.Command{
		Use:   "enroll --url https://centralops.example.com --code <código>",
		Short: "Registra este servidor no CentralOps",
		Long: "Troca o código de registro, criado na tela Agentes do CentralOps, pela credencial deste servidor.\n" +
			"Sem --code, o código é lido da entrada padrão e não fica no histórico do shell.",
		Args:         cobra.NoArgs,
		SilenceUsage: true,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if e.code == "" {
				fmt.Fprint(cmd.ErrOrStderr(), "Código de registro: ")
				line, err := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
				if err != nil && !errors.Is(err, io.EOF) {
					return err
				}
				e.code = strings.TrimSpace(line)
			}
			return e.run(cmd.OutOrStdout())
		},
	}
	cmd.Flags().StringVar(&e.url, "url", "", "endereço do CentralOps, com https://")
	cmd.Flags().StringVar(&e.code, "code", "", "código de registro (vale 1 hora, para um servidor)")
	cmd.Flags().StringVar(&e.caFile, "ca-file", "", "certificado da CA, se o CentralOps usa uma CA interna")
	cmd.Flags().StringVar(&e.configDir, "config-dir", configDir, "pasta de configuração do agente")
	cmd.Flags().StringVar(&e.storageDir, "storage-dir", storageDir, "pasta da fila em disco")
	_ = cmd.MarkFlagRequired("url")
	return cmd
}

func (e *enrollment) run(out io.Writer) error {
	base, err := baseURL(e.url)
	if err != nil {
		return err
	}
	agentID, err := agentOf(e.code)
	if err != nil {
		return err
	}
	envPath := filepath.Join(e.configDir, "agent.env")
	env, err := readEnv(envPath)
	if err != nil {
		return fmt.Errorf("não foi possível ler %s (use sudo): %w", envPath, err)
	}
	if err := e.checkQueue(env, base, agentID); err != nil {
		return err
	}
	if e.caFile != "" {
		if e.caFile, err = filepath.Abs(e.caFile); err != nil {
			return err
		}
	} else {
		e.caFile = env.get(envCA)
	}
	// Testar a escrita antes: o código só vale uma vez.
	tokenPath := filepath.Join(e.configDir, "token")
	if err := writeFile(filepath.Join(e.configDir, ".enroll"), nil); err != nil {
		return fmt.Errorf("sem permissão para gravar em %s (use sudo): %w", e.configDir, err)
	}
	_ = os.Remove(filepath.Join(e.configDir, ".enroll"))

	r, err := e.exchange(base, env)
	if err != nil {
		return err
	}
	before := env.bytes()
	env.set(envURL, base)
	env.set(envAgentID, agentID)
	env.set(envCA, e.caFile)
	if err := errors.Join(writeFile(tokenPath, []byte(r.Token+"\n")), writeFile(envPath, env.bytes())); err != nil {
		return fmt.Errorf("o CentralOps aceitou o registro, mas a credencial não foi gravada; gere outro código: %w", err)
	}
	fmt.Fprintf(out, "Pronto. Este servidor é o agente %q no CentralOps.\n\nPara começar a receber:\n  sudo systemctl enable --now %s\n\n", r.Name, name)
	if bytes.Equal(before, env.bytes()) {
		fmt.Fprintln(out, "Se o serviço já estava ligado, ele usa a credencial nova sozinho.")
	} else {
		// O systemd só lê o agent.env quando o serviço sobe.
		fmt.Fprintf(out, "Se o serviço já estava ligado:\n  sudo systemctl restart %s\n", name)
	}
	return nil
}

// checkQueue impede que eventos guardados por um agente saiam com a credencial de
// outro: os dois podem ser de clientes diferentes.
func (e *enrollment) checkQueue(env *envFile, base, agentID string) error {
	oldID, oldURL := env.get(envAgentID), env.get(envURL)
	if oldID == "" || (oldID == agentID && oldURL == base) {
		return nil
	}
	entries, err := os.ReadDir(e.storageDir)
	if errors.Is(err, os.ErrNotExist) || (err == nil && len(entries) == 0) {
		return nil
	}
	if err != nil {
		return err
	}
	return fmt.Errorf("este servidor já foi o agente %s de %s e ainda guarda a fila dele em %s.\n"+
		"Para trocar de agente, pare o serviço e apague a fila (os eventos não enviados se perdem):\n"+
		"  sudo systemctl stop %s\n  sudo find %s -mindepth 1 -delete\n"+
		"Depois rode o registro de novo; o código continua valendo", oldID, oldURL, e.storageDir, name, e.storageDir)
}

type enrollReply struct {
	Name  string `json:"name"`
	Token string `json:"token"`
}

func (e *enrollment) exchange(base string, env *envFile) (*enrollReply, error) {
	client, err := e.client(env)
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	body, err := json.Marshal(map[string]string{
		"code": e.code, "hostname": host, "version": version, "os": runtime.GOOS, "arch": runtime.GOARCH,
	})
	if err != nil {
		return nil, err
	}
	resp, err := client.Post(base+"/api/ingest/agent/enroll", "application/json", bytes.NewReader(body))
	if err != nil {
		var unknownCA x509.UnknownAuthorityError
		if errors.As(err, &unknownCA) {
			return nil, fmt.Errorf("o certificado do CentralOps não é de uma CA conhecida; se a CA é interna, use --ca-file: %w", err)
		}
		return nil, fmt.Errorf("sem conexão com o CentralOps: %w", err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return nil, err
	}
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized:
		return nil, errors.New("código inválido, vencido ou já usado; gere outro na tela Agentes do CentralOps")
	case http.StatusTooManyRequests:
		return nil, errors.New("muitas tentativas; espere alguns minutos e tente de novo")
	case http.StatusNotFound:
		return nil, fmt.Errorf("%s respondeu, mas não aceita agentes: confira o endereço e a versão do CentralOps", base)
	default:
		return nil, fmt.Errorf("o CentralOps respondeu %s: %.200q", resp.Status, raw)
	}
	var r enrollReply
	if err := json.Unmarshal(raw, &r); err != nil || r.Token == "" {
		return nil, fmt.Errorf("a resposta de %s não veio do CentralOps", base)
	}
	return &r, nil
}

func (e *enrollment) client(env *envFile) (*http.Client, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	if e.caFile != "" {
		pem, err := os.ReadFile(e.caFile)
		if err != nil {
			return nil, err
		}
		pool, err := x509.SystemCertPool()
		if err != nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("%s não tem um certificado em PEM", e.caFile)
		}
		tr.TLSClientConfig.RootCAs = pool
	}
	// O sudo limpa o ambiente: o proxy que vale é o que o serviço vai usar.
	if p := env.get("HTTPS_PROXY"); p != "" {
		u, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("HTTPS_PROXY inválido em agent.env: %w", err)
		}
		tr.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		Transport: tr, Timeout: 30 * time.Second,
		// Seguir um redirecionamento mandaria o código para outro endereço.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func baseURL(raw string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Host == "" || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("--url precisa ser um endereço como https://centralops.example.com (veio %q)", raw)
	}
	return strings.TrimRight(u.String(), "/"), nil
}

// agentOf lê o número do agente em "coe_<id>_<segredo>".
func agentOf(code string) (string, error) {
	parts := strings.SplitN(code, "_", 3)
	if len(parts) != 3 || parts[0] != "coe" || parts[1] == "" || strings.Trim(parts[1], "0123456789") != "" || parts[2] == "" {
		return "", errors.New("código em formato inesperado; copie o código inteiro da tela Agentes (ele começa com coe_)")
	}
	return parts[1], nil
}

// envFile preserva as linhas que não são nossas, como HTTPS_PROXY e comentários.
type envFile struct{ lines []string }

func readEnv(path string) (*envFile, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return &envFile{}, nil
	}
	if err != nil {
		return nil, err
	}
	text := strings.TrimRight(string(raw), "\n")
	if text == "" {
		return &envFile{}, nil
	}
	return &envFile{lines: strings.Split(text, "\n")}, nil
}

func (f *envFile) get(key string) string {
	for _, l := range f.lines {
		if v, ok := strings.CutPrefix(strings.TrimSpace(l), key+"="); ok {
			return strings.Trim(v, `"'`)
		}
	}
	return ""
}

func (f *envFile) set(key, value string) {
	for i, l := range f.lines {
		if strings.HasPrefix(strings.TrimSpace(l), key+"=") {
			f.lines[i] = key + "=" + value
			return
		}
	}
	f.lines = append(f.lines, key+"="+value)
}

func (f *envFile) bytes() []byte { return []byte(strings.Join(f.lines, "\n") + "\n") }

// writeFile troca o arquivo de uma vez, legível só pelo root e pelo grupo da pasta
// (centralops-agent, criado pelo pacote).
func writeFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	info, err := os.Stat(dir)
	if err != nil {
		return err
	}
	if st, ok := info.Sys().(*syscall.Stat_t); ok {
		if err := tmp.Chown(-1, int(st.Gid)); err != nil {
			return err
		}
	}
	_, werr := tmp.Write(data)
	if err := errors.Join(werr, tmp.Chmod(0o640), tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
