// Package credential lê o token que o comando enroll gravou.
package credential

import (
	"fmt"
	"os"
	"strings"
)

// Read é chamado a cada envio: registrar o agente de novo troca o token sem reinício.
func Read(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("arquivo de token %s está vazio", path)
	}
	return token, nil
}
