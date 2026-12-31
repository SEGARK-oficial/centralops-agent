// O agente do CentralOps: recebe syslog na rede do cliente, guarda em disco e
// entrega por HTTPS. É uma distribuição do OpenTelemetry Collector com três
// componentes nossos e o comando enroll.
package main

import (
	"os"

	"github.com/SEGARK-oficial/centralops-agent/centralopsexporter"
	"github.com/SEGARK-oficial/centralops-agent/heartbeat"
	"github.com/SEGARK-oficial/centralops-agent/syslogreceiver"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/filestorage"
	"github.com/spf13/cobra"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/envprovider"
	"go.opentelemetry.io/collector/confmap/provider/fileprovider"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/otelcol"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/service/telemetry/otelconftelemetry"
)

const (
	name       = "centralops-agent"
	configDir  = "/etc/centralops-agent"
	storageDir = "/var/lib/centralops-agent"
)

var version = "dev" // -ldflags "-X main.version=…"

func main() {
	if err := command().Execute(); err != nil {
		os.Exit(1) // o cobra já escreveu o erro
	}
}

func command() *cobra.Command {
	cmd := otelcol.NewCommand(otelcol.CollectorSettings{
		BuildInfo: component.BuildInfo{Command: name, Description: "Agente de coleta do CentralOps", Version: version},
		Factories: factories,
		ConfigProviderSettings: otelcol.ConfigProviderSettings{ResolverSettings: confmap.ResolverSettings{
			URIs: []string{"file:" + configDir + "/config.yaml"},
			// Só variável de ambiente e arquivo. Sem o provider yaml, --set não funciona e
			// nada sensível entra pela linha de comando; sem os http(s), não existe
			// configuração remota.
			ProviderFactories: []confmap.ProviderFactory{envprovider.NewFactory(), fileprovider.NewFactory()},
		}},
	})
	cmd.AddCommand(enrollCommand())
	return cmd
}

func factories() (otelcol.Factories, error) {
	f := otelcol.Factories{Telemetry: otelconftelemetry.NewFactory()}
	var err error
	if f.Receivers, err = otelcol.MakeFactoryMap[receiver.Factory](syslogreceiver.NewFactory()); err != nil {
		return f, err
	}
	if f.Exporters, err = otelcol.MakeFactoryMap[exporter.Factory](centralopsexporter.NewFactory()); err != nil {
		return f, err
	}
	f.Extensions, err = otelcol.MakeFactoryMap[extension.Factory](filestorage.NewFactory(), heartbeat.NewFactory())
	return f, err
}
