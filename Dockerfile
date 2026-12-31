# Imagem para a bancada (bench/run.sh). O produto é o pacote .deb ou .rpm.
FROM golang:1.27.5-bookworm AS build
ENV CGO_ENABLED=0 GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN go build -trimpath -ldflags "-s -w" -o /centralops-agent . && mkdir -p /var/lib/centralops-agent

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /centralops-agent /centralops-agent
COPY --from=build --chown=nonroot:nonroot /var/lib/centralops-agent /var/lib/centralops-agent
VOLUME /var/lib/centralops-agent
EXPOSE 514/udp 514/tcp
ENTRYPOINT ["/centralops-agent"]
