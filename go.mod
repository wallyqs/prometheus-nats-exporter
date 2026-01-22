module github.com/nats-io/prometheus-nats-exporter

go 1.24.0

toolchain go1.24.7

require (
	github.com/nats-io/gnatsd v1.4.1
	github.com/nats-io/go-nats v0.0.0-00010101000000-000000000000
	github.com/prometheus/client_golang v1.12.0
	github.com/prometheus/client_model v0.2.0
	golang.org/x/crypto v0.46.0
)

require (
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/cespare/xxhash/v2 v2.1.2 // indirect
	github.com/golang/protobuf v1.5.2 // indirect
	github.com/matttproud/golang_protobuf_extensions v1.0.1 // indirect
	github.com/nats-io/nats-server/v2 v2.12.3 // indirect
	github.com/nats-io/nats.go v1.47.0 // indirect
	github.com/nats-io/nkeys v0.4.12 // indirect
	github.com/nats-io/nuid v1.0.1 // indirect
	github.com/prometheus/common v0.32.1 // indirect
	github.com/prometheus/procfs v0.7.3 // indirect
	golang.org/x/sys v0.39.0 // indirect
	google.golang.org/protobuf v1.26.0 // indirect
)

replace github.com/nats-io/go-nats => github.com/nats-io/nats.go v1.8.1
