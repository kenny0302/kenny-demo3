package config

import "github.com/kenny0302/plaza/pkg/lifecycle"

type Config struct {
	lifecycle.Env

	GRPCAddr string `envconfig:"GRPC_ADDR" default:":9091"`
	BaseURL  string `envconfig:"BASE_URL" default:"http://localhost:8080"`

	PGDSN   string `envconfig:"PG_DSN" required:"true"`
	NATSURL string `envconfig:"NATS_URL" required:"true"`
}
