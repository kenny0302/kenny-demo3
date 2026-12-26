package config

import (
	"time"

	"github.com/kenny0302/plaza/pkg/lifecycle"
)

type Config struct {
	lifecycle.Env

	GRPCAddr  string `envconfig:"GRPC_ADDR" default:":9090"`
	PGDSN     string `envconfig:"PG_DSN" required:"true"`
	RedisAddr string `envconfig:"REDIS_ADDR" default:"localhost:6379"`

	JWTSecret  string        `envconfig:"JWT_SECRET" required:"true"`
	AccessTTL  time.Duration `envconfig:"JWT_ACCESS_TTL" default:"15m"`
	RefreshTTL time.Duration `envconfig:"JWT_REFRESH_TTL" default:"168h"`
	Issuer     string        `envconfig:"JWT_ISSUER" default:"plaza"`

	DevAuthEnabled bool `envconfig:"AUTH_DEV_ENABLED" default:"false"`
}
