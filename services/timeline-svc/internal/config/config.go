package config

import "github.com/kenny0302/plaza/pkg/lifecycle"

type Config struct {
	lifecycle.Env

	GRPCAddr  string `envconfig:"GRPC_ADDR" default:":9092"`
	RedisAddr string `envconfig:"REDIS_ADDR" default:"localhost:6379"`
	NATSURL   string `envconfig:"NATS_URL" required:"true"`

	SocialSvcAddr string `envconfig:"SOCIAL_SVC_ADDR" default:"localhost:9093"`
	PostSvcAddr   string `envconfig:"POST_SVC_ADDR" default:"localhost:9091"`

	HomeCapSize int64 `envconfig:"HOME_CAP_SIZE" default:"1000"`
}
