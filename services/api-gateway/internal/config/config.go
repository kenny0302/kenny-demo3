package config

import "github.com/kenny0302/plaza/pkg/lifecycle"

type Config struct {
	lifecycle.Env

	HTTPAddr string `envconfig:"HTTP_ADDR" default:":8080"`
	BaseURL  string `envconfig:"BASE_URL" default:"http://localhost:8080"`

	AuthSvcAddr     string `envconfig:"AUTH_SVC_ADDR" default:"localhost:9090"`
	PostSvcAddr     string `envconfig:"POST_SVC_ADDR" default:"localhost:9091"`
	TimelineSvcAddr string `envconfig:"TIMELINE_SVC_ADDR" default:"localhost:9092"`
	SocialSvcAddr   string `envconfig:"SOCIAL_SVC_ADDR" default:"localhost:9093"`

	JWTSecret string `envconfig:"JWT_SECRET" required:"true"`
	Issuer    string `envconfig:"JWT_ISSUER" default:"plaza"`

	// Google OAuth — leave empty in dev to disable the /auth/google/* routes.
	GoogleClientID     string `envconfig:"GOOGLE_CLIENT_ID"`
	GoogleClientSecret string `envconfig:"GOOGLE_CLIENT_SECRET"`
	GoogleRedirectURL  string `envconfig:"GOOGLE_REDIRECT_URL" default:"http://localhost:8080/auth/google/callback"`

	DevAuthEnabled bool `envconfig:"AUTH_DEV_ENABLED" default:"false"`
}
