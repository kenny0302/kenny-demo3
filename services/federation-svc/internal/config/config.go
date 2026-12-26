package config

import (
	"errors"
	"fmt"
	"time"

	"github.com/kenny0302/plaza/pkg/lifecycle"
)

type Config struct {
	lifecycle.Env

	HTTPAddr string `envconfig:"HTTP_ADDR" default:":8081"`
	Domain   string `envconfig:"FEDERATION_DOMAIN" required:"true"` // e.g. "plaza.example"
	BaseURL  string `envconfig:"BASE_URL" required:"true"`          // e.g. "https://plaza.example"

	PGDSN   string `envconfig:"PG_DSN" required:"true"`
	NATSURL string `envconfig:"NATS_URL" required:"true"`

	// Outbound delivery tuning.
	DeliveryWorkers    int           `envconfig:"DELIVERY_WORKERS" default:"4"`
	DeliveryPollEvery  time.Duration `envconfig:"DELIVERY_POLL_EVERY" default:"500ms"`
	DeliveryMaxAttempt int           `envconfig:"DELIVERY_MAX_ATTEMPT" default:"8"`
	DeliveryTimeout    time.Duration `envconfig:"DELIVERY_TIMEOUT" default:"15s"`

	UserAgent string `envconfig:"FED_USER_AGENT" default:"Plaza/0.1 (+https://github.com/kenny0302/plaza)"`

	// FetchAllowInsecure turns the egress policy off for both the actor
	// fetcher and the delivery worker: plain http and loopback/private
	// addresses are allowed. Local dev and tests only.
	FetchAllowInsecure bool `envconfig:"FED_FETCH_ALLOW_INSECURE" default:"false"`
}

// Validate reports settings the delivery worker cannot run with. Each of
// them would otherwise fail quietly at run time: no worker slots or no
// attempts means nothing is ever delivered, and a zero interval or timeout
// panics the ticker or fails every attempt at once.
func (c Config) Validate() error {
	var errs []error
	if c.DeliveryWorkers < 1 {
		errs = append(errs, fmt.Errorf("DELIVERY_WORKERS must be at least 1, got %d", c.DeliveryWorkers))
	}
	if c.DeliveryPollEvery <= 0 {
		errs = append(errs, fmt.Errorf("DELIVERY_POLL_EVERY must be positive, got %s", c.DeliveryPollEvery))
	}
	if c.DeliveryTimeout <= 0 {
		errs = append(errs, fmt.Errorf("DELIVERY_TIMEOUT must be positive, got %s", c.DeliveryTimeout))
	}
	if c.DeliveryMaxAttempt < 1 {
		errs = append(errs, fmt.Errorf("DELIVERY_MAX_ATTEMPT must be at least 1, got %d", c.DeliveryMaxAttempt))
	}
	return errors.Join(errs...)
}
