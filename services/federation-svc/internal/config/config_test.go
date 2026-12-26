package config_test

import (
	"strings"
	"testing"
	"time"

	"github.com/kenny0302/plaza/services/federation-svc/internal/config"
)

func valid() config.Config {
	return config.Config{
		DeliveryWorkers:    4,
		DeliveryPollEvery:  500 * time.Millisecond,
		DeliveryMaxAttempt: 8,
		DeliveryTimeout:    15 * time.Second,
	}
}

func TestValidate(t *testing.T) {
	if err := valid().Validate(); err != nil {
		t.Fatalf("defaults rejected: %v", err)
	}
	minimal := valid()
	minimal.DeliveryWorkers, minimal.DeliveryMaxAttempt = 1, 1
	minimal.DeliveryPollEvery, minimal.DeliveryTimeout = time.Nanosecond, time.Nanosecond
	if err := minimal.Validate(); err != nil {
		t.Fatalf("smallest usable settings rejected: %v", err)
	}

	cases := map[string]func(*config.Config){
		"DELIVERY_WORKERS":     func(c *config.Config) { c.DeliveryWorkers = 0 },
		"DELIVERY_POLL_EVERY":  func(c *config.Config) { c.DeliveryPollEvery = 0 },
		"DELIVERY_TIMEOUT":     func(c *config.Config) { c.DeliveryTimeout = 0 },
		"DELIVERY_MAX_ATTEMPT": func(c *config.Config) { c.DeliveryMaxAttempt = 0 },
	}
	for name, breakIt := range cases {
		t.Run(name, func(t *testing.T) {
			c := valid()
			breakIt(&c)
			err := c.Validate()
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("Validate = %v, want an error naming %s", err, name)
			}
		})
	}

	t.Run("negative values and every problem at once", func(t *testing.T) {
		c := config.Config{DeliveryWorkers: -1, DeliveryPollEvery: -time.Second, DeliveryTimeout: -time.Second, DeliveryMaxAttempt: -3}
		err := c.Validate()
		for name := range cases {
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Errorf("Validate = %v, missing %s", err, name)
			}
		}
	})
}
