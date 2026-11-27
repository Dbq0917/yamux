// Copyright IBM Corp. 2026
// SPDX-License-Identifier: MPL-2.0

package yamux

import (
	"testing"
	"time"
)

func TestDefaultConfig_KeepAlive(t *testing.T) {
	conf := DefaultConfig()

	if conf.KeepAliveFailureThreshold < 1 {
		t.Fatalf("default failure threshold must be positive: %d", conf.KeepAliveFailureThreshold)
	}
	if conf.KeepAliveInterval <= 0 {
		t.Fatalf("default keep-alive interval must be positive: %v", conf.KeepAliveInterval)
	}
	// The time bound must not allow a dead peer to linger for multiple
	// minutes with the default interval.
	if conf.KeepAliveTimeout <= 0 || conf.KeepAliveTimeout > 2*time.Minute {
		t.Fatalf("default keep-alive timeout out of range: %v", conf.KeepAliveTimeout)
	}
}

func TestVerifyConfig_KeepAlive(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{
			name:   "zero failure threshold",
			mutate: func(c *Config) { c.KeepAliveFailureThreshold = 0 },
		},
		{
			name:   "negative failure threshold",
			mutate: func(c *Config) { c.KeepAliveFailureThreshold = -1 },
		},
		{
			name:   "negative keep-alive timeout",
			mutate: func(c *Config) { c.KeepAliveTimeout = -1 },
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			conf := DefaultConfig()
			tc.mutate(conf)
			if err := VerifyConfig(conf); err == nil {
				t.Fatal("expected VerifyConfig to reject the configuration")
			}
		})
	}
}

// TestVerifyConfig_KeepAliveTimeoutZeroAllowed pins that a zero timeout means
// "no time bound", relying on the failure threshold alone.
func TestVerifyConfig_KeepAliveTimeoutZeroAllowed(t *testing.T) {
	conf := DefaultConfig()
	conf.KeepAliveTimeout = 0
	if err := VerifyConfig(conf); err != nil {
		t.Fatalf("zero KeepAliveTimeout should be allowed: %v", err)
	}
}
