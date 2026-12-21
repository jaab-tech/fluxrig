// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"errors"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/bus"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/registry/forward"
	"github.com/jaab-tech/fluxrig/pkg/tapstore"
)

// retryable reports whether a registry or control-write error means the
// cluster could not answer yet: no Mixer holds the write lease, or JetStream
// is electing a leader or has no stream that answers. Such a request did not
// fail; the caller may retry it.
func retryable(err error) bool {
	return errors.Is(err, forward.ErrForbiddenNoHolder) ||
		errors.Is(err, registry.ErrNotLeaseHolder) ||
		errors.Is(err, forward.ErrUnavailable) ||
		errors.Is(err, tapstore.ErrNoWriter) ||
		bus.Unavailable(err)
}

// errorStatus is the status for a registry or control-write error: 503 when
// the caller may retry, fallback otherwise.
func errorStatus(err error, fallback int) int {
	if retryable(err) {
		return http.StatusServiceUnavailable
	}
	return fallback
}

// writeError answers status with msg. A 503 for an error the caller may retry
// carries Retry-After: the request was not applied, and sending it again after
// that many seconds is safe. Every other 503 has no Retry-After, so a client
// retries only what is known not to have happened.
func (s *Server) writeError(w http.ResponseWriter, err error, msg string, status int) {
	if status == http.StatusServiceUnavailable && retryable(err) {
		w.Header().Set("Retry-After", strconv.Itoa(s.retryAfterSeconds()))
	}
	http.Error(w, msg, status)
}

// retryAfterSeconds is how long a client waits before it sends a retryable
// request again: one renew of the write lease (registry.lease_renew), the
// interval at which a Mixer tries to take a lease that no Mixer holds, and at
// least one second.
func (s *Server) retryAfterSeconds() int {
	if s.cfg != nil {
		if d, err := time.ParseDuration(s.cfg.Registry.WithDefaults().LeaseRenew); err == nil && d > 0 {
			return max(1, int(math.Ceil(d.Seconds())))
		}
	}
	return 1
}
