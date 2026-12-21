// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
)

// PurgeSubject is where the Mixer that writes the store takes the purges that
// the other Mixers forward.
const PurgeSubject = "flux.tapstore.purge"

// purgeQueue makes one Mixer take each forwarded purge.
const purgeQueue = "fluxrig_tap_store"

// ErrNoWriter means no Mixer writes the store now: no Mixer holds the lease,
// or the holder did not answer. The purge did not happen, and the caller may
// send it again.
var ErrNoWriter = errors.New("tapstore: no Mixer writes the store now")

type purgeRequest struct {
	Rack   string    `json:"rack,omitempty"`
	Gear   string    `json:"gear,omitempty"`
	Port   string    `json:"port,omitempty"`
	Before time.Time `json:"before,omitzero"`
}

type purgeReply struct {
	Rows  int64  `json:"rows"`
	Error string `json:"error,omitempty"`
}

// Store is what the API reads and purges. It reads the files of this Mixer.
// A purge goes to the Mixer that writes the files: this one when it holds the
// lease, or the holder over the bus.
type Store struct {
	Files *Files
	// Held reports whether this Mixer holds the lease. Nil means it always
	// does.
	Held func() bool
	// NC carries a forwarded purge. Timeout bounds its answer.
	NC      *nats.Conn
	Timeout time.Duration
}

// Query returns the stored records that match q. See Files.Query.
func (s *Store) Query(ctx context.Context, q Query, now time.Time) ([]Row, int64, error) {
	return s.Files.Query(ctx, q, now)
}

// Histogram counts the stored records by interval. See Files.Histogram.
func (s *Store) Histogram(ctx context.Context, q Query, width time.Duration, now time.Time) ([]Bucket, error) {
	return s.Files.Histogram(ctx, q, width, now)
}

// Usage returns what the store holds. See Files.Usage.
func (s *Store) Usage(ctx context.Context, now time.Time) ([]Usage, error) {
	return s.Files.Usage(ctx, now)
}

// Purge removes the records p names, on the Mixer that writes them.
func (s *Store) Purge(ctx context.Context, p Purge) (int64, error) {
	if s.Held == nil || s.Held() {
		return s.Files.Purge(ctx, p)
	}
	if s.NC == nil {
		return 0, ErrNoWriter
	}
	data, err := json.Marshal(purgeRequest{Rack: p.Rack, Gear: p.Gear, Port: p.Port, Before: p.Before.UTC()})
	if err != nil {
		return 0, fmt.Errorf("tapstore: encode a purge: %w", err)
	}
	rctx, cancel := context.WithTimeout(ctx, s.Timeout)
	defer cancel()
	msg, err := s.NC.RequestWithContext(rctx, PurgeSubject, data)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, context.DeadlineExceeded) {
			return 0, fmt.Errorf("%w: %w", ErrNoWriter, err)
		}
		return 0, fmt.Errorf("tapstore: forward a purge: %w", err)
	}
	var reply purgeReply
	if err = json.Unmarshal(msg.Data, &reply); err != nil {
		return 0, fmt.Errorf("tapstore: decode the answer to a purge: %w", err)
	}
	if reply.Error != "" {
		return reply.Rows, fmt.Errorf("tapstore: the writer of the store: %s", reply.Error)
	}
	return reply.Rows, nil
}

// ServePurges takes the forwarded purges while this Mixer writes the store.
// The returned function stops it.
func ServePurges(nc *nats.Conn, files *Files, log *slog.Logger) func() {
	if nc == nil {
		return func() {}
	}
	sub, err := nc.QueueSubscribe(PurgeSubject, purgeQueue, func(m *nats.Msg) {
		var (
			req   purgeRequest
			reply purgeReply
		)
		if err := json.Unmarshal(m.Data, &req); err != nil {
			reply.Error = "the purge does not decode: " + err.Error()
		} else {
			rows, errPurge := files.Purge(context.Background(), Purge(req))
			reply.Rows = rows
			if errPurge != nil {
				reply.Error = errPurge.Error()
			}
		}
		data, _ := json.Marshal(reply)
		_ = m.Respond(data)
	})
	if err != nil {
		log.Warn("tap store: cannot take the purges of the other Mixers", "subject", PurgeSubject, "error", err)
		return func() {}
	}
	return func() { _ = sub.Unsubscribe() }
}
