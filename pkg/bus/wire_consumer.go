// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// WireConsumerPrefix starts the name of every consumer of a Rack's wire, so
// the Mixer can tell them from the other consumers of the stream.
const WireConsumerPrefix = "fw_"

// WireConsumerName names the durable consumer through which rack reads one
// wire: the subject it consumes and the input it feeds, as the scenario
// writes it. The Rack and the Mixer derive the same name from the scenario.
func WireConsumerName(rack, subject, to string) string {
	sum := sha256.Sum256([]byte(rack + "\x00" + subject + "\x00" + to))
	return WireConsumerPrefix + fluxmsg.SubjectToken(rack) + "_" + hex.EncodeToString(sum[:8])
}

// WireSubscriber is a bus that reads a wire through a durable consumer. The
// consumer keeps the wire's place on the server while the Rack restarts or
// reloads its scenario, so nothing published meanwhile is skipped.
type WireSubscriber interface {
	// SubscribeWire subscribes to subject through the consumer name. An
	// existing consumer resumes at the first message it did not acknowledge;
	// a new one starts at since, or at new messages when since is zero.
	SubscribeWire(subject, name string, since time.Time, handler Handler) (Subscription, error)
}

// SubscribeWire subscribes b to one wire through the durable consumer name
// when b can, and otherwise as SubscribeFrom does with since (a bus without
// JetStream consumers, such as the mock). The wrappers around a bus forward
// through it, so the durable consumer reaches the bus underneath them.
func SubscribeWire(b Bus, subject, name string, since time.Time, handler Handler) (Subscription, error) {
	if ws, ok := b.(WireSubscriber); ok {
		return ws.SubscribeWire(subject, name, since, handler)
	}
	if since.IsZero() {
		return b.Subscribe(subject, handler)
	}
	return SubscribeFrom(b, subject, ResumePoint{Since: since}, handler)
}

// SubscribeWire implements WireSubscriber.
func (n *NatsBus) SubscribeWire(subject, name string, since time.Time, handler Handler) (Subscription, error) {
	if name == "" {
		return nil, errors.New("bus: a wire consumer needs a name")
	}
	return n.subscribe(subject, nil, &wireStart{name: name, since: since}, handler)
}

// wireStart is what a durable wire subscription starts with.
type wireStart struct {
	name  string
	since time.Time
}

// wireConsumerInactive is the inactivity limit of a new wire consumer:
// snake.wire_consumer_inactive_threshold, or the stream's maximum age when
// that is 0. A message older than that is gone from the stream anyway, so a
// consumer idle that long has nothing left to keep. A stream without a
// maximum age gives no limit: the Mixer deletes the consumer when its wire
// leaves the scenario.
func (n *NatsBus) wireConsumerInactive(ctx context.Context) (time.Duration, error) {
	if n.wireInactive > 0 {
		return n.wireInactive, nil
	}
	s, err := n.js.Stream(ctx, n.streamName)
	if err != nil {
		return 0, fmt.Errorf("bus: read stream %s: %w", n.streamName, err)
	}
	return s.CachedInfo().Config.MaxAge, nil
}

// PruneWireConsumers deletes the wire consumers of the stream that keep does
// not name, and returns their names. A consumer that a client still pulls
// from is left alone: the Rack that reads it has not applied the scenario
// that drops its wire yet, and a later pass deletes it.
func (n *NatsBus) PruneWireConsumers(ctx context.Context, keep map[string]bool) ([]string, error) {
	if n.js == nil {
		return nil, errors.New("nats bus not connected")
	}
	stream, err := n.js.Stream(ctx, n.streamName)
	if err != nil {
		return nil, fmt.Errorf("bus: read stream %s: %w", n.streamName, err)
	}
	var stale []string
	list := stream.ListConsumers(ctx)
	for info := range list.Info() {
		if !strings.HasPrefix(info.Name, WireConsumerPrefix) || keep[info.Name] || info.NumWaiting > 0 {
			continue
		}
		stale = append(stale, info.Name)
	}
	if err := list.Err(); err != nil {
		return nil, fmt.Errorf("bus: list consumers of %s: %w", n.streamName, err)
	}
	var deleted []string
	var errs []error
	for _, name := range stale {
		err := n.js.DeleteConsumer(ctx, n.streamName, name)
		switch {
		case err == nil:
			deleted = append(deleted, name)
		case errors.Is(err, jetstream.ErrConsumerNotFound):
		default:
			errs = append(errs, fmt.Errorf("delete %s: %w", name, err))
		}
	}
	if len(deleted) > 0 {
		slog.Info("NATS Bus: deleted the consumers of wires no scenario reads", "stream", n.streamName, "consumers", deleted)
	}
	return deleted, errors.Join(errs...)
}

var _ WireSubscriber = (*NatsBus)(nil)
