// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Delivery is the place of a message in its stream.
type Delivery struct {
	Seq    uint64    // 0 when it is not known
	Stored time.Time // when the stream took it
}

// Before reports whether the stream took d before other. A stream that was
// deleted and created again counts from 1, so a lower sequence stored later
// is a newer message.
func (d Delivery) Before(other Delivery) bool {
	return d.Seq != 0 && d.Seq < other.Seq && !d.Stored.After(other.Stored)
}

type deliveryKey struct{}

// DeliveryOf returns the place in the stream of the message a handler of an
// acknowledged subscription works on, and the zero Delivery for any other
// context.
func DeliveryOf(ctx context.Context) Delivery {
	d, _ := ctx.Value(deliveryKey{}).(Delivery)
	return d
}

func withDelivery(ctx context.Context, msg jetstream.Msg) context.Context {
	md, err := msg.Metadata()
	if err != nil {
		return ctx
	}
	return context.WithValue(ctx, deliveryKey{}, Delivery{Seq: md.Sequence.Stream, Stored: md.Timestamp})
}
