// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// A message that failed comes again after the next one, with its own place in
// the stream, so its handler can tell it is older.
func TestDeliveryOf_ARedeliveryKeepsItsPlace(t *testing.T) {
	nb, _ := newDLQTestStream(t)
	got := make(chan Delivery, 10)
	first := true
	sub, err := nb.Subscribe("flux.msg.place", func(ctx context.Context, _ *fluxmsg.FluxMsg) error {
		got <- DeliveryOf(ctx)
		if first {
			first = false
			return RetryAfter(errors.New("fails once"), 200*time.Millisecond)
		}
		return nil
	})
	require.NoError(t, err)
	defer func() { _ = sub.Unsubscribe() }()
	for range 2 {
		msg := fluxmsg.New()
		msg.FluxID = uuid.New()
		require.NoError(t, nb.Publish(context.Background(), "flux.msg.place", msg))
	}
	var ds [3]Delivery
	for i := range ds {
		select {
		case ds[i] = <-got:
		case <-time.After(10 * time.Second):
			t.Fatalf("delivery %d did not come", i+1)
		}
	}
	assert.Zero(t, DeliveryOf(context.Background()))
	again, second := ds[2], ds[1]
	assert.Equal(t, ds[0], again)
	assert.True(t, again.Before(second))
	assert.False(t, second.Before(again))
}
