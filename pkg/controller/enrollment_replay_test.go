// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// A Mixer that starts gets the last Hello the bus holds, whose Rack is
// registered already. That is no error. A Hello sent to this Mixer for a name
// that is taken is one: somebody has to rename a Rack.
func TestHandleHello_NameConflictOfAReplayIsNoError(t *testing.T) {
	reg := &MockRegistry{RegisterFunc: func(context.Context, uuid.UUID, string, string, string, int, string, map[string]any, uuid.UUID) (*registry.Rack, error) {
		return nil, registry.ErrNameConflict
	}}
	for name, c := range map[string]struct {
		startedAfter time.Duration
		want         string
	}{
		"sent before the Mixer started": {time.Minute, "level=INFO"},
		"sent to this Mixer":            {-time.Minute, "level=ERROR"},
	} {
		var logged bytes.Buffer
		ctrl := NewEnrollmentController(slog.New(slog.NewTextHandler(&logged, nil)), reg, &MockPublisher{}, nil, uuid.New(), time.Second)
		ctrl.started = time.Now().Add(c.startedAfter)

		data, err := (&fluxmsg.HelloPayload{Name: "rack-a", Nonce: "n"}).ToData()
		require.NoError(t, err)
		fm := fluxmsg.New()
		fm.FluxID, err = uuid.NewV7()
		require.NoError(t, err)
		fm.Data = data
		payload, err := cbor.Marshal(fm)
		require.NoError(t, err)
		_, err = ctrl.HandleHello(message.NewMessage("m", payload))
		require.NoError(t, err, name)

		lines := bytes.Split(bytes.TrimSpace(logged.Bytes()), []byte("\n"))
		assert.Contains(t, string(lines[len(lines)-1]), c.want, name)
	}
}
