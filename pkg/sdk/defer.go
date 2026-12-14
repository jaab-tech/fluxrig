// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdk

import (
	"context"

	"github.com/jaab-tech/fluxrig/pkg/bus"
)

// DeferAck lets Process return before its work on msg is done, without the
// bus acknowledging msg yet. Call it in Process, with the context Process
// received, before handing the message on. Call the returned function once
// the work is done: nil acknowledges the message, an error has the bus
// deliver it again. Until then the message counts as not delivered: a
// reload or a lost consumer delivers it again.
//
// ok is false when the message came on a wire without acknowledgement (a
// wire in memory). Process then finishes its work before it returns, or
// accepts that the message is acknowledged when it returns.
func DeferAck(ctx context.Context) (settle func(error), ok bool) {
	return bus.Defer(ctx)
}
