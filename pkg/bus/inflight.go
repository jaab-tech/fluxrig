// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// result is what became of a message when its handler returned.
type result int

const (
	unsettled result = iota // to be delivered again
	settled                 // acknowledged or terminated
	deferred                // settleLater settles it, or did already
)

func resultOf(ok bool) result {
	if ok {
		return settled
	}
	return unsettled
}

// place names a message of a stream: its sequence, and when the stream stored
// it, since a stream that is created again starts at sequence 1.
type place struct {
	seq uint64
	at  int64
}

func placeOf(msg jetstream.Msg) place {
	md, err := msg.Metadata()
	if err != nil {
		return place{}
	}
	return place{md.Sequence.Stream, md.Timestamp.UnixNano()}
}

// inFlight is a message its handler has not finished.
type inFlight struct {
	msg   jetstream.Msg
	since time.Time
}

// begin marks a message as in flight. It reports false when it already is:
// msg is then a copy, sent because the ack wait passed, and the handler still
// works on the first one.
func (l *liveConsumer) begin(p place, msg jetstream.Msg) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.working[p]; ok {
		return false
	}
	l.working[p] = inFlight{msg: msg, since: time.Now()}
	return true
}

// finish ends what begin started.
func (l *liveConsumer) finish(p place) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.working, p)
}

// extend tells the server, before the ack wait passes, that the messages in
// flight are being worked on, so it does not send copies and does not count
// them as deliveries. A gear can hold a message for long: a batch that waits
// for its period, a peer that is slow. A Rack that dies stops telling.
func (l *liveConsumer) extend() {
	if l.base.AckPolicy == jetstream.AckNonePolicy {
		return
	}
	wait := l.base.AckWait
	if wait <= 0 {
		wait = serverAckWait
	}
	every := wait / 3
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-l.done:
			return
		case <-l.busClosed: // nil when unset: never ready
			return
		case <-ticker.C:
		}
		var long []jetstream.Msg
		l.mu.Lock()
		for _, w := range l.working {
			if time.Since(w.since) >= every {
				long = append(long, w.msg)
			}
		}
		l.mu.Unlock()
		for _, msg := range long {
			_ = msg.InProgress()
		}
	}
}

// serverAckWait is the ack wait of a consumer that sets none.
const serverAckWait = 30 * time.Second
