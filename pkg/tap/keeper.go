// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Kept is one record on its way to the store of the Mixer.
type Kept struct {
	ID      uuid.UUID // the stream takes a second copy with the same ID for the first
	Subject string
	Data    []byte
}

// The errors a KeptSender returns that a new attempt does not solve.
var (
	// ErrNoStore says the bus answers and has no stream for the records: no
	// Mixer stores them, or none has provisioned the stream yet.
	ErrNoStore = errors.New("tap: no stream takes the records to keep")
	// ErrRecordTooLarge says the bus never takes the first record not sent.
	ErrRecordTooLarge = errors.New("tap: the record is larger than the bus takes")
)

// KeptSender sends records and waits until the stream has them. It returns
// how many of the first ones it has, and why it has not the next one.
type KeptSender func(ctx context.Context, records []Kept) (int, error)

const (
	// keeperBytes bounds what waits while the bus is away: about 80 seconds
	// of two taps at 100 records a second each, of 2 KB a record.
	keeperBytes = 32 << 20
	// keeperBatch is how many records one send carries.
	keeperBatch = 512
	// keeperLinger lets records gather, so a send carries more than one.
	keeperLinger = 100 * time.Millisecond
	// keeperRetry is the pause after a send that failed.
	keeperRetry = time.Second
	// keeperSend bounds one send.
	keeperSend = 10 * time.Second
	// keeperNoStore is how long the records wait for a stream that a Mixer
	// may still provision.
	keeperNoStore = 30 * time.Second
	// keeperWarn is the least time between two reports of lost records.
	keeperWarn = time.Minute
)

// Keeper takes the records to keep from the taps of a Rack and sends them to
// the store. Add never waits, so a tap does not slow the messages it copies.
// The records wait in memory while the bus is away; what does not fit is lost
// and reported.
type Keeper struct {
	send KeptSender
	// lost hears of records that will never be stored: how many since the
	// last call, how many in all, and why.
	lost func(n, total int, why error)

	limit                int
	linger, retry, never time.Duration

	mu     sync.Mutex
	queue  []Kept
	bytes  int
	closed bool

	unsaid, total int
	why           error
	said          time.Time

	wake chan struct{}
	stop chan struct{}
	done chan struct{}
}

// errQueueFull says why Add lost a record.
var errQueueFull = errors.New("the bus was away for too long, or takes the records too slowly")

// NewKeeper starts a Keeper. Close ends it.
func NewKeeper(send KeptSender, lost func(n, total int, why error)) *Keeper {
	k := newKeeper(send, lost)
	go k.run()
	return k
}

func newKeeper(send KeptSender, lost func(n, total int, why error)) *Keeper {
	return &Keeper{
		send: send, lost: lost, limit: keeperBytes, linger: keeperLinger, retry: keeperRetry, never: keeperNoStore,
		wake: make(chan struct{}, 1), stop: make(chan struct{}), done: make(chan struct{}),
	}
}

// Add hands over one record. It is a Publisher.
func (k *Keeper) Add(subject string, data []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed || k.bytes+len(data) > k.limit {
		k.loseLocked(1, errQueueFull)
		return errQueueFull
	}
	k.queue = append(k.queue, Kept{ID: uuid.New(), Subject: subject, Data: data})
	k.bytes += len(data)
	select {
	case k.wake <- struct{}{}:
	default:
	}
	return nil
}

// Close sends what waits, for as long as ctx allows, and ends the Keeper.
func (k *Keeper) Close(ctx context.Context) {
	k.mu.Lock()
	already := k.closed
	k.closed = true
	k.mu.Unlock()
	if already {
		return
	}
	close(k.stop)
	<-k.done
	why := errors.New("the Rack stopped")
	for k.waiting() > 0 && ctx.Err() == nil {
		if err := k.sendBatch(ctx); err != nil && !errors.Is(err, ErrRecordTooLarge) {
			why = err
			break
		}
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.loseLocked(len(k.queue), why)
	k.queue, k.bytes = nil, 0
	k.reportLocked(true)
}

func (k *Keeper) waiting() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.queue)
}

func (k *Keeper) run() {
	defer close(k.done)
	// Close does not wait for a send that hangs: it sends the same records
	// again, and the stream knows their IDs.
	life, end := context.WithCancel(context.Background())
	defer end()
	go func() {
		select {
		case <-k.stop:
			end()
		case <-life.Done():
		}
	}()
	var noStore time.Time // since when no stream takes the records
	for {
		select {
		case <-k.stop:
			return
		case <-k.wake:
		}
		wait := k.linger
		for k.waiting() > 0 {
			if !k.sleep(wait) {
				return
			}
			ctx, cancel := context.WithTimeout(life, keeperSend)
			err := k.sendBatch(ctx)
			cancel()
			wait = 0
			switch {
			case errors.Is(err, ErrNoStore):
				if noStore.IsZero() {
					noStore = time.Now()
				}
				if time.Since(noStore) >= k.never {
					k.discard(err)
				}
				wait = k.retry
			case err != nil && !errors.Is(err, ErrRecordTooLarge):
				noStore = time.Time{}
				wait = k.retry
			default:
				noStore = time.Time{}
			}
			k.mu.Lock()
			k.reportLocked(false)
			k.mu.Unlock()
		}
	}
}

func (k *Keeper) sleep(d time.Duration) bool {
	if d <= 0 {
		select {
		case <-k.stop:
			return false
		default:
			return true
		}
	}
	select {
	case <-k.stop:
		return false
	case <-time.After(d):
		return true
	}
}

// sendBatch sends the first records and takes out the ones that arrived. A
// record too large to ever arrive is taken out too.
func (k *Keeper) sendBatch(ctx context.Context) error {
	k.mu.Lock()
	batch := k.queue[:min(keeperBatch, len(k.queue))]
	k.mu.Unlock()
	n, err := k.send(ctx, batch)

	k.mu.Lock()
	defer k.mu.Unlock()
	gone := n
	if errors.Is(err, ErrRecordTooLarge) && n < len(batch) {
		k.loseLocked(1, err)
		gone++
	}
	for i := range gone {
		k.bytes -= len(k.queue[i].Data)
		k.queue[i] = Kept{} // the array outlives the record
	}
	k.queue = k.queue[gone:]
	return err
}

func (k *Keeper) discard(why error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.loseLocked(len(k.queue), why)
	k.queue, k.bytes = nil, 0
}

func (k *Keeper) loseLocked(n int, why error) {
	if n == 0 {
		return
	}
	k.unsaid += n
	k.total += n
	k.why = why
	k.reportLocked(false)
}

func (k *Keeper) reportLocked(now bool) {
	if k.unsaid == 0 || (!now && time.Since(k.said) < keeperWarn) {
		return
	}
	k.lost(k.unsaid, k.total, k.why)
	k.unsaid, k.said = 0, time.Now()
}
