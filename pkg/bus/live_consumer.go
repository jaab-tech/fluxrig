// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
)

// Fallbacks for a bus connected without these options: the defaults of
// snake.subscription_retry_wait and snake.operation_timeout.
const (
	defaultSubscriptionRetryWait = 200 * time.Millisecond
	defaultOperationTimeout      = 5 * time.Second
)

// liveConsumer keeps the ephemeral consumer of one subscription alive.
//
// An ephemeral consumer has one replica, on one server of the cluster. When
// that server stops, the consumer stops with it, and the client keeps asking
// it for messages without an error that stops it: the subscription stalls in
// silence. liveConsumer watches for that, creates a new consumer, and resumes
// it at the first stream sequence the handler has not settled, so a message
// published while the consumer was gone is delivered, not skipped. A message
// can arrive twice across the change; the guaranteed lane already allows it.
//
// The server also deletes an ephemeral consumer whose client asks for no
// message and acknowledges none for the inactivity limit
// (snake.inactive_threshold): one message that takes that long to handle is
// enough. The subscription resumes the same way.
type liveConsumer struct {
	js jetstream.JetStream
	// note reports each JetStream request's outcome to the bus, so a server
	// that answers none of them moves the connection (snake.failover_after).
	note   func(subject string, err error)
	stream string
	prefix string // consumer name prefix
	base   jetstream.ConsumerConfig
	// replicas, when set, gives the replica count of each consumer at the
	// moment it is created, the first one and every replacement. An error
	// fails that creation, which is retried: a consumer created without a
	// count (0) is a single replica for its whole life.
	replicas func(ctx context.Context) (int, error)
	// maxMissed is how many heartbeats in a row the consumer may miss before
	// it is replaced (snake.consumer_missed_heartbeats); 0 takes the default.
	maxMissed int
	// keep leaves the consumer to its InactiveThreshold instead of deleting it
	// (ConnectOptions.KeepConsumers).
	keep bool
	// busClosed, when set, ends the retries of start: the bus is closing.
	busClosed <-chan struct{}
	retryWait time.Duration
	opTimeout time.Duration
	// handle processes one message and reports what became of it. An
	// unsettled message is redelivered by the consumer, and by a replacement
	// consumer if this one is lost.
	handle func(jetstream.Msg) result

	started time.Time
	// replay starts from the last message of each subject instead of from
	// new messages on.
	replay bool
	// resumed starts the first consumer at a ResumePoint instead of at new
	// messages: at floor when it is set, otherwise at started.
	resumed bool
	// floor is the first stream sequence to deliver when nothing has been
	// settled yet; 0 when the start is by time or by new messages.
	floor uint64

	// durable, when set, names a consumer that outlives the subscription:
	// the consumer of one wire of a Rack. It is bound when it exists, and
	// created otherwise; Unsubscribe leaves it on the server, where it keeps
	// the wire's place while the Rack restarts or reloads its scenario.
	durable string
	// durableInactive gives the inactivity limit of a durable consumer when
	// it is created: the server deletes it after that long without a Rack
	// reading it. 0 sets none.
	durableInactive func(ctx context.Context) (time.Duration, error)

	mu      sync.Mutex
	cc      jetstream.ConsumeContext
	name    string
	pending map[uint64]struct{} // delivered, not yet settled
	working map[place]inFlight  // in the hands of the handler
	settled uint64              // highest stream sequence settled
	// settledAt is when the stream stored the message settled last, and
	// since when the stream was created, when it was found created again; both
	// in Unix nanoseconds. A stream created again starts at sequence 1.
	settledAt int64
	since     int64
	recent    settledLog // the last messages settled, whose copies are skipped

	lost      chan struct{}
	missed    atomic.Int32  // missed heartbeats in a row, reset by a delivery
	stopped   chan struct{} // the current consume context ended on its own
	done      chan struct{}
	closeOnce sync.Once
}

func newLiveConsumer(js jetstream.JetStream, note func(string, error), stream, prefix string, base jetstream.ConsumerConfig,
	retryWait, opTimeout time.Duration, handle func(jetstream.Msg) result) *liveConsumer {
	if retryWait <= 0 {
		retryWait = defaultSubscriptionRetryWait
	}
	if opTimeout <= 0 {
		opTimeout = defaultOperationTimeout
	}
	if note == nil {
		note = func(string, error) {}
	}
	return &liveConsumer{
		js: js, note: note, stream: stream, prefix: prefix, base: base,
		retryWait: retryWait, opTimeout: opTimeout, handle: handle,
		started: time.Now(),
		pending: map[uint64]struct{}{},
		working: map[place]inFlight{},
		lost:    make(chan struct{}, 1),
		stopped: make(chan struct{}, 1),
		done:    make(chan struct{}),
	}
}

// start creates the first consumer, from new messages on or, with replay,
// from the last message of each subject, retrying attempts times, and starts
// watching it.
func (l *liveConsumer) start(attempts int) error {
	var err error
	for i := 0; i < max(attempts, 1); i++ {
		if err = l.startOnce(); err == nil {
			go l.supervise()
			go l.extend()
			return nil
		}
		select {
		case <-l.busClosed: // nil when unset: never ready
			return fmt.Errorf("bus: subscribe %s: the bus is closing: %w", l.base.FilterSubject, err)
		case <-l.done:
			return err
		case <-time.After(l.retryWait):
		}
	}
	return err
}

// startOnce makes one attempt to create the first consumer.
func (l *liveConsumer) startOnce() error {
	if l.resumed {
		if err := l.noticeNewStream(); err != nil {
			return err
		}
	}
	cfg := l.base
	cfg.DeliverPolicy = jetstream.DeliverNewPolicy
	switch {
	case l.replay:
		cfg.DeliverPolicy = jetstream.DeliverLastPerSubjectPolicy
	case l.resumed && l.floor > 0:
		cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
		cfg.OptStartSeq = l.floor
	case l.resumed:
		cfg.DeliverPolicy = jetstream.DeliverByStartTimePolicy
		started := l.started
		cfg.OptStartTime = &started
	}
	return l.consume(cfg)
}

// consume creates one consumer with cfg, or binds the durable one, and
// starts consuming it.
func (l *liveConsumer) consume(cfg jetstream.ConsumerConfig) error {
	ctx, cancel := context.WithTimeout(context.Background(), l.opTimeout)
	defer cancel()
	var cons jetstream.Consumer
	var err error
	if l.durable != "" {
		cfg.Name, cfg.Durable = l.durable, l.durable
		cons, err = l.bindOrCreate(ctx, cfg)
	} else {
		cfg.Name = fmt.Sprintf("%s-%s", l.prefix, uuid.New().String())
		cons, err = l.create(ctx, cfg, l.js.CreateOrUpdateConsumer)
	}
	if err != nil {
		return err
	}
	// The server sends a heartbeat every operation timeout on an idle pull,
	// so a consumer lost with its server is noticed after two of them
	// instead of the client's default 30 seconds. A pull lasts four, the
	// least the client allows for that heartbeat.
	cc, err := cons.Consume(l.deliver, jetstream.ConsumeErrHandler(l.onError), pullLimit(l.js),
		jetstream.PullHeartbeat(l.opTimeout), jetstream.PullExpiry(4*l.opTimeout))
	if err != nil {
		if l.durable == "" {
			l.deleteConsumer(cfg.Name)
		}
		return fmt.Errorf("bus: consume %s: %w", cfg.FilterSubject, err)
	}
	l.mu.Lock()
	l.cc, l.name = cc, cfg.Name
	l.mu.Unlock()
	go l.watch(cc)
	return nil
}

type createFunc func(context.Context, string, jetstream.ConsumerConfig) (jetstream.Consumer, error)

// create creates the consumer cfg describes, with its replica count.
func (l *liveConsumer) create(ctx context.Context, cfg jetstream.ConsumerConfig, fn createFunc) (jetstream.Consumer, error) {
	if l.replicas != nil {
		r, err := l.replicas(ctx)
		l.note(cfg.FilterSubject, err)
		if err != nil {
			return nil, fmt.Errorf("bus: replica count of the consumer for %s: %w", cfg.FilterSubject, err)
		}
		cfg.Replicas = r
	}
	cons, err := fn(ctx, l.stream, cfg)
	l.note(cfg.FilterSubject, err)
	if err != nil {
		return nil, fmt.Errorf("bus: create consumer for %s: %w", cfg.FilterSubject, err)
	}
	return cons, nil
}

// bindOrCreate binds the durable consumer when the server has it, and creates
// it with cfg otherwise. A bound consumer is reset to its ack floor: what the
// previous holder received and did not acknowledge comes again now, in stream
// order, instead of after its ack wait. Messages acknowledged above the floor
// come again too, which the guaranteed lane allows.
func (l *liveConsumer) bindOrCreate(ctx context.Context, cfg jetstream.ConsumerConfig) (jetstream.Consumer, error) {
	cons, err := l.js.Consumer(ctx, l.stream, l.durable)
	l.note(cfg.FilterSubject, err)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		if l.durableInactive != nil {
			d, errInactive := l.durableInactive(ctx)
			l.note(cfg.FilterSubject, errInactive)
			if errInactive != nil {
				return nil, fmt.Errorf("bus: inactivity limit of the consumer for %s: %w", cfg.FilterSubject, errInactive)
			}
			cfg.InactiveThreshold = d
		}
		cons, err = l.create(ctx, cfg, l.js.CreateConsumer)
		if err == nil {
			slog.Info("NATS Bus: created the consumer of a wire", "stream", l.stream, "consumer", l.durable,
				"subject", cfg.FilterSubject, "deliver", cfg.DeliverPolicy.String())
			return cons, nil
		}
		if !errors.Is(err, jetstream.ErrConsumerExists) {
			return nil, err
		}
		// Created by another attempt in the meantime: bind that one.
		cons, err = l.js.Consumer(ctx, l.stream, l.durable)
		l.note(cfg.FilterSubject, err)
	}
	if err != nil {
		return nil, fmt.Errorf("bus: bind consumer %s for %s: %w", l.durable, cfg.FilterSubject, err)
	}
	// A consumer of an earlier release has a delivery limit on the server.
	if have := cons.CachedInfo().Config; have.MaxDeliver != cfg.MaxDeliver {
		have.MaxDeliver = cfg.MaxDeliver
		updated, errUpdate := l.js.UpdateConsumer(ctx, l.stream, have)
		l.note(cfg.FilterSubject, errUpdate)
		if errUpdate != nil {
			slog.Warn("NATS Bus: could not lift the delivery limit of the consumer of a wire", "stream", l.stream,
				"consumer", l.durable, "error", errUpdate)
		} else {
			cons = updated
		}
	}
	// A reset that fails costs time, not messages: the server delivers what
	// was left unacknowledged once its ack wait passes.
	_, errReset := l.js.ResetConsumer(ctx, l.stream, l.durable)
	l.note(cfg.FilterSubject, errReset)
	if errReset != nil {
		slog.Warn("NATS Bus: could not reset the consumer of a wire to its ack floor; unacknowledged messages come after the ack wait",
			"stream", l.stream, "consumer", l.durable, "error", errReset)
	} else {
		slog.Info("NATS Bus: resumed the consumer of a wire at its ack floor", "stream", l.stream, "consumer", l.durable,
			"subject", cfg.FilterSubject)
	}
	return cons, nil
}

// watch signals when cc ends while it is still the current one: the client
// stops consuming on some errors (a closed connection, a deleted consumer),
// and then no heartbeat error follows to tell the subscription.
func (l *liveConsumer) watch(cc jetstream.ConsumeContext) {
	select {
	case <-l.done:
		return
	case <-cc.Closed():
	}
	l.mu.Lock()
	current := l.cc == cc
	l.mu.Unlock()
	if !current {
		return
	}
	select {
	case l.stopped <- struct{}{}:
	default:
	}
}

func (l *liveConsumer) deliver(msg jetstream.Msg) {
	l.missed.Store(0)
	p := placeOf(msg)
	if p.seq > 0 {
		l.mu.Lock()
		again := l.recent.has(p.seq, p.at)
		if !again {
			l.pending[p.seq] = struct{}{}
		}
		l.mu.Unlock()
		if again {
			// Its first copy is settled. The acknowledgement repeats, in case
			// the server did not get the first one.
			_ = msg.Ack()
			return
		}
		if !l.begin(p, msg) {
			return // the first copy settles it
		}
	}
	res := l.handle(msg)
	if p.seq == 0 || res == deferred {
		return
	}
	if res == settled {
		l.settle(p.seq, p.at)
	}
	l.finish(p)
}

// settle records a stream sequence, stored at at, as settled.
func (l *liveConsumer) settle(seq uint64, at int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if at < l.since {
		return // of the stream before it was created again
	}
	delete(l.pending, seq)
	if seq > l.settled {
		l.settled = seq
	}
	l.settledAt = max(l.settledAt, at)
	l.recent.add(seq, at)
}

// settleLater settles msg after deliver returned: its handler deferred the
// settlement (Defer). Until then it counts as pending, so a replacement
// consumer, or the next subscription of the wire, delivers it again. settle
// does it with the server, and reports whether the message is settled.
func (l *liveConsumer) settleLater(msg jetstream.Msg, failed bool, settle func() bool) {
	p := placeOf(msg)
	if failed {
		// Before the server sends it again, or that delivery is taken for a
		// copy of this one.
		l.finish(p)
	}
	if settle() && p.seq > 0 {
		l.settle(p.seq, p.at)
	}
	if !failed {
		l.finish(p)
	}
}

// onError runs on the client's consume goroutine, so it only signals.
func (l *liveConsumer) onError(_ jetstream.ConsumeContext, err error) {
	slog.Debug("NATS Bus: consume error", "stream", l.stream, "subject", l.base.FilterSubject, "error", err)
	if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrNoHeartbeat) {
		select {
		case l.lost <- struct{}{}:
		default:
		}
	}
}

// supervise replaces the consumer each time it is gone: at once when its
// consume context ended on its own, or after the heartbeat check when it
// only missed heartbeats. One death can signal both channels (the consume
// context ends and a heartbeat error fires), so both are drained before
// deciding: the consumer is replaced once, not twice.
func (l *liveConsumer) supervise() {
	for {
		ended, ok := l.awaitIncident()
		if !ok {
			return
		}
		if ended {
			slog.Warn("NATS Bus: consuming stopped on its own, replacing the consumer",
				"stream", l.stream, "subject", l.base.FilterSubject)
			l.replace()
			continue
		}
		gone, why := l.gone()
		missed := l.missed.Add(1)
		if !gone && int(missed) < l.missedLimit() {
			// A missed heartbeat with the consumer still listed, or a lookup
			// that did not answer, can be a slow link: keep pulling, for a
			// few rounds.
			slog.Info("NATS Bus: a consumer missed its heartbeat, keeping it for now",
				"stream", l.stream, "subject", l.base.FilterSubject, "missed", missed, "lookup", why)
			continue
		}
		// Gone, or silent for missedLimit rounds in a row: a
		// consumer that delivers nothing, not even a heartbeat, is broken
		// whatever the lookup says.
		l.missed.Store(0)
		l.replace()
	}
}

// awaitIncident waits for the next death signal: a consume context that
// ended on its own (ended true), or a missed heartbeat (ended false). One
// death can queue both, so the other channel is drained before returning:
// whatever is pending belongs to this incident, not the next one. ok is
// false when the subscription or the bus ended first.
func (l *liveConsumer) awaitIncident() (ended bool, ok bool) {
	select {
	case <-l.done:
		return false, false
	case <-l.busClosed: // nil when unset: never ready
		return false, false
	case <-l.stopped:
		ended = true
	case <-l.lost:
	}
	select {
	case <-l.stopped:
		ended = true
	default:
	}
	select {
	case <-l.lost:
	default:
	}
	return ended, true
}

// gone asks the cluster whether the current consumer still exists. why is
// the lookup's answer, for the log.
func (l *liveConsumer) gone() (gone bool, why error) {
	l.mu.Lock()
	name := l.name
	l.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), l.opTimeout)
	defer cancel()
	_, err := l.js.Consumer(ctx, l.stream, name)
	l.note(l.base.FilterSubject, err)
	if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrConsumerDeleted) {
		return true, err
	}
	// An ephemeral consumer has one replica. While its server is down the
	// cluster still lists it, as offline, and it comes back only with that
	// server: for this subscription it is gone.
	var apiErr *jetstream.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode == errCodeConsumerOffline, err
}

// defaultMissedHeartbeats is the default of snake.consumer_missed_heartbeats,
// for a bus built without options: how many missed heartbeats in a row (two
// heartbeat intervals each) replace a consumer that the cluster still lists,
// or that a lookup cannot reach. A healthy idle consumer sends heartbeats, so
// it never gets there.
const defaultMissedHeartbeats = 2

func (l *liveConsumer) missedLimit() int {
	if l.maxMissed > 0 {
		return l.maxMissed
	}
	return defaultMissedHeartbeats
}

// pullBytes is how many bytes of messages one pull asks for. The client drops
// what passes the 64 MiB it holds for a subscription, and a dropped message
// comes again only after the ack wait. The 500 messages a pull asks for by
// default pass that when they are large and the handler is slower than the
// stream.
const pullBytes = 16 << 20

// pullLimit bounds a pull in messages and in bytes. A consumer stalls on a
// message larger than its pull, so the bytes follow the largest message the
// server takes, when that is more than half of pullBytes.
func pullLimit(js jetstream.JetStream) jetstream.PullConsumeOpt {
	largest := int(js.Conn().MaxPayload())
	return jetstream.PullMaxMessagesWithBytesLimit(jetstream.DefaultMaxMessages, max(pullBytes, 2*largest))
}

// errCodeConsumerOffline is the JetStream API error code of a consumer whose
// server is down ("consumer is offline"). The client library names no
// constant for it.
const errCodeConsumerOffline jetstream.ErrorCode = 10119

// resumeFrom makes the subscription start at from instead of at new
// messages. Call it before start.
func (l *liveConsumer) resumeFrom(from ResumePoint) {
	l.resumed = true
	l.floor = from.Seq
	if from.Seq == 0 && !from.Since.IsZero() {
		l.started = from.Since
	}
}

// ResumePoint reports where the subscription stopped: the first stream
// sequence not settled, or, when nothing was settled, where it began. A
// replaying subscription has none: it starts over by design. Neither has a
// durable one: its consumer keeps the place on the server.
func (l *liveConsumer) ResumePoint() (ResumePoint, bool) {
	if l.replay || l.durable != "" {
		return ResumePoint{}, false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if from := l.firstUnsettled(); from > 0 {
		return ResumePoint{Seq: from}, true
	}
	return ResumePoint{Since: l.started}, true
}

// firstUnsettled is the first stream sequence not settled: the lowest one
// delivered and pending, or the one after the highest settled. Before any
// message is settled the next one is unknown, so only the pending ones and the
// floor count: settled+1 would be sequence 1, a replay of the whole stream. 0
// means nothing is known: no floor, nothing delivered. Call it with l.mu held.
func (l *liveConsumer) firstUnsettled() uint64 {
	var from uint64
	switch {
	case l.settled > 0:
		from = l.settled + 1
	case l.floor > 0:
		from = l.floor
	}
	for seq := range l.pending {
		if from == 0 || seq < from {
			from = seq
		}
	}
	return from
}

// noticeNewStream forgets the place of the subscription when the stream was
// deleted and created again since: its sequences start at 1, so the old place
// is ahead of every message, and the subscription would skip them until the
// stream got there. The subscription goes on with everything the new stream
// holds.
//
// It returns an error when the stream does not exist: it may be created again
// before the consumer is, and then the old place would be used on it. Any
// other failure to read the stream leaves the place as it is.
func (l *liveConsumer) noticeNewStream() error {
	l.mu.Lock()
	from, at := l.firstUnsettled(), l.settledAt
	l.mu.Unlock()
	if from == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.opTimeout)
	defer cancel()
	s, err := l.js.Stream(ctx, l.stream)
	l.note(l.base.FilterSubject, err)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("bus: resume %s: %w", l.base.FilterSubject, err)
	}
	if err != nil {
		return nil
	}
	info := s.CachedInfo()
	created := info.Created.UnixNano()
	if from <= info.State.LastSeq+1 && (at == 0 || created <= at) {
		return nil
	}
	slog.Warn("NATS Bus: the stream was created again, reading it from its start",
		"stream", l.stream, "subject", l.base.FilterSubject, "place", from, "last_seq", info.State.LastSeq)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.settled, l.settledAt, l.floor = 0, 0, 0
	l.pending = map[uint64]struct{}{}
	l.started, l.since = info.Created, created
	return nil
}

// resumeConfig starts a replacement at the first message not settled.
func (l *liveConsumer) resumeConfig() (jetstream.ConsumerConfig, uint64) {
	cfg := l.base
	l.mu.Lock()
	defer l.mu.Unlock()
	from := l.firstUnsettled()
	if from == 0 {
		if l.replay {
			// Nothing delivered yet: the replay starts over.
			cfg.DeliverPolicy = jetstream.DeliverLastPerSubjectPolicy
			return cfg, 0
		}
		// Nothing delivered yet: everything since the subscription began.
		cfg.DeliverPolicy = jetstream.DeliverByStartTimePolicy
		started := l.started
		cfg.OptStartTime = &started
		return cfg, 0
	}
	cfg.DeliverPolicy = jetstream.DeliverByStartSequencePolicy
	cfg.OptStartSeq = from
	return cfg, from
}

// replace stops the lost consumer and creates a new one, retrying until it
// succeeds, the subscription ends, or the bus closes.
func (l *liveConsumer) replace() {
	l.mu.Lock()
	old, oldName := l.cc, l.name
	l.cc = nil // its end is this replacement, not a fault for watch
	l.mu.Unlock()
	if old != nil {
		old.Stop()
	}
	wait := l.retryWait
	for attempt := 1; ; attempt++ {
		var from uint64
		err := l.noticeNewStream()
		if err == nil {
			var cfg jetstream.ConsumerConfig
			cfg, from = l.resumeConfig()
			err = l.consume(cfg)
		}
		if err == nil {
			select {
			case <-l.done:
				// Unsubscribed while this one was being created.
				_ = l.Unsubscribe()
				return
			default:
			}
			slog.Warn("NATS Bus: the server no longer had a consumer, replaced it",
				"stream", l.stream, "subject", l.base.FilterSubject, "lost", oldName, "resume_seq", from)
			return
		}
		// The first failure is worth a warning; the retries while the
		// cluster settles are not, beyond one line every ten.
		if attempt == 1 {
			slog.Warn("NATS Bus: replacing a lost consumer failed, retrying",
				"stream", l.stream, "subject", l.base.FilterSubject, "error", err)
		} else if attempt%10 == 0 {
			slog.Info("NATS Bus: still replacing a lost consumer",
				"stream", l.stream, "subject", l.base.FilterSubject, "attempts", attempt, "error", err)
		}
		select {
		case <-l.done:
			return
		case <-l.busClosed: // nil when unset: never ready
			return
		case <-time.After(wait):
		}
		// Back off up to one operation timeout between attempts.
		wait = min(2*wait, l.opTimeout)
	}
}

func (l *liveConsumer) deleteConsumer(name string) {
	if l.keep {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.opTimeout)
	defer cancel()
	if err := l.js.DeleteConsumer(ctx, l.stream, name); err != nil && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		slog.Debug("NATS Bus: could not delete an ephemeral consumer", "stream", l.stream, "consumer", name, "error", err)
	}
}

// Unsubscribe stops the subscription and deletes its consumer. A durable
// consumer stays: the next subscription of the wire binds it, and the Mixer
// deletes it when the wire leaves the scenario.
func (l *liveConsumer) Unsubscribe() error {
	l.closeOnce.Do(func() { close(l.done) })
	l.mu.Lock()
	cc, name := l.cc, l.name
	l.mu.Unlock()
	if cc != nil {
		cc.Stop()
	}
	if name != "" && l.durable == "" {
		l.deleteConsumer(name)
	}
	return nil
}

var (
	_ Resumable          = (*liveConsumer)(nil)
	_ ResumingSubscriber = (*NatsBus)(nil)
)
