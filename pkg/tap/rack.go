// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

// Config is the part of the Rack configuration that bounds its taps.
type Config struct {
	// AllowClear lets a tap ask for values that are not masked. Off by default:
	// only the person who configures the Rack can turn it on, never the Mixer.
	AllowClear bool
	// MaxTTL caps the time to live a request may ask for.
	MaxTTL time.Duration
	// MaxRate is how many records one tap publishes per second. Over it,
	// records are dropped and counted.
	MaxRate int
	// MaxRecordBytes caps the size of one record. A bigger record loses the
	// CBOR bytes of its envelope, then its raw frame, then its envelope, then
	// its fields, and says it was truncated.
	MaxRecordBytes int
	// PairTTL is how long a request waits for its reply to pair with it.
	PairTTL time.Duration
	// MaxPending caps the requests that wait for a reply.
	MaxPending int
}

// The defaults of rack.tap, for a value that is not positive. Keep them equal to
// the defaults of config.LoadRack.
const (
	DefaultMaxTTL         = 10 * time.Minute
	DefaultMaxRate        = 200
	DefaultMaxRecordBytes = 64 * 1024
	DefaultPairTTL        = 60 * time.Second
	DefaultMaxPending     = 10000
)

// withDefaults gives each bound that is not positive its default, so that no
// setting can turn a cap off.
func (c Config) withDefaults() Config {
	if c.MaxTTL <= 0 {
		c.MaxTTL = DefaultMaxTTL
	}
	if c.MaxRate <= 0 {
		c.MaxRate = DefaultMaxRate
	}
	if c.MaxRecordBytes <= 0 {
		c.MaxRecordBytes = DefaultMaxRecordBytes
	}
	if c.PairTTL <= 0 {
		c.PairTTL = DefaultPairTTL
	}
	if c.MaxPending <= 0 {
		c.MaxPending = DefaultMaxPending
	}
	return c
}

// Publisher sends one record to the bus.
type Publisher func(subject string, data []byte) error

// Point names a tapped port: a gear and one of its ports.
type Point struct {
	Gear string
	Port string
}

func (p Point) String() string { return p.Gear + "." + p.Port }

// Lookup finds a port of the running scenario. gearOK is false for a gear the
// scenario does not have, portOK for a port the gear does not have. v is the
// gear when it knows the spec of its messages, nil otherwise: the Rack builds
// the record of such a gear itself.
type Lookup func(gear, port string) (v Viewer, gearOK, portOK bool)

type open struct {
	viewer Viewer
	// expires is the latest expiry of the viewers, each in viewers by name.
	expires time.Time
	viewers map[string]time.Time
	clear   bool
	subject string

	// keep is how long the Mixer keeps each record; zero keeps none.
	// keepClear says the kept copy may hold clear values.
	keep        time.Duration
	keepClear   bool
	keepSubject string

	// scenario is the tap the scenario declares, nil for a tap that only
	// viewers opened. It has no time to live.
	scenario *ScenarioTap

	// The rate cap: tokens refill at Config.MaxRate per second, up to MaxRate.
	tokens  float64
	refill  time.Time
	dropped uint64
}

// ScenarioTap is a tap that the applied scenario declares for a port.
type ScenarioTap struct {
	// Keep is how long the Mixer keeps each record.
	Keep time.Duration
	// Clear keeps the records with clear values.
	Clear bool
}

// viewing reports whether a viewer has the tap open at now.
func (t *open) viewing(now time.Time) bool { return now.Before(t.expires) }

// kept is how long the Mixer keeps a record of the tap at now, and whether
// the kept copy holds clear values: the longer keep of the viewers and the
// scenario, clear when one that keeps asks for clear.
func (t *open) kept(now time.Time) (time.Duration, bool) {
	var (
		keep  time.Duration
		clear bool
	)
	if t.viewing(now) && t.keep > 0 {
		keep, clear = t.keep, t.clear && t.keepClear
	}
	if s := t.scenario; s != nil {
		keep, clear = max(keep, s.Keep), clear || s.Clear
	}
	return keep, clear
}

// endViewing forgets what the viewers asked for.
func (t *open) endViewing() {
	t.expires, t.clear, t.keep, t.keepClear = time.Time{}, false, 0, false
	t.viewers = nil
}

// pruneViewers forgets the viewers whose part expired at now, and sets expires
// to the latest part left.
func (t *open) pruneViewers(now time.Time) {
	t.expires = time.Time{}
	for v, exp := range t.viewers {
		if !now.Before(exp) {
			delete(t.viewers, v)
			continue
		}
		if exp.After(t.expires) {
			t.expires = exp
		}
	}
}

// openOf reports a tap as an open or a list answers it.
func openOf(p Point, t *open) Open {
	o := Open{Gear: p.Gear, Port: p.Port, Expires: t.expires, Clear: t.clear, KeepMillis: t.keep.Milliseconds(), Viewers: len(t.viewers)}
	if s := t.scenario; s != nil {
		o.ScenarioKeepMillis, o.ScenarioClear = s.Keep.Milliseconds(), s.Clear
	}
	return o
}

// pending is a request waiting for its reply: its FluxID and the first time
// the Rack saw it.
type pending struct {
	id   string
	seen time.Time
}

// paired is what a reply was paired with, kept by the FluxID of the reply so
// that each gear the same reply crosses reports the same pair.
type paired struct {
	request string
	trip    time.Duration
	seen    time.Time
}

// Rack holds the taps of one Rack. Its methods are safe for concurrent use.
type Rack struct {
	rack string
	cfg  Config
	pub  Publisher
	keep Publisher // the records to store
	now  func() time.Time

	mu   sync.Mutex
	taps map[Point]*open
	// pending holds the requests waiting for a reply, oldest first, by message
	// type and correlation key. Each request is one entry, by its FluxID, so
	// two requests with the same key each get their own reply.
	pending map[string][]pending
	// waiting counts the entries of pending, for Config.MaxPending.
	waiting int
	// replies holds the pair of each reply already seen.
	replies map[string]paired
	// activeV holds the ports with an open tap, read without mu by Active.
	activeV sync.Map
	// names gives the names of a gear and a port of this Rack from their ids.
	names atomic.Pointer[Names]
	// scenario is the URN of the scenario this Rack runs, for the records.
	scenario atomic.Pointer[string]
}

// Names gives the names of a gear and one of its ports from their ids, empty
// for an id it does not know.
type Names func(gearID, portID uuid.UUID) (gear, port string)

// SetNames lets the records name the hops of their path on this Rack.
func (r *Rack) SetNames(fn Names) {
	if r != nil && fn != nil {
		r.names.Store(&fn)
	}
}

// NewRack returns the taps of the Rack named rack. pub publishes the records.
func NewRack(rack string, cfg Config, pub Publisher) *Rack {
	return &Rack{
		rack:    rack,
		cfg:     cfg.withDefaults(),
		pub:     pub,
		keep:    pub,
		now:     time.Now,
		taps:    make(map[Point]*open),
		pending: make(map[string][]pending),
		replies: make(map[string]paired),
	}
}

// KeepWith gives the records to store a way of their own (Keeper): a live
// record may be lost, a kept one may not. Call it before the Rack taps.
func (r *Rack) KeepWith(pub Publisher) { r.keep = pub }

// SetScenarioURN names the scenario this Rack runs now, as name:version. Every
// record made after it carries the name. An empty URN says no scenario runs.
func (r *Rack) SetScenarioURN(urn string) {
	if r != nil {
		r.scenario.Store(&urn)
	}
}

// Active reports whether a tap is open on a port. It is the only cost of a tap
// on a port that nobody looks at.
func (r *Rack) Active(gear, port string) bool {
	if r == nil {
		return false
	}
	_, ok := r.activeV.Load(Point{gear, port})
	return ok
}

// Handle answers one request. lookup finds the gears of the running scenario.
func (r *Rack) Handle(req Request, lookup Lookup) Reply {
	switch req.Op {
	case OpList:
		r.mu.Lock()
		defer r.mu.Unlock()
		r.expireLocked()
		return Reply{OK: true, Taps: r.listLocked()}
	case OpClose:
		if req.Gear == "" || req.Port == "" {
			return refuse(CodeBadRequest, "a close names a gear and a port")
		}
		r.mu.Lock()
		defer r.mu.Unlock()
		p := Point{req.Gear, req.Port}
		if t, ok := r.taps[p]; ok && req.Viewer != "" {
			delete(t.viewers, req.Viewer)
			t.pruneViewers(r.now())
			if len(t.viewers) > 0 {
				// Others still watch: the tap stays as they asked.
				return Reply{OK: true, Taps: []Open{openOf(p, t)}}
			}
		}
		r.endViewingLocked(p)
		return Reply{OK: true}
	case OpOpen:
		return r.openTap(req, lookup)
	default:
		return refuse(CodeBadRequest, fmt.Sprintf("unknown operation %q", req.Op))
	}
}

func (r *Rack) openTap(req Request, lookup Lookup) Reply {
	if req.Gear == "" || req.Port == "" {
		return refuse(CodeBadRequest, "an open names a gear and a port")
	}
	if req.TTLMillis <= 0 {
		return refuse(CodeBadRequest, "an open needs a time to live")
	}
	if req.KeepMillis < 0 {
		return refuse(CodeBadRequest, "a keep cannot be negative")
	}
	if req.ClearSet && req.Clear && !r.cfg.AllowClear {
		return refuse(CodeClearNotAllowed, "this Rack does not allow clear taps: rack.tap.allow_clear is off")
	}
	v, gearOK, portOK := lookup(req.Gear, req.Port)
	if !gearOK {
		return refuse(CodeUnknownGear, fmt.Sprintf("the running scenario has no gear %q on this Rack", req.Gear))
	}
	if !portOK {
		return refuse(CodeUnknownPort, fmt.Sprintf("gear %q has no port %q", req.Gear, req.Port))
	}
	p := Point{req.Gear, req.Port}
	ttl := time.Duration(req.TTLMillis) * time.Millisecond
	if r.cfg.MaxTTL > 0 && ttl > r.cfg.MaxTTL {
		ttl = r.cfg.MaxTTL
	}

	now := r.now()
	r.mu.Lock()
	defer r.mu.Unlock()
	keep, keepClear := time.Duration(req.KeepMillis)*time.Millisecond, req.KeepClear
	t, ok := r.taps[p]
	live := ok && now.Before(t.expires)
	if !req.KeepSet {
		keep, keepClear = 0, false
		if live {
			keep, keepClear = t.keep, t.keepClear
		}
	}
	clear := req.ClearSet && req.Clear
	if !req.ClearSet && live {
		clear = t.clear
	}
	// A renewal that changes what is kept or shown is recorded as an opening.
	renewed := live && t.clear == clear && t.keep == keep && t.keepClear == keepClear
	if !ok {
		t = r.newLocked(p, now)
	}
	t.viewer = v
	if t.viewers == nil {
		t.viewers = map[string]time.Time{}
	}
	t.viewers[req.Viewer] = now.Add(ttl)
	t.pruneViewers(now)
	t.clear = clear
	t.keep, t.keepClear = keep, keepClear
	o := openOf(p, t)
	o.Renewed = renewed
	return Reply{OK: true, Taps: []Open{o}}
}

// newLocked opens a tap on a port.
func (r *Rack) newLocked(p Point, now time.Time) *open {
	t := &open{
		subject:     Subject(r.rack, p.Gear, p.Port),
		keepSubject: KeepSubject(r.rack, p.Gear, p.Port),
		tokens:      float64(r.cfg.MaxRate),
		refill:      now,
	}
	r.taps[p] = t
	r.activeV.Store(p, struct{}{})
	return t
}

// SetScenario gives the Rack the taps that the applied scenario declares, by
// port. A tap the scenario no longer declares stays only while a viewer has
// it open. It returns a problem for each tap it cannot open as declared.
func (r *Rack) SetScenario(want map[Point]ScenarioTap, lookup Lookup) []string {
	if r == nil {
		if len(want) > 0 {
			return []string{"this Rack has no tap settings (rack.tap): the taps of the scenario are not open"}
		}
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for p, t := range r.taps {
		if _, ok := want[p]; !ok && t.scenario != nil {
			t.scenario = nil
			if !t.viewing(now) {
				r.closeLocked(p)
			}
		}
	}
	points := make([]Point, 0, len(want))
	for p := range want {
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool { return points[i].String() < points[j].String() })
	var problems []string
	for _, p := range points {
		st := want[p]
		v, gearOK, portOK := lookup(p.Gear, p.Port)
		if !gearOK {
			problems = append(problems, fmt.Sprintf("the scenario taps gear %q, which does not run on this Rack", p.Gear))
			continue
		}
		if !portOK {
			problems = append(problems, fmt.Sprintf("the scenario taps port %q of gear %q, which has no such port", p.Port, p.Gear))
			continue
		}
		if st.Clear && !r.cfg.AllowClear {
			problems = append(problems, fmt.Sprintf("the scenario keeps port %s clear, and rack.tap.allow_clear is off: its records are kept masked", p))
			st.Clear = false
		}
		t, ok := r.taps[p]
		if !ok {
			t = r.newLocked(p, now)
		}
		t.viewer = v
		t.scenario = &st
	}
	return problems
}

// Rebind gives the open taps the gears of a scenario that was just applied. A tap
// whose gear or port is gone closes.
func (r *Rack) Rebind(lookup Lookup) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for p, t := range r.taps {
		v, gearOK, portOK := lookup(p.Gear, p.Port)
		if !gearOK || !portOK {
			r.closeLocked(p)
			continue
		}
		t.viewer = v
	}
}

// CloseAll closes every tap, for a Rack that stops.
func (r *Rack) CloseAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for p := range r.taps {
		r.closeLocked(p)
	}
	r.pending = make(map[string][]pending)
	r.waiting = 0
	r.replies = make(map[string]paired)
}

func (r *Rack) closeLocked(p Point) {
	delete(r.taps, p)
	r.activeV.Delete(p)
}

// endViewingLocked ends what the viewers asked of the tap on a port. A tap the
// scenario declares stays open; any other closes.
func (r *Rack) endViewingLocked(p Point) {
	t, ok := r.taps[p]
	if !ok {
		return
	}
	if t.scenario == nil {
		r.closeLocked(p)
		return
	}
	t.endViewing()
}

func (r *Rack) expireLocked() {
	now := r.now()
	for p, t := range r.taps {
		t.pruneViewers(now)
		if !t.viewing(now) {
			r.endViewingLocked(p)
		}
	}
}

func (r *Rack) listLocked() []Open {
	out := make([]Open, 0, len(r.taps))
	for p, t := range r.taps {
		out = append(out, openOf(p, t))
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Gear != out[j].Gear {
			return out[i].Gear < out[j].Gear
		}
		return out[i].Port < out[j].Port
	})
	return out
}

// Observe copies one message that crossed a port of gear to its tap, if one is
// open. dir says whether the port is an input or an output. The message is not
// changed.
func (r *Rack) Observe(gear, port string, dir Direction, msg *fluxmsg.FluxMsg) {
	if !r.Active(gear, port) || msg == nil {
		return
	}
	now := r.now()
	p := Point{gear, port}

	r.mu.Lock()
	t, ok := r.taps[p]
	if !ok {
		r.mu.Unlock()
		return
	}
	viewing := t.viewing(now)
	if !viewing && t.scenario == nil {
		r.closeLocked(p)
		r.mu.Unlock()
		return
	}
	if !r.takeTokenLocked(t, now) {
		t.dropped++
		r.mu.Unlock()
		return
	}
	viewer, subject, keepSubject := t.viewer, t.subject, t.keepSubject
	keep, keptClear := t.kept(now)
	// The first view is the live one while a viewer watches, or the kept one.
	clear := keptClear
	if viewing {
		clear = t.clear
	}
	dropped := t.dropped
	t.dropped = 0
	r.mu.Unlock()

	rec := Record{
		Time:      now.UTC(),
		Rack:      r.rack,
		Gear:      gear,
		Port:      port,
		Direction: dir,
		MsgID:     msg.FluxID.String(),
		Clear:     clear,
		Dropped:   dropped,
	}
	r.fillIdentity(&rec, msg)
	fillEnvelope(&rec, msg, clear)
	if viewer == nil {
		fillMessage(&rec, msg, clear)
	} else if view, err := viewer.TapView(msg, clear); err != nil {
		rec.Error = err.Error()
	} else {
		fillView(&rec, view)
		r.pairRecord(&rec, view, msg.RefFluxID, now)
	}
	if viewing {
		if data, err := r.encode(&rec); err == nil {
			_ = r.pub(subject, data)
		}
	}
	if keep <= 0 {
		return
	}

	// The copy to keep is the live record when both are clear, or both
	// masked. Otherwise only the gear can build the other view, so it builds
	// a second one. The pair was found once, for the first view.
	kept := rec
	if keptClear != clear {
		kept = Record{
			Time: rec.Time, Rack: rec.Rack, Gear: rec.Gear, Port: rec.Port,
			Direction: rec.Direction, MsgID: rec.MsgID, Dropped: rec.Dropped,
			RequestID: rec.RequestID, RoundTripMicros: rec.RoundTripMicros, Clear: keptClear,
		}
		r.fillIdentity(&kept, msg)
		fillEnvelope(&kept, msg, keptClear)
		if viewer == nil {
			fillMessage(&kept, msg, keptClear)
		} else if view, err := viewer.TapView(msg, keptClear); err != nil {
			kept.Error = err.Error()
		} else {
			fillView(&kept, view)
		}
	}
	kept.KeepMillis = keep.Milliseconds()
	if data, err := r.encode(&kept); err == nil {
		_ = r.keep(keepSubject, data)
	}
}

// takeTokenLocked applies the rate cap of one tap.
func (r *Rack) takeTokenLocked(t *open, now time.Time) bool {
	if r.cfg.MaxRate <= 0 {
		return true
	}
	t.tokens += now.Sub(t.refill).Seconds() * float64(r.cfg.MaxRate)
	t.refill = now
	if limit := float64(r.cfg.MaxRate); t.tokens > limit {
		t.tokens = limit
	}
	if t.tokens < 1 {
		return false
	}
	t.tokens--
	return true
}

// fillIdentity copies the identity of a message into a record: what every
// record carries, with a spec or without.
func (r *Rack) fillIdentity(rec *Record, msg *fluxmsg.FluxMsg) {
	var names Names
	if fn := r.names.Load(); fn != nil {
		names = *fn
	}
	if msg.RefFluxID != uuid.Nil {
		rec.RefID = msg.RefFluxID.String()
	}
	if msg.SrcGearID != uuid.Nil {
		rec.SrcGear = msg.SrcGearID.String()
	}
	rec.TraceID, rec.Flags = msg.TraceID, msg.Flags
	if urn := r.scenario.Load(); urn != nil {
		rec.ScenarioURN = *urn
	}
	if msg.TSInit > 0 {
		rec.Made = time.Unix(0, msg.TSInit).UTC()
	}
	for _, h := range msg.Path {
		if h == nil {
			continue
		}
		hop := Hop{GearID: h.GearID.String(), At: time.Unix(0, h.TSNano).UTC()}
		if h.PortID != uuid.Nil {
			hop.PortID = h.PortID.String()
		}
		if names != nil {
			hop.Gear, hop.Port = names(h.GearID, h.PortID)
		}
		rec.Path = append(rec.Path, hop)
	}
}

// fillEnvelope writes the fluxMSG into a record as the bus encodes it: in
// CBOR diagnostic notation, and in a clear record its CBOR bytes in hex. A
// masked record leaves out the data and the raw payload.
func fillEnvelope(rec *Record, msg *fluxmsg.FluxMsg, clear bool) {
	m := *msg
	if !clear {
		rec.EnvelopeMasked = len(m.Data) > 0 || len(m.RawPayload) > 0
		m.Data, m.RawPayload = nil, nil
	}
	data, err := cbor.Marshal(&m)
	if err != nil {
		return
	}
	diag, err := cbor.Diagnose(data)
	if err != nil {
		return
	}
	rec.Envelope = diag
	if clear {
		rec.EnvelopeHex = hex.EncodeToString(data)
	}
}

// fillMessage builds the record of a message whose gear knows no spec: its
// headers, and its payload only when the record is clear.
func fillMessage(rec *Record, msg *fluxmsg.FluxMsg, clear bool) {
	if len(msg.Metadata) > 0 {
		rec.Metadata = make(map[string]string, len(msg.Metadata))
		for k, v := range msg.Metadata {
			rec.Metadata[k] = v
		}
	}
	hasPayload := len(msg.Data) > 0 || len(msg.RawPayload) > 0
	if !clear {
		rec.PayloadWithheld = hasPayload
		return
	}
	if len(msg.Data) > 0 {
		if data, err := json.Marshal(msg.Data); err == nil {
			rec.Data = data
		} else {
			rec.Error = "the payload is not JSON: " + err.Error()
		}
	}
	if len(msg.RawPayload) > 0 {
		rec.RawHex = hex.EncodeToString(msg.RawPayload)
	}
}

// fillView copies what the gear's view says about a message into a record.
func fillView(rec *Record, v View) {
	rec.Protocol, rec.SpecID, rec.SpecVersion, rec.SpecHash = v.Protocol, v.SpecID, v.SpecVersion, v.SpecHash
	rec.MTI = v.MTI
	rec.Fields = v.Fields
	rec.RawWithheld = v.RawWithheld
	if len(v.Raw) > 0 {
		rec.RawHex = hex.EncodeToString(v.Raw)
	}
	rec.Flow, rec.Key = v.Flow, v.Key
}

// pairRecord remembers a request, or pairs a reply with its request and writes
// the request and the round trip into the record.
func (r *Rack) pairRecord(rec *Record, v View, ref uuid.UUID, now time.Time) {
	if v.Key == "" || v.MTI == "" {
		return
	}
	switch v.Flow {
	case FlowRequest:
		r.remember(v.MTI+"|"+v.Key, rec.MsgID, now)
	case FlowResponse:
		if v.PairsWith == "" {
			return
		}
		refID := ""
		if ref != uuid.Nil {
			refID = ref.String()
		}
		if p, ok := r.pair(v.PairsWith+"|"+v.Key, rec.MsgID, refID, now); ok {
			rec.RequestID = p.request
			rec.RoundTripMicros = p.trip.Microseconds()
		}
	}
}

// noID is the FluxID of a message nobody gave one. Such messages cannot be
// told apart, so they are never taken for a second sighting of another.
var noID = uuid.Nil.String()

// remember adds a request to the ones waiting for a reply under key. A request
// crosses more than one tapped gear with the same FluxID: the round trip runs
// from the first time the Rack saw it, so a request already waiting is kept as
// it is.
func (r *Rack) remember(key, id string, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, p := range r.pending[key] {
		if id != noID && p.id == id && now.Sub(p.seen) < r.cfg.PairTTL {
			return
		}
	}
	if r.cfg.MaxPending > 0 && r.waiting >= r.cfg.MaxPending {
		r.sweepLocked(now)
		if r.waiting >= r.cfg.MaxPending {
			return
		}
	}
	r.pending[key] = append(r.pending[key], pending{id: id, seen: now})
	r.waiting++
}

// pair finds the request a reply answers and takes it out of the requests
// waiting. A reply that names its request in RefFluxID pairs with that request;
// otherwise it pairs with the oldest request waiting under key, so replies that
// come back in order pair one for one, and a reply that overtakes another takes
// the oldest request it can answer. The pair is kept by the FluxID of the
// reply: each tapped gear the reply crosses reports the same request and the
// same round trip.
func (r *Rack) pair(key, reply, ref string, now time.Time) (paired, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p, ok := r.replies[reply]; ok && reply != noID && now.Sub(p.seen) < r.cfg.PairTTL {
		return p, true
	}
	queue := r.pending[key]
	// The request the reply names, or else the oldest one still waiting.
	at := -1
	for i, p := range queue {
		if now.Sub(p.seen) >= r.cfg.PairTTL {
			continue
		}
		if ref != "" && p.id == ref {
			at = i
			break
		}
		if at < 0 {
			at = i
		}
	}
	if at < 0 {
		return paired{}, false
	}
	p := queue[at]
	r.pending[key] = append(queue[:at:at], queue[at+1:]...)
	if len(r.pending[key]) == 0 {
		delete(r.pending, key)
	}
	r.waiting--
	got := paired{request: p.id, trip: now.Sub(p.seen), seen: now}
	if got.request == noID {
		got.request = ""
	}
	if reply == noID {
		return got, true
	}
	if r.cfg.MaxPending > 0 && len(r.replies) >= r.cfg.MaxPending {
		r.sweepLocked(now)
	}
	if r.cfg.MaxPending <= 0 || len(r.replies) < r.cfg.MaxPending {
		r.replies[reply] = got
	}
	return got, true
}

// sweepLocked drops the requests and the pairs older than the pair TTL.
func (r *Rack) sweepLocked(now time.Time) {
	for k, queue := range r.pending {
		kept := queue[:0]
		for _, p := range queue {
			if now.Sub(p.seen) < r.cfg.PairTTL {
				kept = append(kept, p)
			} else {
				r.waiting--
			}
		}
		if len(kept) == 0 {
			delete(r.pending, k)
		} else {
			r.pending[k] = kept
		}
	}
	for id, p := range r.replies {
		if now.Sub(p.seen) >= r.cfg.PairTTL {
			delete(r.replies, id)
		}
	}
}

// encode marshals a record within the size cap: first without the CBOR bytes
// of the envelope, then without the raw frame, then without the envelope, and
// last without the fields, the payload and the metadata.
func (r *Rack) encode(rec *Record) ([]byte, error) {
	data, err := json.Marshal(rec)
	if err != nil || r.cfg.MaxRecordBytes <= 0 || len(data) <= r.cfg.MaxRecordBytes {
		return data, err
	}
	rec.Truncated = true
	if rec.EnvelopeHex != "" {
		rec.EnvelopeHex = ""
		if data, err = json.Marshal(rec); err != nil || len(data) <= r.cfg.MaxRecordBytes {
			return data, err
		}
	}
	if rec.RawHex != "" {
		rec.RawHex = ""
		rec.RawWithheld = true
		if data, err = json.Marshal(rec); err != nil || len(data) <= r.cfg.MaxRecordBytes {
			return data, err
		}
	}
	if rec.Envelope != "" {
		rec.Envelope = ""
		if data, err = json.Marshal(rec); err != nil || len(data) <= r.cfg.MaxRecordBytes {
			return data, err
		}
	}
	rec.Fields = nil
	if rec.Data != nil {
		rec.Data, rec.PayloadWithheld = nil, true
	}
	rec.Metadata = nil
	return json.Marshal(rec)
}

func refuse(code, msg string) Reply { return Reply{OK: false, Code: code, Error: msg} }
