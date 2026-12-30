// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package tap copies the messages that cross one port of a gear, on its Rack,
// while somebody looks.
//
// The wires between the gears of one Rack run in memory and never reach the bus,
// so nothing outside the Rack can see those messages. A tap asks the Rack to copy
// what crosses one port to a subject of its own, for a time to live. When nobody
// renews it, it stops. When no tap is open, it costs nothing.
//
// A gear that knows the spec of its messages builds the copy, masked by that spec
// unless the tap asks for clear values and the Rack's own configuration allows
// them. For any other gear the Rack builds it: the message's identity, headers and
// metadata, and its payload only when the tap is clear.
//
// Three subjects carry it:
//
//	flux.tapctl.<rack>                  request and reply: open, renew, close or list taps
//	flux.tap.<rack>.<gear>.<port>       one Record for each message that crosses the port
//	flux.tapkeep.<rack>.<gear>.<port>   the copy of each Record the Mixer stores, for a
//	                                    tap opened with a keep
//
// The live records travel on core NATS with no stream. A tap opened with a keep
// also publishes a copy of each record to keep, which a stream captures for the
// Mixer to store. That copy is masked unless the Mixer allows storing clear
// values.
package tap

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
)

const (
	ctrlPrefix = "flux.tapctl."
	dataPrefix = "flux.tap."
	keepPrefix = "flux.tapkeep."
)

// CtrlSubject is the subject on which a Rack answers tap requests.
func CtrlSubject(rack string) string { return ctrlPrefix + fluxmsg.SubjectToken(rack) }

// Subject is the subject on which a Rack publishes the records of one port.
func Subject(rack, gear, port string) string {
	return dataPrefix + pointTokens(rack, gear, port)
}

func pointTokens(rack, gear, port string) string {
	return fluxmsg.SubjectToken(rack) + "." + fluxmsg.SubjectToken(gear) + "." + fluxmsg.SubjectToken(port)
}

// RackSubjects matches the records of every port of one Rack.
func RackSubjects(rack string) string { return dataPrefix + fluxmsg.SubjectToken(rack) + ".>" }

// KeepSubject is the subject on which a Rack publishes the records of one port
// that the Mixer stores.
func KeepSubject(rack, gear, port string) string {
	return keepPrefix + pointTokens(rack, gear, port)
}

// RackKeepSubjects matches the records to store of every port of one Rack.
func RackKeepSubjects(rack string) string { return keepPrefix + fluxmsg.SubjectToken(rack) + ".>" }

// ParseKeepSubject reads the Rack, the gear and the port from a KeepSubject.
func ParseKeepSubject(subject string) (rack, gear, port string, ok bool) {
	rest, found := strings.CutPrefix(subject, keepPrefix)
	if !found {
		return "", "", "", false
	}
	parts := strings.Split(rest, ".")
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", false
	}
	return parts[0], parts[1], parts[2], true
}

// KeepSubjects matches the records to store of every Rack: what the stream of
// stored records captures.
const KeepSubjects = keepPrefix + ">"

// Op is what a Request asks for.
type Op string

const (
	// OpOpen opens a tap, or renews one that is open.
	OpOpen Op = "open"
	// OpClose closes a tap.
	OpClose Op = "close"
	// OpList lists the taps that are open.
	OpList Op = "list"
)

// Request is sent to CtrlSubject.
type Request struct {
	Op Op `json:"op"`
	// Gear and Port name the port to tap. An open and a close need both.
	Gear string `json:"gear,omitempty"`
	Port string `json:"port,omitempty"`
	// TTLMillis is how long the tap lives without a renewal. The Rack caps it.
	TTLMillis int64 `json:"ttl_ms,omitempty"`
	// Clear asks for values that are not masked. The Rack refuses it unless its
	// own configuration allows clear taps.
	Clear bool `json:"clear,omitempty"`
	// ClearSet says the request sets Clear. Without it, a renewal leaves the
	// live tap clear or masked as it is, and a new tap is masked: a viewer
	// that renews a tap does not change what another one sees.
	ClearSet bool `json:"clear_set,omitempty"`
	// KeepMillis is how long the Mixer keeps each record of this tap after it
	// is made. Zero keeps none: the tap is live only. The Mixer caps it.
	KeepMillis int64 `json:"keep_ms,omitempty"`
	// KeepClear says the Mixer may store clear values. The Mixer sets it from
	// its own configuration. Without it, the records of a clear tap are kept
	// masked.
	KeepClear bool `json:"keep_clear,omitempty"`
	// KeepSet says the request sets the keep, to KeepMillis and KeepClear.
	// Without it, a renewal leaves the keep of the live tap as it is, so a
	// viewer that renews a tap does not stop the keep another one asked for,
	// and a new tap keeps nothing.
	KeepSet bool `json:"keep_set,omitempty"`
	// Viewer names who holds the tap open, so several viewers of one port are
	// counted and a close from one of them ends only its part. Empty is one
	// viewer shared by every request that names none. A close without a viewer
	// ends what every viewer asked.
	Viewer string `json:"viewer,omitempty"`
}

// Refusal codes in a Reply.
const (
	CodeBadRequest  = "bad_request"
	CodeUnknownGear = "unknown_gear"
	// CodeUnknownPort: the gear has no such port.
	CodeUnknownPort = "unknown_port"
	// CodeClearNotAllowed: the Rack's configuration does not allow clear taps.
	CodeClearNotAllowed = "clear_not_allowed"
	// CodeKeepNotAllowed: the Mixer does not store tap records.
	CodeKeepNotAllowed = "keep_not_allowed"
)

// Reply answers a Request.
type Reply struct {
	OK    bool   `json:"ok"`
	Code  string `json:"code,omitempty"`
	Error string `json:"error,omitempty"`
	// Taps holds the tap that was opened or renewed, or every open tap for OpList.
	Taps []Open `json:"taps,omitempty"`
}

// Open is one open tap.
type Open struct {
	Gear string `json:"gear"`
	Port string `json:"port"`
	// Expires, Clear and KeepMillis are what the viewers asked for. A tap
	// that only the scenario declares has no Expires.
	Expires time.Time `json:"expires,omitzero"`
	Clear   bool      `json:"clear,omitempty"`
	// KeepMillis is how long the Mixer keeps each record of the tap. Zero
	// keeps none.
	KeepMillis int64 `json:"keep_ms,omitempty"`
	// ScenarioKeepMillis is the keep the scenario declares for the port, and
	// ScenarioClear says the scenario stores clear values. A viewer cannot
	// lower them. The Mixer keeps each record for the longer of the two keeps.
	ScenarioKeepMillis int64 `json:"scenario_keep_ms,omitempty"`
	ScenarioClear      bool  `json:"scenario_clear,omitempty"`
	// Viewers counts the viewers that hold the tap open.
	Viewers int `json:"viewers,omitempty"`
	// Renewed says the open extended a tap that was already open with the same
	// clear and keep settings. The Mixer records an opening once, not each
	// renewal.
	Renewed bool `json:"renewed,omitempty"`
}

// Direction says whether the message entered the gear (an input port) or left
// it (an output port).
type Direction string

const (
	In  Direction = "in"
	Out Direction = "out"
)

// Flows of a message, from the spec's message catalog.
const (
	FlowRequest  = "request"
	FlowResponse = "response"
)

// Field is one value of a message.
type Field struct {
	// ID is the field number. Sub names a subfield of it.
	ID  int    `json:"id"`
	Sub string `json:"sub,omitempty"`
	// Alias is the spec's name for the field, when it has one.
	Alias string `json:"alias,omitempty"`
	Value string `json:"value"`
	// Masked says the value was masked on the Rack.
	Masked bool `json:"masked,omitempty"`
}

// View is what a gear returns for one message: the decoded fields, masked unless
// clear values were asked for, and what the spec says about the message.
type View struct {
	Protocol    string
	SpecID      string
	SpecVersion string
	SpecHash    string
	MTI         string
	Fields      []Field
	// Raw is the frame as it crossed the socket. A masked view leaves it empty
	// when the message carries a sensitive value, and sets RawWithheld.
	Raw         []byte
	RawWithheld bool
	// Flow is FlowRequest or FlowResponse, from the spec's message catalog.
	// PairsWith is the MTI of the message that pairs with this one.
	Flow      string
	PairsWith string
	// Key is the correlation key: the values of the spec's correlate_on fields.
	// Empty when the message does not carry all of them.
	Key string
}

// Viewer is implemented by a gear that knows the spec of its messages, so it can
// mask them. A tap on a port of any other gear gets the record the Rack builds.
type Viewer interface {
	TapView(msg *fluxmsg.FluxMsg, clear bool) (View, error)
}

// Record is published on Subject for each message that crosses a tapped port.
type Record struct {
	Time      time.Time `json:"time"`
	Rack      string    `json:"rack"`
	Gear      string    `json:"gear"`
	Port      string    `json:"port"`
	Direction Direction `json:"direction"`
	MsgID     string    `json:"msg_id"`

	// The identity of the message, on every record.
	RefID   string    `json:"ref_id,omitempty"`
	TraceID string    `json:"trace_id,omitempty"`
	SrcGear string    `json:"src_gear,omitempty"`
	Flags   uint32    `json:"flags,omitempty"`
	Made    time.Time `json:"made,omitzero"`
	Path    []Hop     `json:"path,omitempty"`
	// ScenarioURN names the scenario the Rack ran when it saw the message, as
	// the content store names it: name:version. Empty while no scenario runs.
	ScenarioURN string `json:"scenario_urn,omitempty"`

	// Metadata holds the headers of a message with no spec: what the Rack
	// builds for a gear that is not a Viewer. They are not masked.
	Metadata map[string]string `json:"metadata,omitempty"`
	// Data is the payload of a message with no spec, as JSON, only in a clear
	// record. PayloadWithheld says a masked record left the payload out.
	Data            json.RawMessage `json:"data,omitempty"`
	PayloadWithheld bool            `json:"payload_withheld,omitempty"`

	// Envelope is the fluxMSG as the bus encodes it, in CBOR diagnostic
	// notation (RFC 8949): every field by its key. A masked record leaves out
	// the data and the raw payload, which can carry sensitive values, and
	// sets EnvelopeMasked.
	Envelope       string `json:"envelope,omitempty"`
	EnvelopeMasked bool   `json:"envelope_masked,omitempty"`
	// EnvelopeHex is the fluxMSG in CBOR, in hex, only in a clear record.
	EnvelopeHex string `json:"envelope_hex,omitempty"`

	Protocol    string  `json:"protocol,omitempty"`
	SpecID      string  `json:"spec_id,omitempty"`
	SpecVersion string  `json:"spec_version,omitempty"`
	SpecHash    string  `json:"spec_hash,omitempty"`
	MTI         string  `json:"mti,omitempty"`
	Fields      []Field `json:"fields,omitempty"`
	// RawHex is the frame in hex, when the record carries it.
	RawHex      string `json:"raw_hex,omitempty"`
	RawWithheld bool   `json:"raw_withheld,omitempty"`
	// Truncated says the record was cut to the Rack's size cap.
	Truncated bool `json:"truncated,omitempty"`
	Clear     bool `json:"clear,omitempty"`

	Flow string `json:"flow,omitempty"`
	Key  string `json:"key,omitempty"`
	// RequestID and RoundTripMicros are set on a reply that pairs with a request
	// the Rack saw first. The round trip is measured on the Rack clock, from the
	// first time the Rack saw that request.
	RequestID       string `json:"request_id,omitempty"`
	RoundTripMicros int64  `json:"round_trip_us,omitempty"`

	// Error says the gear could not build a view of the message.
	Error string `json:"error,omitempty"`
	// Dropped is the number of records dropped by the rate cap since the last
	// record published.
	Dropped uint64 `json:"dropped,omitempty"`
	// KeepMillis is set on the copy published on KeepSubject: how long the
	// Mixer keeps it after Time.
	KeepMillis int64 `json:"keep_ms,omitempty"`
}

// Hop is one gear a message crossed, from the message's path.
type Hop struct {
	GearID string `json:"gear_id"`
	PortID string `json:"port_id,omitempty"`
	// Gear and Port name the hop when it is on the Rack that tapped the
	// message. A hop on another Rack has its ids only.
	Gear string    `json:"gear,omitempty"`
	Port string    `json:"port,omitempty"`
	At   time.Time `json:"at"`
}
