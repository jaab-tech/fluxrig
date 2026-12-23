// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package codec

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/moov-io/iso8583"
	"github.com/moov-io/iso8583/field"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears/native/iso8583/codec/sdl"
	"github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// Config holds the configuration for the ISO8583 Codec gear.
type Config struct {
	Name      string `json:"name"`
	SpecPath  string `json:"spec_path"`
	Direction string `json:"direction"`
	OnError   string `json:"on_error"`
	// Validation decides what the spec's semantic rules do to traffic:
	// "off" (default), "warn" or "enforce". See validation constants.
	Validation string `json:"validation"`
}

// What the spec's semantic rules do to traffic.
//
// The default is off, and deliberately: a message accepted yesterday must not be
// rejected today because the code was upgraded, and warning on every message is
// a cost an operator did not ask for. "warn" is how you find out whether your
// spec matches your traffic; "enforce" is the decision you make afterwards.
const (
	ValidationOff     = "off"
	ValidationWarn    = "warn"
	ValidationEnforce = "enforce"
)

// Gear implements the NativeGear interface for the ISO8583 Codec.
type Gear struct {
	logger  *slog.Logger
	name    string
	emit    func(*fluxmsg.FluxMsg)
	emitter sdk.PortEmitter

	moovSpec  *iso8583.MessageSpec
	meta      *sdl.FieldMeta
	direction string // "auto", "encode", "decode"
	onError   string // "drop", "reject", "kill"

	// validation is off, warn or enforce; validator is nil when off, so the
	// hot path costs a nil check rather than a decision.
	validation string
	validator  *sdl.Validator

	// Telemetry
	meter       metric.Meter
	msgTotal    metric.Int64Counter
	latency     metric.Float64Histogram
	fieldsCount metric.Int64Histogram
	errTotal    metric.Int64Counter
	violations  metric.Int64Counter
}

// Init loads configuration and prepares the gear.
func (g *Gear) Init(ctx sdk.GearContext) error {
	g.name = ctx.GearName()
	g.logger = ctx.Logger().With("type", "codec_iso8583")
	g.emitter = ctx.Emitter()
	config := ctx.Config()

	// 1. Load Spec
	specPath, _ := config["spec_path"].(string)
	if specPath == "" {
		// Fallback to legacy key "spec"
		specPath, _ = config["spec"].(string)
	}

	if specPath == "" {
		return fmt.Errorf("missing 'spec_path' in configuration")
	}

	moovSpec, meta, specContent, err := loadConfiguredSpec(ctx, specPath)
	if err != nil {
		return fmt.Errorf("failed to load SDL spec from %s: %w", specPath, err)
	}
	g.moovSpec = moovSpec
	g.meta = meta

	// Patch once here, not per message: both encode and decode need
	// nil-safe Enc/Pref/Packer, and the encode path never patched at
	// all (every encode through a field with nil Enc panicked in
	// moov's default packer).
	g.patchMoovSpecForDecode()

	// 2. Config options
	g.direction, _ = config["direction"].(string)
	if g.direction == "" {
		g.direction = "auto"
	}

	g.onError, _ = config["on_error"].(string)
	if g.onError == "" {
		g.onError = "drop"
	}

	g.validation, _ = config["validation"].(string)
	if g.validation == "" {
		g.validation = ValidationOff
	}
	switch g.validation {
	case ValidationOff:
	case ValidationWarn, ValidationEnforce:
		// Compiled once, at boot. A spec whose rules cannot compile must fail
		// here and not per transaction: a Rack that started has already told the
		// Mixer it is serving this protocol.
		spec, errS := sdl.ParseSemantic(specContent)
		if errS != nil {
			return fmt.Errorf("validation is %q but the spec cannot be read for it: %w", g.validation, errS)
		}
		v, errV := sdl.NewValidator(spec)
		if errV != nil {
			return fmt.Errorf("validation is %q but the spec's rules do not compile: %w", g.validation, errV)
		}
		g.validator = v
	default:
		return fmt.Errorf("unknown validation %q; use %q, %q or %q",
			g.validation, ValidationOff, ValidationWarn, ValidationEnforce)
	}

	// 3. Telemetry
	g.meter = otel.GetMeterProvider().Meter("fluxrig/gears/codec_iso8583")
	g.msgTotal, _ = g.meter.Int64Counter("flux.gear.messages_in", metric.WithDescription("Total messages processed by gear"))
	g.latency, _ = g.meter.Float64Histogram("flux.gear.processing_time_ms", metric.WithDescription("Gear processing latency"), metric.WithUnit("ms"))
	g.fieldsCount, _ = g.meter.Int64Histogram("flux.codec.iso8583.fields_count", metric.WithDescription("Number of fields processed per message"))
	g.errTotal, _ = g.meter.Int64Counter("flux.gear.errors", metric.WithDescription("Total gear errors"))
	g.violations, _ = g.meter.Int64Counter("flux.iso8583.violations",
		metric.WithDescription("Semantic rules broken by messages, by severity and kind"))

	g.logger.Info("Initialized ISO8583 Codec",
		"spec", specPath,
		"hash", meta.SpecHash,
		"spec_version", meta.SpecVersion,
		"direction", g.direction,
		"validation", g.validation,
	)

	return nil
}

// Start begins the active lifecycle of the Gear.
func (g *Gear) Start(ctx context.Context, emit func(*fluxmsg.FluxMsg)) error {
	g.emit = emit
	g.logger.Info("starting gear",
		"flux.type", "GEAR",
		"flux.name", g.name,
		"type", "codec_iso8583",
	)
	return nil
}

// Process handles an incoming message (Filter Mode).
func (g *Gear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	start := time.Now()

	// 1. Determine direction
	dir := g.direction
	if dir == "auto" {
		if len(msg.RawPayload) > 0 {
			dir = "decode"
		} else {
			dir = "encode"
		}
	}

	var err error
	var fields []int
	var mti string

	if dir == "decode" {
		mti, fields, err = g.decode(msg)
	} else {
		mti, fields, err = g.encode(msg)
	}

	// The spec's own rules, applied to the message the codec just made sense of.
	// Only after a successful decode or encode: there is nothing to judge about
	// bytes that did not parse, and the parse error is the more useful one.
	if err == nil && g.validator != nil {
		err = g.applyRules(ctx, msg, mti, dir, gearAttrsFor(g.name, dir))
	}

	duration := time.Since(start)

	// 2. Telemetry
	status := "ok"
	gearAttrs := gearAttrsFor(g.name, dir)

	if err != nil {
		g.errTotal.Add(ctx, 1, metric.WithAttributes(append(gearAttrs,
			attribute.String("error_type", "processing"),
		)...))

		g.logger.Warn("Codec processing failed",
			"direction", dir,
			"error", err,
			"spec_hash", g.meta.SpecHash,
			"spec_version", g.meta.SpecVersion,
		)

		switch g.onError {
		case "drop":
			return nil, nil // Filter out
		case "reject":
			// The message leaves on the error port, so the scenario can answer it.
			reason := ReasonFailed
			var rejection ruleRejection
			if errors.As(err, &rejection) {
				reason = ReasonViolation
			}
			msg.Metadata["error.reason"] = reason
			msg.Metadata["error.gear"] = g.name
			msg.Metadata["error.message"] = err.Error()
			if errEmit := g.emitter.Emit(portError, msg); errEmit != nil {
				g.logger.Warn("Rejected message not emitted; is the error port wired?", "direction", dir, "error", errEmit)
			}
			return nil, nil
		}
		return msg, err
	}

	// Success Telemetry
	msgAttrs := append(gearAttrs,
		attribute.String("mti", mti),
		attribute.String("status", status),
	)
	g.msgTotal.Add(ctx, 1, metric.WithAttributes(msgAttrs...))
	g.latency.Record(ctx, float64(duration.Milliseconds()), metric.WithAttributes(msgAttrs...))
	g.fieldsCount.Record(ctx, int64(len(fields)), metric.WithAttributes(gearAttrs...))

	// Persist metadata
	msg.Metadata["codec.spec_hash"] = g.meta.SpecHash
	// The hash proves which bytes; the id and version state which contract. A
	// trace carrying only the hash tells whoever reads it nothing they can act
	// on -- they cannot tell a comment change from a rule change, and they
	// cannot name the spec to whoever owns it.
	msg.Metadata["codec.spec_id"] = g.meta.SpecID
	msg.Metadata["codec.spec_version"] = g.meta.SpecVersion
	msg.Metadata["codec.protocol"] = g.meta.Protocol
	if mti != "" {
		msg.Metadata["iso8583.mti"] = mti
		if len(mti) >= mtiClassLen {
			// The first two digits are the version and the message class, which
			// a request and its reply share: 0100 and 0110 both yield "01",
			// while a reversal pair yields "04". The last two digits are the
			// function and origin, and those are exactly what differs between
			// the two, so the full MTI cannot correlate them.
			//
			// This exists so a correlation key can be scoped by message class.
			// Without it, an authorization and a reversal carrying the same
			// trace number collide in a correlation store.
			msg.Metadata["iso8583.mti_class"] = mti[:mtiClassLen]
		}
	}

	g.logger.Debug("Codec message processed",
		"flux_id", msg.FluxID.String(),
		"direction", dir,
		"mti", mti,
		"fields", fields,
		"duration_us", duration.Microseconds(),
		"spec_hash", g.meta.SpecHash,
		"spec_version", g.meta.SpecVersion,
	)

	// TRACE: Per-field dump
	if g.logger.Enabled(ctx, logger.LevelTrace) {
		g.traceFields(ctx, dir, mti, msg)
	}

	return msg, nil
}

// mtiClassLen is the number of leading MTI digits that a request and its reply
// have in common: the version and the message class.
const mtiClassLen = 2

func (g *Gear) decode(msg *fluxmsg.FluxMsg) (_ string, _ []int, err error) {
	isoMsg, err := g.unpack(msg)
	if err != nil {
		return "", nil, err
	}
	// Panic recovery for the field extraction. A named error return, set here,
	// is required: with unnamed returns a recovered panic falls through to the
	// zero values ("", nil, nil), which is exactly the "panic reads as a
	// successful decode" bug 4c9d2b6 fixed for Unpack, reopened one
	// function-scope out for any panic in the field-extraction loop (a
	// malformed spec, a nil bitmap edge case, a future moov-io change).
	defer func() {
		if r := recover(); r != nil {
			g.logger.Error("decode panic recovered",
				"panic", r,
				"raw_payload_len", len(msg.RawPayload),
				"stack", string(debug.Stack()))
			err = fmt.Errorf("panic during decode: %v", r)
		}
	}()
	mti, present := g.fill(isoMsg, msg, nil)
	return mti, present, nil
}

// unpack reads the raw payload of msg with the spec. On an error it still
// returns the message, which holds the MTI, the bitmap and the fields read
// before the one that failed: an inspection lays those out.
func (g *Gear) unpack(msg *fluxmsg.FluxMsg) (isoMsg *iso8583.Message, err error) {
	if g.moovSpec == nil {
		return nil, fmt.Errorf("moovSpec not initialized")
	}
	isoMsg = iso8583.NewMessage(g.moovSpec)
	if isoMsg == nil {
		return nil, fmt.Errorf("failed to create isoMsg from moovSpec")
	}
	// Panic recovery for Unpack. A panic must become the unpack error: leaving
	// it at its zero value would let the caller treat a message that paniced
	// mid-parse as successfully decoded.
	defer func() {
		if r := recover(); r != nil {
			g.logger.Error("unpack panic recovered", "panic", r, "raw_payload_len", len(msg.RawPayload), "stack", string(debug.Stack()))
			err = fmt.Errorf("unpack failed: panic during unpack: %v", r)
		}
	}()
	if unpackErr := isoMsg.Unpack(msg.RawPayload); unpackErr != nil {
		return isoMsg, fmt.Errorf("unpack failed: %w", unpackErr)
	}
	return isoMsg, nil
}

// fill copies the fields of an unpacked message into msg, under their numbers
// and aliases, with their parts. keep, when set, limits it to the fields it
// accepts; the MTI is always copied. It returns the MTI and the fields copied.
func (g *Gear) fill(isoMsg *iso8583.Message, msg *fluxmsg.FluxMsg, keep func(id int) bool) (string, []int) {
	mti, _ := isoMsg.GetString(0)
	mti = fixedWidth(isoMsg.GetField(0), mti)
	if len(mti) > 0 {
		for len(mti) < 4 {
			mti = "0" + mti
		}
	}
	presentFields := make([]int, 0)

	bitmap := isoMsg.Bitmap()
	if bitmap == nil {
		g.logger.Warn("decode: bitmap is nil, cannot iterate fields")
		return mti, presentFields
	}

	// Bitmap starts at field 1, but MTI is field 0
	for i := 0; i <= 128; i++ {
		if i > 0 && !bitmap.IsSet(i) {
			continue
		}
		if keep != nil && i > 0 && !keep(i) {
			continue
		}

		// Map to Data using Alias if available
		val, err := isoMsg.GetString(i)
		if err != nil {
			continue
		}
		val = fixedWidth(isoMsg.GetField(i), val)
		// A positional composite is presented by its digits, not its packed bytes.
		if comp, ok := isoMsg.GetField(i).(*field.Composite); ok && isPositionalComposite(comp) {
			if digits, err := positionalDigits(comp); err == nil {
				val = digits
			}
		}

		raw, rawErr := isoMsg.GetBytes(i)
		stored := storable(val, raw, rawErr, isBinaryField(isoMsg.GetField(i)))

		alias, ok := g.meta.Aliases[i]
		if ok {
			_ = msg.Set(alias, stored)
		}
		// Always store in Data with field prefix for transparency/trace.
		key := fmt.Sprintf("iso8583.field.%d", i)
		_ = msg.Set(key, stored)
		g.setPositionalPartAliases(msg, i, stored)

		// presentFields reports what actually landed in Data — not what the
		// bitmap promised. A failed GetString above skips the field, and
		// logging the bitmap here once sent a debug session after fields
		// that were never emitted.
		presentFields = append(presentFields, i)

		// Subfield Extraction
		f := isoMsg.GetField(i)
		if f == nil {
			continue
		}
		if comp, ok := f.(*field.Composite); ok && comp != nil {
			// Ranging a nil map is a no-op; no nil check needed.
			for subKey, subField := range comp.GetSubfields() {
				if subField == nil {
					continue
				}
				// Additional safety: check subfield spec is not nil
				if subField.Spec() == nil {
					g.logger.Warn("decode: subfield has nil spec, skipping", "field", i, "subfield", subKey)
					continue
				}
				// Per-subfield panic recovery
				func() {
					defer func() {
						if r := recover(); r != nil {
							g.logger.Error("subfield processing panic recovered", "field", i, "subfield", subKey, "panic", r)
						}
					}()
					subVal, err := subField.String()
					if err != nil {
						return
					}
					subVal = fixedWidth(subField, subVal)
					subRaw, subRawErr := subField.Bytes()
					if subRawErr != nil {
						return
					}
					subStored := storable(subVal, subRaw, subRawErr, isBinaryField(subField))

					// 1. Raw Subfield ID
					_ = msg.Set(fmt.Sprintf("iso8583.field.%d.%s", i, subKey), subStored)

					// 2. Alias for Subfield (if defined)
					if subAliases, hasSubAliases := g.meta.SubAliases[i]; hasSubAliases {
						if alias, hasAlias := subAliases[subKey]; hasAlias {
							_ = msg.Set(alias, subStored)
						}
					}
				}()
			}
		}
	}

	g.preserveUnknownTags(isoMsg, msg)

	return mti, presentFields
}

// patchMoovSpecForDecode makes the compiled spec safe to pack and unpack.
// See sdl.MakeNilSafe.
func (g *Gear) patchMoovSpecForDecode() {
	sdl.MakeNilSafe(g.moovSpec)
}

// fixedWidth gives a decoded fixed-length field back the width the wire
// carried. See sdl.FixedWidth, which the iso8583-tool decode mode shares.
func fixedWidth(f field.Field, val string) string {
	return sdl.FixedWidth(f, val)
}

// storable picks the representation a decoded value must take to survive the
// bus.
//
// A fluxMsg travels as CBOR, which encodes a Go string as a text string and so
// requires valid UTF-8. Binary payloads -- composites, PIN blocks, MACs, EMV
// tags -- are not text, and holding them in a string corrupts the message the
// first time it crosses a rack boundary: the receiving end rejects the whole
// message, not just the offending field.
//
// Every place a decoded value enters Data must go through here. A single path
// that skips it, an alias for instance, is enough to lose the message.
//
// binary says the wire field is a binary type (Binary or Hex). Its text form is
// hex, which is always valid UTF-8, so the validity check alone would keep the
// hex text. The encoder then packs that text as bytes and the field comes back
// with every byte doubled. A binary field is stored as its bytes.
func storable(val string, raw []byte, rawErr error, binary bool) any {
	if rawErr == nil && (binary || !utf8.ValidString(val)) {
		return raw
	}
	return val
}

// isBinaryField reports whether a wire field carries raw bytes rather than text.
func isBinaryField(f field.Field) bool {
	switch f.(type) {
	case *field.Binary, *field.Hex:
		return true
	default:
		return false
	}
}

// unknownTagsKey holds TLV tags present on the wire but absent from the spec.
// They are kept so a re-encoded message still carries the brand-specific data
// it arrived with, which for a switch is the difference between forwarding a
// message and quietly truncating it.
const unknownTagsKey = "iso8583.unknown_tags"

// toBytes reports whether a Data value is a binary payload. CBOR decodes a byte
// string back into []byte, so a value that made the round trip across the bus
// still arrives as bytes rather than as text.
func toBytes(v any) ([]byte, bool) {
	switch b := v.(type) {
	case []byte:
		return b, true
	default:
		return nil, false
	}
}

// preserveUnknownTags copies retained unknown TLV tags into the fluxMsg, for a
// downstream gear to inspect (logging, routing, an audit trail) without having
// to re-parse the raw bytes of whatever composite field carried them.
//
// It does not affect whether those tags survive re-encoding: they already do,
// because the composite field's own raw bytes (stored under iso8583.field.N by
// the loop above, via GetBytes) already include every subfield the wire
// unpacked into it, known or not, and BinaryField/encode round-trips those
// bytes whole (see TestTLVSurvivesTheBus). This is a second, independent copy
// for visibility, not the mechanism fidelity depends on.
//
// Values are stored as []byte on purpose. A fluxMsg crosses gear and rack
// boundaries as CBOR, which encodes a Go string as a text string and therefore
// requires valid UTF-8; an unknown TLV value is arbitrary binary and would fail
// to survive that round trip. Byte slices encode as CBOR byte strings and come
// back identical.
func (g *Gear) preserveUnknownTags(isoMsg *iso8583.Message, msg *fluxmsg.FluxMsg) {
	unknown := iso8583.UnknownTags(isoMsg)
	if len(unknown) == 0 {
		return
	}
	tags := make(map[string][]byte, len(unknown))
	for path, f := range unknown {
		raw, err := f.Bytes()
		if err != nil {
			continue
		}
		tags[path] = raw
	}
	if len(tags) > 0 {
		// Set, not a direct msg.Data[unknownTagsKey] assignment: unknownTagsKey
		// contains a dot, and every reader in this codebase (Get, and anything
		// built on it) resolves a dotted key by descending into nested maps, not
		// by treating the dots as part of one flat key. decode's own field loop
		// already made Data["iso8583"] a nested map via the same Set convention,
		// so a flat assignment here landed a second, sibling top-level key that
		// Get("iso8583.unknown_tags") could never reach: it looks for
		// Data["iso8583"]["unknown_tags"], not Data["iso8583.unknown_tags"].
		_ = msg.Set(unknownTagsKey, tags)
	}
}

func (g *Gear) encode(msg *fluxmsg.FluxMsg) (string, []int, error) {
	isoMsg := iso8583.NewMessage(g.moovSpec)

	mti := msg.Metadata["iso8583.mti"]
	if mti != "" {
		_ = isoMsg.Field(0, mti)
	}

	presentFields := make([]int, 0)
	if mti != "" {
		presentFields = append(presentFields, 0)
	}

	// 1. Prioritize Aliases (allow user to override raw fields via business aliases)
	for id, alias := range g.meta.Aliases {
		if id == 0 {
			continue // MTI handled above
		}

		val, ok := msg.Get(alias)
		if !ok {
			continue
		}

		// Binary payloads arrive as bytes (see decode) and must be set as
		// such: Sprintf would render them as "[82 83 ...]" and corrupt the
		// field on the wire. Same guard as the raw-field loop below.
		if raw, isBytes := toBytes(val); isBytes {
			if err := isoMsg.BinaryField(id, raw); err != nil {
				return mti, presentFields, fmt.Errorf("failed to set raw field %d (%s): %w", id, alias, err)
			}
			presentFields = append(presentFields, id)
			continue
		}
		strVal := fmt.Sprintf("%v", val)
		if err := setField(isoMsg, g.moovSpec, id, strVal); err != nil {
			return mti, presentFields, fmt.Errorf("failed to set field %d (%s): %w", id, alias, err)
		}
		presentFields = append(presentFields, id)
	}

	// 2. Fill gaps with raw fields (iso8583.field.N) if not already set by alias
	for i := 2; i <= 128; i++ {
		if isoMsg.Bitmap().IsSet(i) {
			continue // Already set via alias
		}
		key := fmt.Sprintf("iso8583.field.%d", i)
		val, ok := msg.Get(key)
		if !ok {
			continue
		}
		// Binary payloads arrive as bytes (see decode) and must be set as such,
		// otherwise the value is reinterpreted as text and the field is
		// corrupted. This is also what carries unknown TLV tags back out: they
		// live inside the composite's raw bytes.
		if raw, isBytes := toBytes(val); isBytes {
			if err := isoMsg.BinaryField(i, raw); err != nil {
				return mti, presentFields, fmt.Errorf("failed to set raw field %d: %w", i, err)
			}
			presentFields = append(presentFields, i)
			continue
		}
		strVal := fmt.Sprintf("%v", val)
		if err := setField(isoMsg, g.moovSpec, i, strVal); err != nil {
			return mti, presentFields, fmt.Errorf("failed to set raw field %d: %w", i, err)
		}
		presentFields = append(presentFields, i)
	}

	packed, err := isoMsg.Pack()
	if err != nil {
		return mti, presentFields, fmt.Errorf("pack failed: %w", err)
	}

	msg.RawPayload = packed
	return mti, presentFields, nil
}

// traceFields emits a TRACE-level log for every field present in the message.
func (g *Gear) traceFields(ctx context.Context, dir, mti string, msg *fluxmsg.FluxMsg) {
	var fields []string

	// Show fields that are set in the message data
	// We walk 0-128 to show them in order
	for i := 0; i <= 128; i++ {
		key := fmt.Sprintf("iso8583.field.%d", i)
		val, ok := msg.Get(key)
		if !ok {
			// Try alias if not found in raw
			alias, hasAlias := g.meta.Aliases[i]
			if hasAlias {
				val, ok = msg.Get(alias)
			}
		}

		if ok {
			display := fmt.Sprintf("%v", val)
			if g.meta.SecureIDs[i] {
				display = maskValue(display)
			}
			label := ""
			if alias, hasAlias := g.meta.Aliases[i]; hasAlias {
				label = fmt.Sprintf("(%s)", alias)
			}
			fields = append(fields, fmt.Sprintf("F%03d%s=%s", i, label, display))
		}
	}

	g.logger.Log(ctx, logger.LevelTrace, "Codec field dump",
		"direction", dir,
		"mti", mti,
		"spec_hash", g.meta.SpecHash,
		"spec_version", g.meta.SpecVersion,
		"field_count", len(fields),
		"fields", strings.Join(fields, " | "),
	)
}

// maskValue masks all but the first 6 and last 4 characters.
func maskValue(s string) string {
	if len(s) <= 10 {
		return strings.Repeat("*", len(s))
	}
	return s[:6] + strings.Repeat("*", len(s)-10) + s[len(s)-4:]
}

// Drain signals the gear to stop accepting new input.
func (g *Gear) Drain(ctx context.Context) error {
	return nil
}

// Stop acts as the cleanup hook.
func (g *Gear) Stop() error {
	g.logger.Info("Stopping ISO8583 Codec Gear")
	return nil
}

// isSpecURN reports whether a spec reference names a store artefact rather than
// a file. The store's vocabulary is `name:tag` or a bare content hash, and
// neither can be confused with a path: a path to a spec has a separator or an
// extension and no colon.
func isSpecURN(ref string) bool {
	if strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml") {
		return false
	}
	return strings.Contains(ref, ":") || isHex(ref)
}

func isHex(s string) bool {
	if len(s) < 32 {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f')) {
			return false
		}
	}
	return true
}

// loadConfiguredSpec compiles the spec a scenario named. A path is read
// directly: reaching into the gear context for a store the reference does not
// need would make a plain file spec depend on plumbing it never uses.
// It returns the document as well as the compiled form. Anything built from the
// spec's semantic half -- the validator, and the generator after it -- needs the
// document, and a spec resolved from the store has no path to read it back from.
func loadConfiguredSpec(ctx sdk.GearContext, ref string) (*iso8583.MessageSpec, *sdl.FieldMeta, []byte, error) {
	// A path is read without touching the gear context at all. Reaching into it
	// for a store the reference does not need would make a plain file spec
	// depend on plumbing it never uses -- which it briefly did, and every test
	// with a context that has no store crashed.
	if !isSpecURN(ref) {
		return readSpecFile(ref)
	}
	return resolveSpec(ctx.Context(), ctx.Manager(), ref)
}

// readSpecFile loads a spec from disk, returning the document alongside the
// compiled form.
func readSpecFile(ref string) (*iso8583.MessageSpec, *sdl.FieldMeta, []byte, error) {
	content, err := os.ReadFile(filepath.Clean(ref))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("failed to read spec file: %w", err)
	}
	moovSpec, meta, err := sdl.LoadSpecContent(content, filepath.Dir(ref))
	return moovSpec, meta, content, err
}

// resolveSpec turns a scenario's spec reference into a compiled spec. A URN is
// resolved through the content-addressed store, which is what makes a spec a
// deployed artefact rather than a file the Rack was assumed to already hold: two
// Racks given the same reference compile the same bytes, and the store says so.
//
// A path still works, because a spec being developed is a file on disk and
// iterating on it should not require an import.
func resolveSpec(ctx context.Context, mgr manager.Manager, ref string) (*iso8583.MessageSpec, *sdl.FieldMeta, []byte, error) {
	if !isSpecURN(ref) {
		return readSpecFile(ref)
	}
	if mgr == nil {
		return nil, nil, nil, fmt.Errorf("spec %q names a store artefact, but this gear has no store to resolve it against", ref)
	}
	content, err := mgr.Load(ctx, ref)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("resolve %q from the store: %w", ref, err)
	}
	moovSpec, meta, err := sdl.LoadSpecContent(content, "")
	return moovSpec, meta, content, err
}

// gearAttrsFor is the attribute set every measurement from this gear carries.
func gearAttrsFor(name, dir string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.String("gear_type", "iso8583.codec"),
		attribute.String("gear_name", name),
		attribute.String("direction", dir),
	}
}

// applyRules answers the message against the spec's semantic rules.
//
// Warnings are recorded and the message goes on; that is what makes a rule
// deployable to a live fleet before it is enforced on one. A rejection returns
// an error, so it takes the same path as a decode failure and honours on_error
// -- an operator who chose to drop bad messages does not get a different answer
// because this one was well formed and wrong rather than malformed.
func (g *Gear) applyRules(ctx context.Context, msg *fluxmsg.FluxMsg, mti, dir string, gearAttrs []attribute.KeyValue) error {
	violations := g.validator.Validate(subject{mti: mti, msg: msg, parts: g.positionalParts})
	if len(violations) == 0 {
		return nil
	}

	enforcing := g.validation == ValidationEnforce
	for _, v := range violations {
		severity := v.Severity
		if !enforcing {
			// In warn mode nothing rejects, and the record says so rather than
			// reporting a rejection that did not happen.
			severity = sdl.SeverityWarn
		}
		g.violations.Add(ctx, 1, metric.WithAttributes(append(gearAttrs,
			attribute.String("severity", severity),
			attribute.String("kind", v.Kind),
			attribute.String("mti", mti),
		)...))
		g.logger.Warn("Message breaks a spec rule",
			"flux_id", msg.FluxID.String(),
			"direction", dir,
			"mti", mti,
			"severity", severity,
			"kind", v.Kind,
			"rule", v.String(),
			"spec_id", g.meta.SpecID,
			"spec_version", g.meta.SpecVersion,
		)
	}

	// What was found travels with the message, so a downstream gear can route on
	// it and an operator reading a trace sees it without the logs.
	msg.Metadata["codec.violations"] = fmt.Sprint(len(violations))

	if enforcing && sdl.Rejects(violations) {
		return ruleRejection(fmt.Sprintf("message does not satisfy spec %s %s: %s",
			g.meta.SpecID, g.meta.SpecVersion, firstRejection(violations)))
	}
	return nil
}

// Values of error.reason on a message the codec rejects.
const (
	ReasonViolation = "violation"    // a rule of the spec, with validation: enforce
	ReasonFailed    = "codec_failed" // the message could not be decoded or encoded
)

const portError = "error"

// ruleRejection is the error of a message that a rule of the spec rejects, as
// opposed to one that could not be decoded or encoded.
type ruleRejection string

func (e ruleRejection) Error() string { return string(e) }

// firstRejection names one violation for the error. All of them are logged; an
// error string that carried a dozen would be unreadable where it surfaces.
func firstRejection(vs []sdl.Violation) string {
	for _, v := range vs {
		if v.Severity == sdl.SeverityReject {
			return v.String()
		}
	}
	return vs[0].String()
}

// setPositionalPartAliases stores each part of a positional field under the
// alias the spec gives it, so a mapping or a responder rule reads the part as
// it reads a part of a composite. A positional field that is not a Moov
// composite holds its parts only in its whole value, and the part's own key
// (iso8583.field.<id>.<part>) cannot sit under a key that already holds that
// value. A sensitive field keeps its parts inside the whole value only, so no
// new key carries a part of it.
func (g *Gear) setPositionalPartAliases(msg *fluxmsg.FluxMsg, id int, stored any) {
	aliases := g.meta.SubAliases[id]
	if len(aliases) == 0 || g.meta.SecureIDs[id] {
		return
	}
	whole, ok := stored.(string)
	if !ok {
		return
	}
	keys, parts, ok := g.positionalParts(id, whole)
	if !ok {
		return
	}
	for _, k := range keys {
		if alias, ok := aliases[k]; ok && alias != "" {
			_ = msg.Set(alias, parts[k])
		}
	}
}
