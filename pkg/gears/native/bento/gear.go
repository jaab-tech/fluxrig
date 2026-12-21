// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bento

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"

	_ "github.com/warpstreamlabs/bento/public/components/io"   // File/Std I/O
	_ "github.com/warpstreamlabs/bento/public/components/pure" // Standard plugins
	"github.com/warpstreamlabs/bento/public/service"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// Gear implements the NativeGear interface for Bento.
type Gear struct {
	// ... type definitions same ...

	logger *slog.Logger
	params map[string]any

	// Runtime
	stream   *service.Stream
	env      *service.Environment
	inChan   chan inbound
	stopped  chan struct{} // closed by Stop
	stopOnce sync.Once
	emitFn   func(*fluxmsg.FluxMsg)
	emitter  sdk.PortEmitter // named-port output
	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup

	// Config
	config Config

	// Config - Dynamic Plugin Names
	inputType  string
	outputType string

	// Durable events this gear reads (ports.events), with the context they need.
	eventType    string
	eventSources []eventSource
	gearCtx      sdk.GearContext
}

// inbound is a message on its way into the stream. settle, when set, is the
// bus acknowledgement that Process deferred: the input's ack calls it once
// the stream has finished the message.
type inbound struct {
	msg    *fluxmsg.FluxMsg
	settle func(error)
}

// errStopped is returned by Process after Stop. The bus delivers the message
// again, to the gear of the next scenario.
var errStopped = errors.New("bento gear stopped")

// New creates a new instance of the Bento gear.
func New() *Gear {
	return &Gear{
		inChan:  make(chan inbound, 100),
		stopped: make(chan struct{}),
	}
}

// Init loads configuration and prepares the gear.
func (g *Gear) Init(ctx sdk.GearContext) error {
	g.logger = ctx.Logger().With("type", "bento")
	g.params = ctx.Config()
	g.emitter = ctx.Emitter()
	g.gearCtx = ctx

	// Use the Gear Name to uniquify the plugins in the Global Scope
	// Use the Gear Name to uniquify the plugins in the Global Scope
	safeName := strings.ReplaceAll(ctx.GearName(), "-", "_")
	safeName = strings.ToLower(safeName) // Ensure lowercase
	g.inputType = fmt.Sprintf("flux_in_%s", safeName)
	g.outputType = fmt.Sprintf("flux_out_%s", safeName)
	g.eventType = fmt.Sprintf("flux_evt_%s", safeName)

	// 1. Parse Config
	var cfg Config
	// ...
	if b, ok := g.params["bento"].(map[string]any); ok {
		cfg.Bento = b
	} else {
		return fmt.Errorf("missing 'bento' configuration block")
	}
	if lvl, ok := g.params["log_level"].(string); ok {
		cfg.LogLevel = lvl
	}
	inputs := []string{}
	outputs := []string{}
	if p, ok := g.params["ports"].(map[string]any); ok {
		if ins, ok := p["inputs"].([]any); ok {
			for _, i := range ins {
				inputs = append(inputs, i.(string))
			}
		}
		if outs, ok := p["outputs"].([]any); ok {
			for _, o := range outs {
				outputs = append(outputs, o.(string))
			}
		}
		if evs, ok := p["events"].([]any); ok {
			sources, errEvents := parseEventSources(ctx, evs)
			if errEvents != nil {
				return fmt.Errorf("bento gear %q: ports.events: %w", ctx.GearName(), errEvents)
			}
			g.eventSources = sources
		}
	}
	g.config = cfg

	// 2. Use Global Environment to access standard plugins
	g.env = service.GlobalEnvironment()

	// 3. Register Unique Plugins
	specIn := service.NewConfigSpec().
		Summary("Reads messages from fluxrig internal bus.").
		Field(service.NewStringField("name").Default("default"))

	err := g.env.RegisterInput(g.inputType, specIn,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Input, error) {
			return &fluxInput{g: g}, nil
		})
	if err != nil {
		// If double registered (restart?), warn but might fail.
		// Unique names per instance should avoid this unless same name reused.
		// Assuming GearName is unique per Rack execution.
		return err
	}

	specOut := service.NewConfigSpec().
		Summary("Writes messages to fluxrig internal bus.").
		Field(service.NewStringField("name").Default("out"))

	err = g.env.RegisterOutput(g.outputType, specOut,
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.Output, int, error) {
			name, _ := conf.FieldString("name")
			if name == "" {
				name = "out"
			}
			return &fluxOutput{g: g, port: name}, 1, nil
		})
	if err != nil {
		return err
	}

	if len(g.eventSources) > 0 {
		if errEvents := g.registerEventInput(); errEvents != nil {
			return errEvents
		}
	}

	// 4. Auto-Wiring Injection with DYNAMIC names
	if len(g.eventSources) > 0 {
		if _, hasInput := cfg.Bento["input"]; hasInput {
			return fmt.Errorf("bento gear %q has ports.events and its own 'input': the gear injects the input of ports.events, so remove one of them", ctx.GearName())
		}
		cfg.Bento["input"] = g.eventInputConfig(inputs)
	} else if len(inputs) > 0 {
		if _, hasInput := cfg.Bento["input"]; !hasInput {
			cfg.Bento["input"] = map[string]any{
				g.inputType: map[string]any{"name": inputs[0]},
			}
		}
	}
	if len(outputs) > 0 {
		if _, hasOutput := cfg.Bento["output"]; !hasOutput {
			// A single declared output is auto-wired to the default sink. With
			// more than one, routing is the user's decision and cannot be
			// inferred, so require an explicit output rather than silently
			// picking outputs[0]. Each case targets `g.outputType`
			// with a `name` matching a declared port.
			if len(outputs) == 1 {
				cfg.Bento["output"] = map[string]any{
					g.outputType: map[string]any{"name": outputs[0]},
				}
			} else {
				return fmt.Errorf("bento gear %q declares %d output ports %v but has no explicit 'output' block: multi-output routing cannot be auto-wired; configure a bento output (e.g. 'switch' to route, or 'broker' to fan out) whose cases target %q with the desired port name",
					ctx.GearName(), len(outputs), outputs, g.outputType)
			}
		}
	}

	// 4b. Register Metrics Bridge
	if errMetrics := RegisterMetrics(g.env); errMetrics != nil {
		g.logger.Warn("Failed to register fluxrig metrics in bento", "error", errMetrics)
		// Non-fatal?
	}

	// A buffer decouples the input from the output: the input is acknowledged
	// as soon as the message is buffered, before the pipeline has produced
	// anything. So no buffer is injected when the config has an input, the
	// flux input injected above included:
	//
	//   - The flux input acknowledges a message from the bus when the output
	//     writes it (Process defers the bus acknowledgement). A buffer would
	//     acknowledge it on entry, and a stop would lose what it holds.
	//   - A synchronous responder answers the moment the message is
	//     acknowledged, so a buffer makes it answer before there is a body:
	//     the caller gets 200 with an empty response, and nothing reports an
	//     error.
	//
	// Bento's own default is no buffer. A buffer in the config is kept: its
	// delivery semantics belong to whoever wrote it.
	_, hasInput := cfg.Bento["input"]
	if _, hasBuffer := cfg.Bento["buffer"]; !hasBuffer && !hasInput {
		cfg.Bento["buffer"] = map[string]any{
			"memory": map[string]any{},
		}
	}

	// 5. Strict Validation
	yamlBytes, err := MapToYaml(cfg.Bento)
	if err != nil {
		return fmt.Errorf("failed to marshal bento config: %w", err)
	}

	builder := g.env.NewStreamBuilder() // Parse YAML
	builder.SetLogger(g.logger)
	if errYAML := builder.SetYAML(string(yamlBytes)); errYAML != nil {
		return fmt.Errorf("failed to parse bento yaml: %w", errYAML)
	}

	return nil
}

func (g *Gear) Start(ctx context.Context, emit func(*fluxmsg.FluxMsg)) error {
	g.ctx, g.cancel = context.WithCancel(ctx)
	g.emitFn = emit

	builder := g.env.NewStreamBuilder()
	builder.SetLogger(g.logger)
	yamlBytes, err := MapToYaml(g.config.Bento)
	if err != nil {
		return fmt.Errorf("failed to marshal bento config in start: %w", err)
	}
	if errYAML := builder.SetYAML(string(yamlBytes)); errYAML != nil {
		return fmt.Errorf("bento config invalid in start: %w", errYAML)
	}

	g.stream, err = builder.Build()
	if err != nil {
		return fmt.Errorf("failed to build bento stream: %w", err)
	}

	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		g.logger.Info("Bento Stream Started", "input", g.inputType, "output", g.outputType)
		if err := g.stream.Run(g.ctx); err != nil && err != context.Canceled {
			g.logger.Error("bento stream exited with error", "error", err)
		} else {
			g.logger.Info("Bento Stream Stopped gracefully")
		}
	}()

	return nil
}

// Process hands msg to the stream, whose output emits the results later:
// Process itself returns nothing. On a wire with acknowledgement Process
// defers it (sdk.DeferAck), so the bus acknowledges msg when the stream has
// finished it: written by the output, or dropped by the pipeline. A stop or a
// crash before that leaves msg unacknowledged, and the bus delivers it again.
// On a wire in memory there is nothing to defer, and msg is accepted when it
// enters the queue.
func (g *Gear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	in := inbound{msg: msg}
	if settle, ok := sdk.DeferAck(ctx); ok {
		in.settle = settle
	}
	select {
	case <-g.stopped:
		return nil, errStopped
	default:
	}
	select {
	case g.inChan <- in:
		return nil, nil
	case <-g.stopped:
		return nil, errStopped
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Stop ends the stream. A message still queued or inside the stream is not
// acknowledged, so the bus delivers it again.
func (g *Gear) Stop() error {
	g.stopOnce.Do(func() { close(g.stopped) })
	if g.cancel != nil {
		g.cancel()
	}
	if g.stream != nil {
		_ = g.stream.Stop(g.ctx)
	}
	g.wg.Wait()
	return nil
}

// Drain signals the gear to stop accepting new input.
func (g *Gear) Drain(ctx context.Context) error {
	// Bento is primarily a load generator (source) or sink.
	// In source mode, we should stop generating.
	// In sink mode, we could continue to accept until drain timeout?
	// For now, we reuse Stop logic or simply wait.
	// Given Bento's design, stopping the engine is the safest way to ensure no more traffic.
	// However, Stop() is immediate. Drain implies "finish in-flight".
	// Since Bento manages its own lifecycle, we will just wait for context or log.
	// A no-op wrapper has nothing in flight of its own: the Bento stream owns
	// its lifecycle and is torn down in Stop. Waiting out the deadline here
	// delayed every shutdown and reported it as a failed drain.
	g.logger.Info("Draining Bento Gear (no-op wrapper)")
	return nil
}

// --- Plugins ---

type fluxInput struct {
	g *Gear
}

func (i *fluxInput) Connect(ctx context.Context) error { return nil }
func (i *fluxInput) Read(ctx context.Context) (*service.Message, service.AckFunc, error) {
	select {
	case in := <-i.g.inChan:
		msg := in.msg
		bMsg := ToBentoMessage(msg)
		// The payload is logged only at TRACE, with card numbers masked.
		if i.g.logger.Enabled(ctx, logger.LevelTrace) {
			i.g.logger.Log(ctx, logger.LevelTrace, "Bento Input Read", "id", msg.FluxID, "payload", logger.MaskPANString(string(msg.RawPayload)))
		} else {
			i.g.logger.Debug("Bento Input Read", "id", msg.FluxID, "size", len(msg.RawPayload))
		}
		return bMsg, func(_ context.Context, err error) error {
			if in.settle != nil {
				in.settle(err)
			}
			return nil
		}, nil
	case <-i.g.stopped:
		return nil, nil, service.ErrEndOfInput
	case <-ctx.Done():
		return nil, nil, service.ErrEndOfInput
	}
}
func (i *fluxInput) Close(ctx context.Context) error { return nil }

type fluxOutput struct {
	g    *Gear
	port string // the fluxrig output port this sink emits to (e.g. "out", "out.high")
}

func (o *fluxOutput) Connect(ctx context.Context) error { return nil }
func (o *fluxOutput) Write(ctx context.Context, msg *service.Message) error {
	fm, err := FromBentoMessage(msg)
	if err != nil {
		return err
	}

	port := o.port
	if port == "" {
		port = "out"
	}
	// The default "out" port uses the Start emit callback, which in the runtime
	// is exactly Emit("out"), so single-output gears behave identically. Named
	// ports require the PortEmitter. A gear that reads events takes it for "out"
	// too: the callback reports no error, and a failed emission must not ack an
	// event.
	switch {
	case port == "out" && o.g.emitFn != nil && (len(o.g.eventSources) == 0 || o.g.emitter == nil):
		o.g.emitFn(fm)
	case o.g.emitter != nil:
		if e := o.g.emitter.Emit(port, fm); e != nil {
			return e
		}
	case o.g.emitFn != nil:
		o.g.emitFn(fm)
	}
	o.g.logger.Debug("Bento Output Emitted", "id", fm.FluxID, "port", port)
	return nil
}
func (o *fluxOutput) Close(ctx context.Context) error { return nil }
