// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/events"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// Gear implements sdk.NativeGear for ISO8583 I/O with length-prefixed framing.
type Gear struct {
	config *Config
	log    *slog.Logger
	ctx    sdk.GearContext

	// Mode implementations
	server *Server
	client *Client

	// events publishes the connection events, when publish_events is on.
	events *events.Publisher
}

// Ensure interface compliance
var _ sdk.NativeGear = (*Gear)(nil)

// Init loads configuration and prepares the gear.
func (g *Gear) Init(ctx sdk.GearContext) error {
	g.ctx = ctx
	g.log = ctx.Logger()

	cfg, err := ParseConfig(ctx.Config())
	if err != nil {
		return fmt.Errorf("iso8583: invalid config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("iso8583: validation failed: %w", err)
	}
	g.config = cfg

	g.log.Info("initialized",
		"mode", cfg.Mode,
		"variant", cfg.Variant,
		"bind", cfg.Bind,
		"connect", cfg.Connect,
		"frame_length_size", cfg.FrameLengthSize,
		"frame_length_endian", cfg.FrameLengthEndian,
		"frame_length_encoding", cfg.FrameLengthEncoding,
		"protocol_header_size", cfg.ProtocolHeaderSize,
		"encoding", cfg.Encoding,
		"tpdu", cfg.TPDUEnabled,
		"heuristic", cfg.HeuristicValidation,
	)
	return nil
}

// Start begins the active lifecycle (Listener/Dialer).
func (g *Gear) Start(ctx context.Context, emit func(*fluxmsg.FluxMsg)) error {
	g.log.Info("starting gear")

	connEvent := g.connEventSink()

	switch g.config.Mode {
	case ModeServer:
		g.server = NewServer(g.config, g.log, emit, g.ctx.IDGen())
		g.server.OnConnEvent(connEvent)
		if err := g.server.Start(ctx); err != nil {
			return err
		}
	case ModeClient:
		g.client = NewClient(g.config, g.log, emit, g.ctx.IDGen())
		g.client.OnConnEvent(connEvent)
		// Publish link-state transitions on the control plane so routing gears
		// bound to this uplink can sense its availability. A client owns
		// exactly one connection, so gear-level state IS connection state.
		// Subject: flux.ctrl.link.<gearName>, commands conn.up / conn.down.
		if cp, ok := g.ctx.ControlPlane().(ctrl.ControlPlane); ok && cp != nil {
			gearName := g.ctx.GearName()
			target := "link." + gearName
			g.client.OnLinkState(func(up bool, connID string) {
				cmd := ctrl.Command{
					Cmd: "conn.down",
					Args: map[string]string{
						"conn_id":  connID,
						"gear":     gearName,
						"endpoint": g.config.Connect,
					},
					Src: gearName,
				}
				if up {
					cmd.Cmd = "conn.up"
				}
				if err := cp.Publish(target, cmd); err != nil {
					g.log.Warn("link-state publish failed", "cmd", cmd.Cmd, "error", err)
				}
			})
		}
		if err := g.client.Start(ctx); err != nil {
			return err
		}
	}

	// --- Control Plane Integration ---
	if cp, ok := g.ctx.ControlPlane().(ctrl.ControlPlane); ok {
		cmdChan, err := cp.Subscribe(g.ctx.GearName())
		if err != nil {
			g.log.Error("failed to subscribe to control plane", "error", err)
		} else {
			go g.handleControlPlane(cmdChan)
		}
	}

	return nil
}

// connEventSink starts the event publisher and returns the observer that feeds
// it, or nil when this gear publishes no events. A context that is not on a Rack
// has nowhere to publish them.
func (g *Gear) connEventSink() connEventFunc {
	if !g.config.PublishEvents {
		return nil
	}
	provider, ok := g.ctx.(sdk.EventProvider)
	if !ok {
		return nil
	}
	g.events = events.NewPublisher(provider, g.ctx.GearName(), g.config.EventQueueSize, g.log)
	return func(event, connID string, remote net.Addr, reason string) {
		host, port, err := net.SplitHostPort(remote.String())
		if err != nil {
			host = remote.String()
		}
		g.events.Publish(events.ConnEvent{Event: event, ConnID: connID, PeerIP: host, PeerPort: port, Reason: reason})
	}
}

// stopEvents sends the events that are queued, bounded by stop_timeout. The
// handlers have finished, so the closed events are in the queue.
func (g *Gear) stopEvents() error {
	if g.events == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(g.config.StopTimeout))
	defer cancel()
	return g.events.Close(ctx)
}

func (g *Gear) handleControlPlane(cmds <-chan ctrl.Command) {
	for cmd := range cmds {
		switch cmd.Cmd {
		case "conn.close":
			connID := cmd.Args["conn_id"]
			g.log.Warn("Kill Switch triggered via Control Plane", "conn_id", connID, "src", cmd.Src)
			var err error
			if g.server != nil {
				err = g.server.Disconnect(connID)
			} else if g.client != nil {
				err = g.client.Disconnect(connID)
			}
			if err != nil {
				g.log.Error("Disconnect failed", "conn_id", connID, "error", err)
			}
		default:
			g.log.Debug("received unknown control command", "cmd", cmd.Cmd)
		}
	}
}

// Process handles egress messages (writing to TCP).
func (g *Gear) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	if g.server != nil {
		return g.server.Process(ctx, msg)
	}
	if g.client != nil {
		return g.client.Process(ctx, msg)
	}
	return nil, nil
}

// Stop closes resources.
func (g *Gear) Stop() error {
	g.log.Info("stopping gear")
	var err error
	if g.server != nil {
		if e := g.server.Stop(); e != nil {
			err = e
		}
	}
	if g.client != nil {
		if e := g.client.Stop(); e != nil {
			err = e
		}
	}
	if e := g.stopEvents(); e != nil {
		err = e
	}
	return err
}

// Drain signals the gear to stop accepting new input but complete pending work.
func (g *Gear) Drain(ctx context.Context) error {
	g.log.Info("draining gear")
	var err error
	if g.server != nil {
		if e := g.server.Drain(ctx); e != nil {
			err = e
		}
	}
	if g.client != nil {
		if e := g.client.Drain(ctx); e != nil {
			err = e
		}
	}
	return err
}
