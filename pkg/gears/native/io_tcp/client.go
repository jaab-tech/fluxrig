// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io_tcp

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/sdk"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type Client struct {
	config *Config
	log    *slog.Logger
	emit   func(*fluxmsg.FluxMsg)
	idGen  sdk.IDGenerator

	connPtr  atomic.Pointer[Connection]
	done     chan struct{}
	stopOnce sync.Once

	// linkState, when set, observes the connection lifecycle: up when a
	// connection opens, down when it closes.
	linkState func(up bool, connID string)

	// Telemetry
	meter       metric.Meter
	msgsIn      metric.Int64Counter
	msgsOut     metric.Int64Counter
	bytesIn     metric.Int64Counter
	bytesOut    metric.Int64Counter
	connsActive metric.Int64UpDownCounter
	connsTotal  metric.Int64Counter
}

func NewClient(cfg *Config, log *slog.Logger, emit func(*fluxmsg.FluxMsg), idGen sdk.IDGenerator) *Client {
	meter := otel.GetMeterProvider().Meter("fluxrig/gears/io_tcp")

	msgsIn, _ := meter.Int64Counter("flux.gear.messages_in", metric.WithDescription("Total incoming TCP messages"))
	msgsOut, _ := meter.Int64Counter("flux.gear.messages_out", metric.WithDescription("Total outgoing TCP messages"))
	bytesIn, _ := meter.Int64Counter("flux.port.bytes_in", metric.WithDescription("Total incoming bytes"))
	bytesOut, _ := meter.Int64Counter("flux.port.bytes_out", metric.WithDescription("Total outgoing bytes"))
	connsActive, _ := meter.Int64UpDownCounter("flux.port.connections_active", metric.WithDescription("Current active TCP connections"))
	connsTotal, _ := meter.Int64Counter("flux.port.connections_total", metric.WithDescription("Total TCP connections accepted"))

	return &Client{
		config:      cfg,
		log:         log.With("impl", "io_tcp_client"),
		emit:        emit,
		idGen:       idGen,
		done:        make(chan struct{}),
		meter:       meter,
		msgsIn:      msgsIn,
		msgsOut:     msgsOut,
		bytesIn:     bytesIn,
		bytesOut:    bytesOut,
		connsActive: connsActive,
		connsTotal:  connsTotal,
	}
}

// OnLinkState registers an observer for the client's connection lifecycle.
// Call it before Start.
func (c *Client) OnLinkState(fn func(up bool, connID string)) { c.linkState = fn }

func (c *Client) Start(ctx context.Context) error {
	c.log.Info("starting client", "target", c.config.Connect)
	go c.runLoop()
	return nil
}

func (c *Client) runLoop() {
	// The process settles while this connection is down: a send that fails
	// meanwhile is a warning until logging.error_grace after it is up.
	defer logger.Drop(c.settleKey())
	for {
		if !isActive(c.done) {
			return
		}
		logger.Hold(c.settleKey())

		conn, err := net.Dial("tcp", c.config.Connect)
		if err != nil {
			c.log.Warn("dial failed", "error", err, "retry_in", c.config.ReconnectWait)
			select {
			case <-c.done:
				return
			case <-time.After(time.Duration(c.config.ReconnectWait)):
				continue
			}
		}

		c.handleConn(conn)

		// Wait before reconnecting to avoid spin loop if peer closes immediately
		select {
		case <-c.done:
			return
		case <-time.After(time.Duration(c.config.ReconnectWait)):
			continue
		}
	}
}

func (c *Client) handleConn(conn net.Conn) {
	// Generate persistent Connection Wrapper
	id := c.idGen.NextEntityID(idgen.EntitySession)
	connID := fmt.Sprintf("%x", id)
	connection := &Connection{id: connID, conn: conn}

	c.connPtr.Store(connection)
	logger.Release(c.settleKey())
	c.connsActive.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("gear_type", "io_tcp"),
		attribute.String("mode", "client"),
	))
	c.connsTotal.Add(context.Background(), 1, metric.WithAttributes(
		attribute.String("gear_type", "io_tcp"),
		attribute.String("mode", "client"),
	))

	if c.linkState != nil {
		c.linkState(true, connID)
	}

	defer func() {
		c.connPtr.Store(nil)
		c.connsActive.Add(context.Background(), -1, metric.WithAttributes(
			attribute.String("gear_type", "io_tcp"),
			attribute.String("mode", "client"),
		))
		_ = conn.Close()
		if c.linkState != nil {
			c.linkState(false, connID)
		}
	}()

	c.log.Info("connected", "target", c.config.Connect, "read_responses", c.config.ReadResponses)

	if !c.config.ReadResponses {
		c.watchForClose(conn)
		return
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 0, 64*1024), maxScanTokenSize)
	scanner.Split(MakeSplitter(c.config))
	idleTimeout := time.Duration(c.config.IdleTimeout)
	for {
		// Refreshed before every message, not just once: idle_timeout bounds
		// the gap between messages, not the life of the connection. It was
		// parsed and defaulted (60s) but never enforced anywhere before this.
		if idleTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
		}
		if !scanner.Scan() {
			break
		}
		data := scanner.Bytes()
		payload := make([]byte, len(data))
		copy(payload, data)

		msg := fluxmsg.New()
		msg.FluxID, _ = c.idGen.NextFluxID()
		msg.TSInit = time.Now().UnixNano()
		msg.RawPayload = payload

		host, port, _ := net.SplitHostPort(conn.RemoteAddr().String())
		msg.Metadata["peer.ip"] = host
		msg.Metadata["peer.port"] = port
		msg.Metadata["conn.id"] = connection.id
		msg.Metadata["flux.source"] = "io_tcp_client"

		c.msgsIn.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("gear_type", "io_tcp"),
			attribute.String("mode", "client"),
		))
		c.bytesIn.Add(context.Background(), int64(len(payload)), metric.WithAttributes(
			attribute.String("gear_type", "io_tcp"),
			attribute.String("mode", "client"),
		))

		// TRACE Logging
		if c.log.Enabled(context.Background(), logger.LevelTrace) {
			c.log.Log(context.Background(), logger.LevelTrace, "received message",
				"flux_id", msg.FluxID.String(),
				"target", c.config.Connect,
				"size", len(payload),
				"payload", logger.MaskPANString(string(payload)),
				"hex", fmt.Sprintf("%x", logger.MaskPAN(payload)),
			)
		} else if c.log.Enabled(context.Background(), slog.LevelDebug) {
			c.log.Debug("received message",
				"target", c.config.Connect,
				"size", len(payload),
			)
		}

		c.emit(msg)
	}

	if err := scanner.Err(); err != nil {
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			c.log.Warn("connection idle past idle_timeout, closing", "timeout", idleTimeout, "target", c.config.Connect)
		} else {
			c.log.Warn("connection lost", "error", err)
		}
	} else {
		c.log.Info("connection closed by peer")
	}
}

// watchForClose blocks until conn dies or the gear stops. ReadResponses is
// false for this connection, so nothing it sends back is a protocol this gear
// parses into messages, but the connection dying must still be noticed: a
// bare <-c.done here (the previous behavior) never detects a peer that closes
// or resets the connection, so runLoop's dial/backoff reconnect logic never
// runs again, and Process keeps writing to a socket nobody is reading from,
// silently, until the gear is stopped.
func (c *Client) watchForClose(conn net.Conn) {
	closed := make(chan struct{})
	go func() {
		defer close(closed)
		buf := make([]byte, 1)
		for {
			if _, err := conn.Read(buf); err != nil {
				return
			}
			// Discarded: not a response this gear reads for protocol purposes.
		}
	}()
	select {
	case <-c.done:
		// handleConn's own defer closes conn, which unblocks the read above.
	case <-closed:
		c.log.Warn("connection closed while not reading responses", "target", c.config.Connect)
	}
}

func (c *Client) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	conn := c.connPtr.Load()
	if conn == nil {
		return nil, fmt.Errorf("client not connected")
	}

	if len(msg.RawPayload) > 0 {
		// TRACE Logging
		if c.log.Enabled(ctx, logger.LevelTrace) {
			pathStr := "["
			for i, h := range msg.Path {
				if h != nil {
					if i > 0 {
						pathStr += ", "
					}
					pathStr += fmt.Sprintf("{g:0x%x p:0x%x t:%d}", h.GearID, h.PortID, h.TSNano)
				}
			}
			pathStr += "]"

			c.log.Log(ctx, logger.LevelTrace, "sending message",
				"flux_id", msg.FluxID.String(),
				"target", c.config.Connect,
				"size", len(msg.RawPayload),
				"payload_str", logger.MaskPANString(string(msg.RawPayload)),
				"flux_path", pathStr,
			)
		} else if c.log.Enabled(ctx, slog.LevelDebug) {
			c.log.Debug("sending message",
				"target", c.config.Connect,
				"size", len(msg.RawPayload),
			)
		}

		outbound, err := frameOutbound(c.config.Framing, msg.RawPayload)
		if err != nil {
			return nil, err
		}

		if _, err := conn.conn.Write(outbound); err != nil {
			return nil, fmt.Errorf("write error: %w", err)
		}

		c.msgsOut.Add(ctx, 1, metric.WithAttributes(
			attribute.String("gear_type", "io_tcp"),
			attribute.String("mode", "client"),
		))
		c.bytesOut.Add(ctx, int64(len(outbound)), metric.WithAttributes(
			attribute.String("gear_type", "io_tcp"),
			attribute.String("mode", "client"),
		))

		if c.config.DelimiterAppend && c.config.Framing == FramingDelimiter {
			_, _ = conn.conn.Write([]byte(c.config.Delimiter))
		}
	}

	return nil, nil
}

// Drain has nothing to stop accepting: a client dials out and does not hold a
// listener. It returns immediately so a shutdown is not delayed waiting for
// something that will never happen.
func (c *Client) Drain(_ context.Context) error {
	return nil
}

// Stop closes the connection. It is safe to call more than once, and on a
// client that never dialled.
func (c *Client) Stop() error {
	c.stopOnce.Do(func() {
		close(c.done)
		conn := c.connPtr.Load()
		if conn != nil {
			_ = conn.conn.Close()
		}
	})
	return nil
}

// settleKey names the hold of this client on the settling of the process.
func (c *Client) settleKey() string { return fmt.Sprintf("tcp client %s %p", c.config.Connect, c) }
