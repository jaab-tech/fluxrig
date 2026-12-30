// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/jaab-tech/fluxrig/pkg/events"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/idgen"
	"github.com/jaab-tech/fluxrig/pkg/logger"
	"github.com/jaab-tech/fluxrig/pkg/sdk"
)

// Server handles inbound ISO8583 connections with length-prefixed framing.
type Server struct {
	config   *Config
	log      *slog.Logger
	emit     func(*fluxmsg.FluxMsg)
	idGen    sdk.IDGenerator
	listener net.Listener
	conns    sync.Map // map[string]*Connection
	done     chan struct{}

	// connEvent, when set, observes each connection that opens and closes.
	connEvent connEventFunc

	// Metrics
	meter       metric.Meter
	msgsIn      metric.Int64Counter
	msgsOut     metric.Int64Counter
	bytesIn     metric.Int64Counter
	bytesOut    metric.Int64Counter
	latency     metric.Float64Histogram
	connsActive metric.Int64UpDownCounter
	connsTotal  metric.Int64Counter

	activeConns atomic.Int64
	// readers counts the connections whose handler still reads. A handler leaves
	// the count when its connection stops reading for a drain, or when it exits.
	// Drain waits for this count, not for activeConns: a drained connection stays
	// open for replies until Stop.
	readers  atomic.Int64
	draining atomic.Bool
	stopOnce sync.Once
	// acceptDone is closed when the accept loop has returned.
	acceptDone chan struct{}
}

// Connection represents an active ISO8583 connection.
type Connection struct {
	id    string
	conn  net.Conn
	since time.Time // when the server accepted it
	// byCommand records that a conn.close command closed the socket. The read
	// that follows only fails, so the handler could not tell otherwise.
	byCommand atomic.Bool
}

// connEventFunc observes a connection lifecycle: events.Opened, or events.Closed
// with a reason.
type connEventFunc func(event, connID string, remote net.Addr, reason string)

// closeReason names why a read ended a connection. done is closed when the gear
// stops, and that is why a read fails on a socket that Stop closed.
func closeReason(err error, done chan struct{}) string {
	var netErr net.Error
	switch {
	case !isActive(done):
		return events.ReasonStopped
	case errors.Is(err, io.EOF):
		return events.ReasonPeerClosed
	case errors.As(err, &netErr) && netErr.Timeout():
		return events.ReasonIdleTimeout
	default:
		return events.ReasonReadError
	}
}

// NewServer creates a new ISO8583 server.
func NewServer(cfg *Config, log *slog.Logger, emit func(*fluxmsg.FluxMsg), idGen sdk.IDGenerator) *Server {
	cfg.ApplyDefaults()

	meter := otel.GetMeterProvider().Meter("fluxrig/gears/iso8583")

	// Initialize Metrics
	msgsIn, _ := meter.Int64Counter("flux.gear.messages_in", metric.WithDescription("Total incoming ISO8583 messages"))
	msgsOut, _ := meter.Int64Counter("flux.gear.messages_out", metric.WithDescription("Total outgoing ISO8583 messages"))
	bytesIn, _ := meter.Int64Counter("flux.port.bytes_in", metric.WithDescription("Total incoming bytes"))
	bytesOut, _ := meter.Int64Counter("flux.port.bytes_out", metric.WithDescription("Total outgoing bytes"))
	latency, _ := meter.Float64Histogram("flux.gear.processing_time_ms", metric.WithDescription("Internal processing latency"), metric.WithUnit("ms"))
	connsActive, _ := meter.Int64UpDownCounter("flux.port.connections_active", metric.WithDescription("Current active TCP connections"))
	connsTotal, _ := meter.Int64Counter("flux.port.connections_total", metric.WithDescription("Total TCP connections accepted"))

	return &Server{
		config:      cfg,
		log:         log.With("impl", "iso8583_server"),
		emit:        emit,
		idGen:       idGen,
		done:        make(chan struct{}),
		acceptDone:  make(chan struct{}),
		meter:       meter,
		msgsIn:      msgsIn,
		msgsOut:     msgsOut,
		bytesIn:     bytesIn,
		bytesOut:    bytesOut,
		latency:     latency,
		connsActive: connsActive,
		connsTotal:  connsTotal,
	}
}

// OnConnEvent registers an observer for each connection that opens and closes.
// Must be called before Start.
func (s *Server) OnConnEvent(fn connEventFunc) { s.connEvent = fn }

func (s *Server) notifyConn(event string, c *Connection, reason string) {
	if s.connEvent != nil {
		s.connEvent(event, c.id, c.conn.RemoteAddr(), reason)
	}
}

// replacementConnection returns the connection that on_missing_connection picks
// for a reply whose own connection is gone, or nil. It is the newest active
// connection that the policy accepts: from the same remote IP as the request
// (peer.ip, which the server stamped on it), or any connection of this server.
// The remote port is never compared: it changes when a peer reconnects.
func (s *Server) replacementConnection(lostID, peerIP string) *Connection {
	policy := s.config.OnMissingConnection
	if policy != OnMissingConnectionSameIP && policy != OnMissingConnectionListener {
		return nil
	}
	if policy == OnMissingConnectionSameIP && peerIP == "" {
		return nil
	}
	var newest *Connection
	s.conns.Range(func(_, v any) bool {
		c := v.(*Connection)
		if c.id == lostID {
			return true
		}
		if policy == OnMissingConnectionSameIP {
			host, _, err := net.SplitHostPort(c.conn.RemoteAddr().String())
			if err != nil || host != peerIP {
				return true
			}
		}
		if newest == nil || c.since.After(newest.since) {
			newest = c
		}
		return true
	})
	return newest
}

// Start begins listening for connections.
func (s *Server) Start(ctx context.Context) error {
	lc := net.ListenConfig{
		Control: func(_, _ string, c syscall.RawConn) error {
			var opErr error
			if err := c.Control(func(fd uintptr) {
				opErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
			}); err != nil {
				return err
			}
			return opErr
		},
	}
	var l net.Listener
	var err error
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		l, err = lc.Listen(ctx, "tcp", s.config.Bind)
		if err == nil {
			break
		}
		if i < maxRetries-1 {
			s.log.Warn("failed to bind, retrying...", "addr", s.config.Bind, "error", err, "attempt", i+1)
			time.Sleep(250 * time.Millisecond)
		}
	}

	if err != nil {
		return fmt.Errorf("failed to bind %s after %d attempts: %w", s.config.Bind, maxRetries, err)
	}
	if s.config.TLS.Enabled {
		conf, terr := s.config.TLS.buildServer()
		if terr != nil {
			_ = l.Close()
			return fmt.Errorf("iso8583 server: %w", terr)
		}
		l = tls.NewListener(l, conf)
	}
	s.listener = l
	s.log.Info("listening", "addr", s.config.Bind, "bound", l.Addr().String(), "tls", s.config.TLS.Enabled)

	go s.acceptLoop(ctx)
	s.log.Info("starting tcp server", "addr", s.config.Bind, "max_conns", s.config.MaxConnections)
	return nil
}

func (s *Server) acceptLoop(ctx context.Context) {
	defer close(s.acceptDone)
	defer func() { _ = s.listener.Close() }()
	backoff := 5 * time.Millisecond

	for {
		select {
		case <-s.done:
			return
		default:
		}

		conn, err := s.listener.Accept()
		if err != nil {
			// Drain and Stop close the listener on purpose, and nothing will
			// come from it again.
			if errors.Is(err, net.ErrClosed) {
				return
			}
			if isActive(s.done) {
				s.log.Error("accept error", "error", err)
				time.Sleep(backoff)
				if backoff < 1*time.Second {
					backoff *= 2
				}
			}
			continue
		}
		backoff = 5 * time.Millisecond

		// Check limits
		if s.config.MaxConnections > 0 {
			current := s.activeConns.Load()
			if current >= int64(s.config.MaxConnections) {
				s.log.Warn("max connections reached, rejecting", "limit", s.config.MaxConnections, "active", current, "remote", conn.RemoteAddr())
				_ = conn.Close()
				continue
			}
		}

		s.activeConns.Add(1)
		s.readers.Add(1)
		go s.handleConn(ctx, conn)
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer s.activeConns.Add(-1)
	reading := true
	stopReading := func() {
		if reading {
			reading = false
			s.readers.Add(-1)
		}
	}
	defer stopReading()

	id := s.idGen.NextEntityID(idgen.EntitySession)
	connID := fmt.Sprintf("0x%x", id)

	s.connsTotal.Add(ctx, 1)
	s.connsActive.Add(ctx, 1)

	if err := s.config.applyKeepAlive(conn); err != nil {
		s.log.Warn("failed to set TCP keep-alive", "conn_id", connID, "error", err)
	}
	c := &Connection{id: connID, conn: conn, since: time.Now()}
	s.conns.Store(connID, c)
	reason := events.ReasonStopped
	defer func() {
		s.connsActive.Add(ctx, -1)
		s.conns.Delete(connID)
		_ = conn.Close()
		if c.byCommand.Load() {
			reason = events.ReasonClosedByCommand
		}
		s.notifyConn(events.Closed, c, reason)
	}()

	s.log.Info("connection accepted", "conn_id", connID, "remote", conn.RemoteAddr())
	s.notifyConn(events.Opened, c, "")

	for {
		if !isActive(s.done) {
			return
		}

		// A drain that began while this handler was busy (inside emit, say) set
		// a past read deadline that the next line would replace. Stop reading
		// here, so the handler does not sit out a whole idle timeout.
		if s.isDraining() {
			s.log.Info("Draining connection (Read Stopped, Write Open)", "conn_id", connID)
			stopReading()
			<-s.done
			return
		}

		// Idle wait for the next request's first bytes. A persistent terminal
		// may sit quiet between transactions, so this is IdleTimeout, not the
		// (shorter) in-progress ReadTimeout that readFrame applies to the body.
		if err := setReadDeadline(conn, time.Duration(s.config.IdleTimeout)); err != nil {
			s.log.Warn("failed to set read deadline", "error", err)
			reason = closeReason(err, s.done)
			return
		}

		// Read length-prefixed frame
		payload, err := s.readFrame(conn)
		if err != nil {
			// Check if we are draining (forced read error)
			if s.isDraining() {
				s.log.Info("Draining connection (Read Stopped, Write Open)", "conn_id", connID)
				stopReading()
				// Keep the socket open for replies until Stop.
				<-s.done
				return
			}

			if err == io.EOF {
				s.log.Info("connection closed by peer", "conn_id", connID, "remote", conn.RemoteAddr().String())
			} else {
				s.log.Warn("read error", "conn_id", connID, "remote", conn.RemoteAddr().String(), "error", err)
			}
			reason = closeReason(err, s.done)
			return
		}

		// Extract Routing Header & Strip for internal use
		headerMeta := ExtractHeader(payload, s.config)
		offset := GetHeaderOffset(payload, s.config)
		innerPayload := payload[offset:]

		// Build FluxMsg
		msg := fluxmsg.New()
		msg.FluxID, _ = s.idGen.NextFluxID()
		msg.TSInit = time.Now().UnixNano()
		msg.RawPayload = innerPayload

		// Preserve Raw Header if requested (Stateless Loopback)
		if s.config.PreserveHeaders && offset > 0 {
			msg.SetMetadataBytes("iso8583.raw_header", payload[:offset])
		}

		for k, v := range headerMeta {
			msg.Metadata[k] = v
		}

		// Heuristic validation and telemetry (using raw payload for inspection logic)
		frameInfo := s.inspect(ctx, payload, connID, headerMeta)

		// Fail Fast: Disconnect on invalid frames to preserve synchronization integrity
		if !frameInfo.Valid {
			s.log.Warn("Disconnecting due to invalid frame (Fail Fast)",
				"conn_id", connID,
				"remote", conn.RemoteAddr().String(),
				"len", len(payload),
			)
			reason = events.ReasonInvalidFrame
			return
		}

		host, port, _ := net.SplitHostPort(conn.RemoteAddr().String())
		msg.Metadata["peer.ip"] = host
		msg.Metadata["peer.port"] = port
		msg.Metadata["flux.source"] = "iso8583"
		msg.Metadata["conn.id"] = connID
		msg.Metadata["iso8583.mti"] = frameInfo.MTI
		msg.Metadata["iso8583.bitmaps"] = fmt.Sprintf("%d", frameInfo.BitmapCount)
		msg.Metadata["iso8583.fields"] = formatFieldList(frameInfo.ActiveFields)

		// TRACE logging
		s.log.Log(ctx, logger.LevelTrace, "ISO8583 Server: Frame read from socket",
			"conn_id", connID,
			"mti", frameInfo.MTI,
			"len", len(payload),
		)

		s.emit(msg)

		s.latency.Record(ctx, float64(time.Since(time.Unix(0, msg.TSInit)).Milliseconds()), metric.WithAttributes(
			attribute.String("direction", "inbound"),
			attribute.String("mti", frameInfo.MTI),
		))
	}
}

func (s *Server) readFrame(conn net.Conn) ([]byte, error) {
	header := make([]byte, s.config.FrameLengthSize)
	if _, err := io.ReadFull(conn, header); err != nil {
		return nil, err
	}

	var length int
	var order binary.ByteOrder = binary.BigEndian
	if s.config.FrameLengthEndian == EndianLittle {
		order = binary.LittleEndian
	}

	if s.config.FrameLengthSize == 2 {
		length = int(order.Uint16(header))
	} else {
		length = int(order.Uint32(header))
	}

	if s.config.FrameIncludesHeader {
		length -= s.config.FrameLengthSize
	}

	if length <= 0 || length > 65535 {
		return nil, fmt.Errorf("invalid frame length: %d", length)
	}

	// A frame is now in progress: bound the body read by ReadTimeout so a
	// half-sent frame cannot pin the connection, without conflating that with
	// the (longer) idle wait between frames.
	if err := setReadDeadline(conn, time.Duration(s.config.ReadTimeout)); err != nil {
		return nil, err
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil, err
	}

	// TRACE logging for framing validation. Raw frame bytes carry the PAN and
	// SAD, so they are emitted only with UnsafeRawFrameLog (never in a CDE).
	if s.log.Enabled(context.Background(), logger.LevelTrace) {
		args := []any{"len_prefix", length, "frame_len", len(header) + len(payload)}
		if s.config.UnsafeRawFrameLog {
			fullFrame := append(header, payload...)
			args = append(args, "frame_hex", fmt.Sprintf("0x%x", fullFrame))
		}
		s.log.Log(context.Background(), logger.LevelTrace, "raw frame read", args...)
	}

	return payload, nil
}

// Process sends a message to the specified connection.
func (s *Server) Process(ctx context.Context, msg *fluxmsg.FluxMsg) (*fluxmsg.FluxMsg, error) {
	start := time.Now()
	connID, ok := msg.Metadata["conn.id"]
	if !ok {
		return nil, fmt.Errorf("missing conn.id in metadata")
	}

	s.log.Debug("Egress Processing", "conn_id", connID, "flux_id", msg.FluxID.String(), "payload_len", len(msg.RawPayload))

	val, ok := s.conns.Load(connID)
	var conn *Connection
	if ok {
		conn = val.(*Connection)
	} else if !s.config.StrictConnectionRouting {
		// Fallback: Pick random active connection (Requested for Loopback Testing)
		// Since we can't correlate TCP-Echo response back to original Server connection easily in this topology.
		s.conns.Range(func(key, value any) bool {
			conn = value.(*Connection)
			return false // Stop after first
		})

		if conn != nil {
			s.log.Warn("connection not found, falling back to random active connection (relaxed routing)",
				"target_id", connID,
				"fallback_id", conn.id,
			)
		} else {
			return nil, fmt.Errorf("connection %s not found and no fallback available", connID)
		}
	} else if conn = s.replacementConnection(connID, msg.Metadata["peer.ip"]); conn != nil {
		s.log.Warn("connection not found, reply sent on a newer connection",
			"policy", s.config.OnMissingConnection,
			"target_id", connID,
			"fallback_id", conn.id,
			"remote", conn.conn.RemoteAddr().String(),
		)
	} else {
		return nil, fmt.Errorf("connection %s not found", connID)
	}

	if len(msg.RawPayload) == 0 {
		return msg, nil
	}

	// Prepend Variant Header if needed (Egress)
	// If PreserveHeaders is enabled and we have a raw header, use it (Echo).
	var header []byte
	if s.config.PreserveHeaders {
		if raw, ok := msg.Metadata["iso8583.raw_header"]; ok {
			header = decodeRawHeader(raw)
			// Everything a server writes answers a client: swap the TPDU
			// addresses so the reply is routed back to the terminal.
			if s.config.TPDUEnabled && s.config.TPDUSwap {
				header = swapTPDU(header, s.config.TPDULength)
			}
		}
	}

	if header == nil {
		header = BuildHeader(s.config, msg.Metadata["iso8583.src_id"], msg.Metadata["iso8583.dst_id"], len(msg.RawPayload))
	}

	fullPayload := msg.RawPayload
	if len(header) > 0 {
		fullPayload = append(header, msg.RawPayload...)
	}

	// Build frame with length prefix
	frame, err := s.buildFrame(fullPayload)
	if err != nil {
		return nil, err
	}

	// Set write deadline
	if err := conn.conn.SetWriteDeadline(time.Now().Add(time.Duration(s.config.WriteTimeout))); err != nil {
		return nil, fmt.Errorf("failed to set write deadline: %w", err)
	}

	// TRACE logging
	if s.log.Enabled(ctx, logger.LevelTrace) {
		args := []any{
			"flux_id", msg.FluxID.String(),
			"conn_id", connID,
			"payload_len", len(msg.RawPayload),
		}
		if s.config.UnsafeRawFrameLog {
			args = append(args, "hex", fmt.Sprintf("%x", msg.RawPayload))
		}
		s.log.Log(ctx, logger.LevelTrace, "sending message", args...)
	}

	if _, err := conn.conn.Write(frame); err != nil {
		return nil, fmt.Errorf("write error: %w", err)
	}

	// Telemetry - Frame Sent (DEBUG). No frame bytes: the first 64 bytes span
	// the PAN (PCI DSS Req. 3.4). Raw bytes only at TRACE with UnsafeRawFrameLog.
	s.log.Debug("Frame Sent",
		"conn_id", connID,
		"remote", conn.conn.RemoteAddr().String(),
		"len", len(fullPayload),
		"mti", msg.Metadata["iso8583.mti"],
	)

	// Metric: Egress
	// MTI extraction from raw payload is expensive if we do full parse again.
	// Ideally metadata has it.
	mti := msg.Metadata["iso8583.mti"]
	if mti == "" {
		mti = "unknown"
	}

	// Measure Write Latency
	// Note: This only measures internal serialization+write, not full RTT.
	// Full RTT is tracked by tracing.
	// We don't have start time passed in accessible way easily unless we instrument start of func.
	// But we can approximate if we consider Process is synchronous.
	// START time is not captured in previous step. I will capture it now.

	s.msgsOut.Add(ctx, 1, metric.WithAttributes(
		attribute.String("direction", "outbound"),
		attribute.String("mti", mti),
		attribute.String("status", "ok"),
	))
	s.bytesOut.Add(ctx, int64(len(fullPayload)), metric.WithAttributes(
		attribute.String("direction", "outbound"),
	))
	s.latency.Record(ctx, float64(time.Since(start).Milliseconds()), metric.WithAttributes(
		attribute.String("direction", "outbound"),
		attribute.String("mti", mti),
	))

	return nil, nil
}

func (s *Server) buildFrame(payload []byte) ([]byte, error) {
	payloadLen := len(payload)
	totalLen := payloadLen
	if s.config.FrameIncludesHeader {
		totalLen += s.config.FrameLengthSize
	}

	if s.config.FrameLengthSize == 2 && totalLen > math.MaxUint16 {
		return nil, fmt.Errorf("payload too large for 2-byte header: %d", totalLen)
	}

	var order binary.ByteOrder = binary.BigEndian
	if s.config.FrameLengthEndian == EndianLittle {
		order = binary.LittleEndian
	}

	frame := make([]byte, s.config.FrameLengthSize+payloadLen)
	if s.config.FrameLengthSize == 2 {
		order.PutUint16(frame[0:], uint16(totalLen)) //nolint:gosec // validated above
	} else {
		order.PutUint32(frame[0:], uint32(totalLen)) //nolint:gosec // validated above
	}
	copy(frame[s.config.FrameLengthSize:], payload)

	return frame, nil
}

// Disconnect forcefully closes a specific connection.
func (s *Server) Disconnect(connID string) error {
	val, ok := s.conns.Load(connID)
	if !ok {
		return fmt.Errorf("connection %s not found", connID)
	}
	conn := val.(*Connection)
	s.log.Warn("Forcefully closing connection via Control Plane", "conn_id", connID)
	conn.byCommand.Store(true)
	return conn.conn.Close()
}

// Stop closes all connections and the listener.
func (s *Server) Stop() error {
	s.stopOnce.Do(func() { close(s.done) })
	if s.listener != nil {
		_ = s.listener.Close()
	}
	s.conns.Range(func(key, value any) bool {
		_ = value.(*Connection).conn.Close()
		return true
	})
	return s.waitConnections(time.Duration(s.config.StopTimeout))
}

// waitConnections waits for the connection handlers to return, at most timeout.
// Closing a socket does not stop its handler: the handler may be inside the
// emit of a frame it has read, and it runs its cleanup (the connection event,
// the metrics, the removal from the table) only after that. A Stop that returned
// before then let those run against a gear that was already stopped, and during
// a redeploy against the next scenario. The count is decremented by the last
// deferred call of a handler, so zero means every handler is done.
func (s *Server) waitConnections(timeout time.Duration) error {
	if timeout <= 0 || s.activeConns.Load() == 0 {
		return nil
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()
	for s.activeConns.Load() != 0 {
		select {
		case <-timer.C:
			return fmt.Errorf("io_iso8583: %d connection handler(s) still running %s after stop",
				s.activeConns.Load(), timeout)
		case <-ticker.C:
		}
	}
	return nil
}

// Drain signals the server to stop accepting new work but complete pending writes.
func (s *Server) Drain(ctx context.Context) error {
	s.log.Info("Draining Server (Stop Accept, Stop Read, Allow Write)")
	s.draining.Store(true)

	// 1. Stop Accepting
	if s.listener != nil {
		_ = s.listener.Close()
	}

	// 2. Stop Reading on all connections (Backpressure)
	// We do this by setting a past ReadDeadline, which forces Read to return error,
	// checking the error, and breaking the loop.
	// BUT we want to keep the socket open for Writes.
	// We need to signal the handleConn loop to exit "read mode" but not close socket yet?
	// Actually, if we stop reading, the loop exits. If loop exits, it defers Close().
	// We need handleConn to wait.

	// To achieve "Stop Read, Allow Write", we must modify handleConn logic.
	// For now, simpler approach:
	// We rely on the fact that if we just close the Listener, new inputs stop.
	// Existing connections: We want to stop reading NEW requests.
	// We can set a flag `s.draining`?
	// Given the interface constraints, we'll implement a best-effort "Stop Listener"
	// and assume `Process` (Write) is called by the Bus on its own schedule.
	// We just wait for the context to expire.

	// Better: We can instruct connections to stop reading.
	s.conns.Range(func(key, value any) bool {
		conn := value.(*Connection)
		// Force Read to unblock/fail so loop checks status
		_ = conn.conn.SetReadDeadline(time.Now())
		return true
	})

	// Wait until every connection has stopped reading. They stay open for
	// replies until Stop, so activeConns cannot reach zero here: it would make
	// every Drain with a connected peer run to its deadline.
	ticker := time.NewTicker(drainPollInterval)
	defer ticker.Stop()
	for {
		if s.readers.Load() == 0 {
			s.log.Info("Server drained", "open_connections", s.activeConns.Load())
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("io_iso8583: %d connection(s) still reading at the drain deadline: %w",
				s.readers.Load(), ctx.Err())
		case <-ticker.C:
		}
	}
}

// drainPollInterval is how often Drain re-checks whether the last connection has
// finished. The deadline itself comes from the caller's context.
const drainPollInterval = 25 * time.Millisecond

// inspect performs heuristic validation (Layer 1.5) and returns frame info.
func (s *Server) inspect(ctx context.Context, payload []byte, connID string, meta map[string]string) FrameInfo {
	info := FrameInfo{Valid: !s.config.HeuristicValidation}

	if len(payload) < 4 {
		s.log.Warn("Frame too short for ISO8583", "len", len(payload), "conn_id", connID)
		return info
	}

	// Skip TPDU or Custom Header
	offset := GetHeaderOffset(payload, s.config)

	// Peek MTI
	if len(payload) > offset+2 {
		info.MTI, info.MTILen = decodeMTI(payload, offset, s.config.Encoding)
	}

	// Recursive bitmap detection
	bitmapOffset := offset + info.MTILen
	var bitmapBytes int
	if s.config.HeuristicValidation && len(payload) > bitmapOffset+8 {
		info.BitmapCount, info.ActiveFields, bitmapBytes = extractBitmaps(payload[bitmapOffset:], s.config.Encoding)

		minSize := info.MTILen + bitmapBytes + len(info.ActiveFields)
		info.Valid = len(payload) >= minSize

		if !info.Valid {
			s.log.Warn("Frame failed heuristic validation",
				"conn_id", connID,
				"len", len(payload),
				"min_expected", minSize,
			)
		}
	}

	// Telemetry - Log "Frame Received" at DEBUG level for valid frames
	if info.Valid {
		args := []any{
			"conn_id", connID,
			"len", len(payload),
			"mti", info.MTI,
			"bitmaps", info.BitmapCount,
			"fields", formatFieldList(info.ActiveFields),
		}
		s.log.Debug("Frame Received", args...)
	}

	// Metric: Ingress (Status=ok refers to heuristic validity here)
	status := "ok"
	if !info.Valid {
		status = "error"
	}
	s.msgsIn.Add(ctx, 1, metric.WithAttributes(
		attribute.String("direction", "inbound"),
		attribute.String("mti", info.MTI),
		attribute.String("status", status),
	))
	s.bytesIn.Add(ctx, int64(len(payload)), metric.WithAttributes(
		attribute.String("direction", "inbound"),
	))

	return info
}

func (s *Server) isDraining() bool {
	return s.draining.Load()
}

func isActive(c chan struct{}) bool {
	select {
	case <-c:
		return false
	default:
		return true
	}
}
