// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package io

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/events"
)

// Mode enum
const (
	ModeServer = "server"
	ModeClient = "client"
)

// Duration is a wrapper around time.Duration to support JSON string unmarshalling
type Duration time.Duration

func (d *Duration) UnmarshalJSON(b []byte) error {
	var v interface{}
	if err := json.Unmarshal(b, &v); err != nil {
		return err
	}
	switch value := v.(type) {
	case float64:
		*d = Duration(value)
		return nil
	case string:
		tmp, err := time.ParseDuration(value)
		if err != nil {
			return err
		}
		*d = Duration(tmp)
		return nil
	default:
		return fmt.Errorf("invalid duration")
	}
}

// Config holds the configuration for the ISO8583 I/O Gear.
type Config struct {
	// Mode: 'server' (Listen) or 'client' (Dial).
	Mode string `json:"mode" mapstructure:"mode"`

	// Server Mode Settings
	// Bind: The local address and port to listen on (e.g. ":9000").
	Bind string `json:"bind" mapstructure:"bind"`
	// MaxConnections: Limit concurrent connections. Default: 4096.
	MaxConnections int `json:"max_connections" mapstructure:"max_connections"`

	// TLS secures the external socket (dial in client mode, listener in
	// server mode). Off by default.
	TLS TLSConfig `json:"tls" mapstructure:"tls"`

	// Client Mode Settings
	// Connect: Remote address to dial (e.g. "localhost:9000").
	Connect string `json:"connect" mapstructure:"connect"`
	// ReconnectWait: Delay between reconnection attempts. Default: 5s.
	ReconnectWait Duration `json:"reconnect_wait" mapstructure:"reconnect_wait"`
	// StartWait: how long after the gear starts a send waits for the first
	// connection instead of failing at once. A scenario starts its gears
	// together, so a client can be asked to send before its upstream listens.
	// After the window, and after the first connection, a send with no
	// connection fails at once. Default: 0 (off).
	StartWait Duration `json:"start_wait" mapstructure:"start_wait"`

	// Framing Settings (ISO8583 Length-Prefix)
	// FrameLengthEncoding: How the length prefix is encoded: "binary" (integer in
	// FrameLengthEndian byte order) or "ascii_decimal" (zero-padded ASCII decimal
	// digits, e.g. "0123"). Default: "binary".
	FrameLengthEncoding string `json:"frame_length_encoding" mapstructure:"frame_length_encoding"`
	// FrameLengthSize: Size of the length prefix: bytes for "binary" (2 or 4,
	// default 2), digits for "ascii_decimal" (1 to 9, default 4).
	FrameLengthSize int `json:"frame_length_size" mapstructure:"frame_length_size"`
	// FrameIncludesHeader: Whether the length prefix includes its own size. Default: false.
	FrameIncludesHeader bool `json:"frame_includes_header" mapstructure:"frame_includes_header"`
	// FrameLengthEndian: Endianness of the length prefix ("big" or "little"). Default: "big". Ignored for "ascii_decimal".
	FrameLengthEndian string `json:"frame_length_endian" mapstructure:"frame_length_endian"`

	// Advanced Framing (Variant Support)
	// Variant: Protocol variant ("generic", "visa", "mastercard"). Default: "generic".
	Variant string `json:"variant" mapstructure:"variant"`
	// Encoding: Message encoding ("ascii", "ebcdic", "bcd"). Default: "ascii".
	Encoding string `json:"encoding" mapstructure:"encoding"`

	// Custom Headers (e.g. V.I.P Header)
	// ProtocolHeaderSize: Length of the custom header (excluding framing length). Default: 0.
	ProtocolHeaderSize int `json:"protocol_header_size" mapstructure:"protocol_header_size"`
	// VisaSrcID: V.I.P Source ID (hex).
	VisaSrcID string `json:"visa_src_id" mapstructure:"visa_src_id"`
	// VisaDstID: V.I.P Destination ID (hex).
	VisaDstID string `json:"visa_dst_id" mapstructure:"visa_dst_id"`

	// TPDU Settings (Optional)
	// TPDUEnabled: Enable TPDU header processing. Default: false.
	TPDUEnabled bool `json:"tpdu_enabled" mapstructure:"tpdu_enabled"`
	// TPDULength: TPDU header length (typically 5 bytes). Default: 5.
	TPDULength int `json:"tpdu_length" mapstructure:"tpdu_length"`
	// TPDUSwap: Swap the destination and source addresses of the TPDU in the
	// header written back by server mode (needs tpdu_enabled, preserve_headers and
	// a 5 byte TPDU). Default: true.
	TPDUSwap bool `json:"tpdu_swap" mapstructure:"tpdu_swap"`

	// Heuristic Validation (Layer 1.5)
	// HeuristicValidation: Enable bitmap/MTI sanity checks. Default: true.
	HeuristicValidation bool `json:"heuristic_validation" mapstructure:"heuristic_validation"`
	// PreserveHeaders: Preserves raw headers in metadata for echo/loopback support. Default: false.
	PreserveHeaders bool `json:"preserve_headers" mapstructure:"preserve_headers"`
	// StrictConnectionRouting: strictly matches conn.id. Default: true.
	StrictConnectionRouting bool `json:"strict_connection_routing" mapstructure:"strict_connection_routing"`

	// OnMissingConnection: what a server does with a reply whose connection
	// (conn.id) no longer exists, for example because the peer dropped the link
	// and reconnected before the reply was ready. "drop" refuses the reply (an
	// error). "same_remote_ip" sends it on the newest active connection from the
	// remote IP (peer.ip) of the original request. "same_listener" sends it on
	// the newest active connection of this server, that is of this listening
	// port. Server mode only. It applies while strict_connection_routing is true;
	// with false that field's own fallback takes over. Default: "drop".
	OnMissingConnection string `json:"on_missing_connection" mapstructure:"on_missing_connection"`

	// UnsafeRawFrameLog dumps raw frame/payload bytes (hex) at TRACE. This
	// exposes cardholder data (PAN) and Sensitive Authentication Data (track
	// data, PIN block, CVV) and MUST NOT be enabled inside a Cardholder Data
	// Environment (PCI DSS Req. 3.2/3.4). Default: false. For protocol
	// debugging in non-CDE test environments only.
	UnsafeRawFrameLog bool `json:"unsafe_raw_frame_log" mapstructure:"unsafe_raw_frame_log"`

	// Timeouts
	// ReadTimeout: Max time to wait for a frame. Default: 5s.
	ReadTimeout Duration `json:"read_timeout" mapstructure:"read_timeout"`
	// WriteTimeout: Max time for a socket write. Default: 2s.
	WriteTimeout Duration `json:"write_timeout" mapstructure:"write_timeout"`
	// ConnectTimeout: Max time for TCP dial. Default: 5s.
	ConnectTimeout Duration `json:"connect_timeout" mapstructure:"connect_timeout"`
	// IdleTimeout: Max time a connection may go without receiving a frame
	// before it is closed. Default: 15s. Every inbound frame restarts the
	// timer; frames this gear writes do not, so a link that only sends (for
	// example a generated echo) but never hears back is closed after this
	// time. Keep any periodic echo interval well below it.
	IdleTimeout Duration `json:"idle_timeout" mapstructure:"idle_timeout"`
	// StopTimeout: Max time the gear waits, when it stops, for its connection
	// handlers to finish after their sockets are closed, and for their closed
	// events to leave. 0 does not wait. Default: 5s.
	StopTimeout Duration `json:"stop_timeout" mapstructure:"stop_timeout"`

	// PublishEvents: Publish a durable event when a connection opens and when it
	// closes. Default: true.
	PublishEvents bool `json:"publish_events" mapstructure:"publish_events"`
	// EventQueueSize: Connection events that wait for the publisher. A full
	// queue drops the event with a Warn, and the connection goes on. Default: 1024.
	EventQueueSize int `json:"event_queue_size" mapstructure:"event_queue_size"`

	// TCPKeepAlive enables TCP keep-alive probes on the socket (server
	// connections it accepts and the client connection it dials). The probes
	// are answered by the peer's kernel, so they keep NAT/firewall state alive
	// and detect a dead peer, but they are not seen by IdleTimeout: only a
	// received ISO8583 frame resets that. Default: true.
	TCPKeepAlive bool `json:"tcp_keepalive" mapstructure:"tcp_keepalive"`
	// TCPKeepAlivePeriod: how long the socket is quiet before the first
	// keep-alive probe, and the time between probes. 0 selects the default.
	// Default: 15s.
	TCPKeepAlivePeriod Duration `json:"tcp_keepalive_period" mapstructure:"tcp_keepalive_period"`
}

const (
	VariantGeneric    = "generic"
	VariantVisa       = "visa"
	VariantMastercard = "mastercard"

	EncodingASCII  = "ascii"
	EncodingEBCDIC = "ebcdic"
	EncodingBCD    = "bcd"

	FrameEncodingBinary       = "binary"
	FrameEncodingASCIIDecimal = "ascii_decimal"

	EndianBig    = "big"
	EndianLittle = "little"

	OnMissingConnectionDrop     = "drop"
	OnMissingConnectionSameIP   = "same_remote_ip"
	OnMissingConnectionListener = "same_listener"

	// Default values for ISO8583 Framing and Lifecycle
	DefaultMaxConnections  = 4096
	DefaultFrameLengthSize = 2
	// DefaultASCIIFrameLengthSize is the digit count used when
	// frame_length_encoding is ascii_decimal and no size is given.
	DefaultASCIIFrameLengthSize = 4
	// MaxASCIIFrameLengthSize bounds the digit count so the value fits an int.
	MaxASCIIFrameLengthSize = 9
	// MaxFrameLength is the largest accepted frame body, in bytes.
	MaxFrameLength        = 65535
	DefaultTPDULength     = 5
	DefaultProtocolHeader = 0
	DefaultVisaHeaderSize = 22

	DefaultReconnectWait  = 5 * time.Second
	DefaultReadTimeout    = 5 * time.Second
	DefaultWriteTimeout   = 2 * time.Second
	DefaultConnectTimeout = 5 * time.Second
	DefaultIdleTimeout    = 15 * time.Second
	DefaultStopTimeout    = 5 * time.Second

	DefaultTCPKeepAlivePeriod = 15 * time.Second

	DefaultEncoding = EncodingASCII
	DefaultVariant  = VariantGeneric
	DefaultEndian   = EndianBig
)

// DefaultConfig returns safe defaults for ISO8583 framing
func DefaultConfig() Config {
	return Config{
		Mode:                    ModeServer,
		Bind:                    "",
		FrameLengthEncoding:     FrameEncodingBinary,
		FrameLengthSize:         DefaultFrameLengthSize,
		FrameIncludesHeader:     false,
		FrameLengthEndian:       DefaultEndian,
		TPDUEnabled:             false,
		TPDULength:              DefaultTPDULength,
		TPDUSwap:                true,
		HeuristicValidation:     true,
		StrictConnectionRouting: true,
		OnMissingConnection:     OnMissingConnectionDrop,
		MaxConnections:          DefaultMaxConnections,
		ReconnectWait:           Duration(DefaultReconnectWait),
		ReadTimeout:             Duration(DefaultReadTimeout),
		WriteTimeout:            Duration(DefaultWriteTimeout),
		ConnectTimeout:          Duration(DefaultConnectTimeout),
		IdleTimeout:             Duration(DefaultIdleTimeout),
		StopTimeout:             Duration(DefaultStopTimeout),
		PublishEvents:           true,
		EventQueueSize:          events.DefaultQueueSize,
		TCPKeepAlive:            true,
		TCPKeepAlivePeriod:      Duration(DefaultTCPKeepAlivePeriod),
	}
}

// ParseConfig decodes the raw map into the Config struct.
func ParseConfig(raw map[string]any) (*Config, error) {
	b, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal raw config: %w", err)
	}

	cfg := DefaultConfig()
	if err := json.Unmarshal(b, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal config: %w", err)
	}
	// The default size differs per encoding: 4 digits for ascii_decimal.
	if _, set := raw["frame_length_size"]; !set && cfg.FrameLengthEncoding == FrameEncodingASCIIDecimal {
		cfg.FrameLengthSize = DefaultASCIIFrameLengthSize
	}

	return &cfg, nil
}

// ApplyDefaults applies variant-specific defaults if not manually overridden.
func (c *Config) ApplyDefaults() {
	if c.Variant == "" {
		c.Variant = DefaultVariant
	}

	// Apply Variant Presets
	switch c.Variant {
	case VariantVisa:
		// Visa Defaults (V.I.P / Electronic Authorization)
		if c.Encoding == "" {
			c.Encoding = EncodingEBCDIC // Visa EA is strictly EBCDIC
		}
		if c.ProtocolHeaderSize == 0 {
			c.ProtocolHeaderSize = DefaultVisaHeaderSize // Standard V.I.P Header
		}
		if c.FrameLengthEndian == "" {
			c.FrameLengthEndian = DefaultEndian
		}

	case VariantMastercard:
		// Mastercard (MIP or SMS)
		// Both use standard framing (Length=2, Header=0)
		if c.ProtocolHeaderSize == 0 {
			c.ProtocolHeaderSize = DefaultProtocolHeader
		}
		if c.Encoding == "" {
			c.Encoding = DefaultEncoding
		}
	}

	// Final Fallback
	if c.OnMissingConnection == "" {
		c.OnMissingConnection = OnMissingConnectionDrop
	}
	if c.FrameLengthEncoding == "" {
		c.FrameLengthEncoding = FrameEncodingBinary
	}
	if c.Encoding == "" {
		c.Encoding = DefaultEncoding
	}
	if c.FrameLengthEndian == "" {
		c.FrameLengthEndian = DefaultEndian
	}
	if c.TCPKeepAlivePeriod == 0 {
		c.TCPKeepAlivePeriod = Duration(DefaultTCPKeepAlivePeriod)
	}
	// The documented default applies to every variant, not only Visa.
	if c.FrameLengthSize == 0 {
		if c.FrameLengthEncoding == FrameEncodingASCIIDecimal {
			c.FrameLengthSize = DefaultASCIIFrameLengthSize
		} else {
			c.FrameLengthSize = DefaultFrameLengthSize
		}
	}
}

// Validate ensures the config is consistent.
func (c *Config) Validate() error {
	c.ApplyDefaults()

	switch c.Mode {
	case ModeServer:
		if c.Bind == "" {
			return fmt.Errorf("mode 'server' requires 'bind' address")
		}
	case ModeClient:
		if c.Connect == "" {
			return fmt.Errorf("mode 'client' requires 'connect' address")
		}
	default:
		return fmt.Errorf("invalid mode: %s", c.Mode)
	}

	if c.StartWait < 0 {
		return fmt.Errorf("start_wait must not be negative")
	}
	if c.StartWait > 0 && c.Mode != ModeClient {
		return fmt.Errorf("start_wait applies to client mode only")
	}

	switch c.FrameLengthEncoding {
	case FrameEncodingBinary:
		if c.FrameLengthSize != 2 && c.FrameLengthSize != 4 {
			return fmt.Errorf("frame_length_size must be 2 or 4 for binary encoding, got %d", c.FrameLengthSize)
		}
		if c.FrameLengthEndian != EndianBig && c.FrameLengthEndian != EndianLittle {
			return fmt.Errorf("invalid frame_length_endian: %s (must be 'big' or 'little')", c.FrameLengthEndian)
		}
	case FrameEncodingASCIIDecimal:
		if c.FrameLengthSize < 1 || c.FrameLengthSize > MaxASCIIFrameLengthSize {
			return fmt.Errorf("frame_length_size must be between 1 and %d digits for ascii_decimal encoding, got %d", MaxASCIIFrameLengthSize, c.FrameLengthSize)
		}
	default:
		return fmt.Errorf("invalid frame_length_encoding: %s (must be 'binary' or 'ascii_decimal')", c.FrameLengthEncoding)
	}

	switch c.OnMissingConnection {
	case OnMissingConnectionDrop:
	case OnMissingConnectionSameIP, OnMissingConnectionListener:
		if c.Mode != ModeServer {
			return fmt.Errorf("on_missing_connection %q applies to server mode only", c.OnMissingConnection)
		}
	default:
		return fmt.Errorf("invalid on_missing_connection: %s (must be 'drop', 'same_remote_ip' or 'same_listener')", c.OnMissingConnection)
	}

	if c.TCPKeepAlivePeriod < 0 {
		return fmt.Errorf("tcp_keepalive_period must not be negative, got %s", time.Duration(c.TCPKeepAlivePeriod))
	}

	return nil
}

// applyKeepAlive applies the TCP keep-alive settings to conn. A TLS conn is
// unwrapped to the TCP socket underneath. Failure is returned for the caller
// to log; a connection without keep-alive is still usable.
func (c *Config) applyKeepAlive(conn net.Conn) error {
	if tc, ok := conn.(*tls.Conn); ok {
		conn = tc.NetConn()
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}
	if !c.TCPKeepAlive {
		return tcp.SetKeepAlive(false)
	}
	// The period is both the wait before the first probe and the time between
	// probes: SetKeepAlivePeriod alone sets only the first.
	period := time.Duration(c.TCPKeepAlivePeriod)
	return tcp.SetKeepAliveConfig(net.KeepAliveConfig{Enable: true, Idle: period, Interval: period})
}

// SchemaJSON returns the JSON Schema for validation.
func SchemaJSON() string {
	return `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "publish_events": { "type": "boolean", "default": true, "description": "publish a durable event when a connection opens and when it closes. With clients that connect for each transaction, this is two writes to disk per connection." },
    "event_queue_size": { "type": "integer", "minimum": 1, "default": 1024, "description": "connection events that wait for the publisher. A full queue drops the event with a Warn, and the connection goes on." },
    "mode": { "type": "string", "enum": ["server", "client"], "description": "server (listen for terminal/peer connections) or client (dial an upstream)." },
    "bind": { "type": "string", "description": "server mode: address to listen on, e.g. ':8583'." },
    "connect": { "type": "string", "description": "client mode: upstream address to dial, host:port." },
    "reconnect_wait": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "5s", "description": "client mode: delay before redialing a dropped connection, e.g. '5s'." },
    "start_wait": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "0s", "description": "client mode: how long after the gear starts a send waits for the first connection instead of failing at once, e.g. '15s'. After it, a send with no connection fails at once. 0 turns it off." },
    "frame_length_encoding": { "type": "string", "enum": ["binary", "ascii_decimal"], "default": "binary", "description": "how the length prefix is encoded: binary integer, or zero-padded ASCII decimal digits, e.g. '0123'." },
    "frame_length_size": { "type": "integer", "minimum": 1, "maximum": 9, "default": 2, "description": "size of the length prefix: bytes for binary (2 or 4, default 2), digits for ascii_decimal (1 to 9, default 4)." },
    "frame_includes_header": { "type": "boolean", "default": false, "description": "whether the length prefix counts its own bytes." },
    "frame_length_endian": { "type": "string", "enum": ["big", "little"], "default": "big", "description": "byte order of the binary length prefix; ignored for ascii_decimal." },
    "variant": { "type": "string", "enum": ["generic", "visa", "mastercard"], "default": "generic", "description": "framing profile: generic, visa (VAP header) or mastercard." },
    "encoding": { "type": "string", "enum": ["ascii", "ebcdic", "bcd"], "default": "ascii", "description": "field encoding used for heuristic inspection: ascii, ebcdic or bcd." },
    "protocol_header_size": { "type": "integer", "description": "fixed protocol-header length (bytes) carried before the ISO message; 0 = none." },
    "tpdu_enabled": { "type": "boolean", "default": false, "description": "whether a 5-byte TPDU precedes the message." },
    "tpdu_length": { "type": "integer", "default": 5, "description": "TPDU length in bytes when enabled." },
    "tpdu_swap": { "type": "boolean", "default": true, "description": "swap the TPDU source/destination addresses on the reply." },
    "heuristic_validation": { "type": "boolean", "default": true, "description": "run lightweight MTI/bitmap sanity checks on each frame read." },
    "preserve_headers": { "type": "boolean", "description": "carry the raw protocol header through so the reply can mirror it." },
    "strict_connection_routing": { "type": "boolean", "default": true, "description": "return each reply on the exact connection (conn.id) its request arrived on." },
    "stop_timeout": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "5s", "description": "max time to wait, when the gear stops, for the connection handlers to finish and for their closed events to leave. 0s does not wait." },
    "on_missing_connection": { "type": "string", "enum": ["drop", "same_remote_ip", "same_listener"], "default": "drop", "description": "server mode: what to do with a reply whose connection no longer exists, for example after the peer reconnected. drop refuses it; same_remote_ip sends it on the newest connection from the remote IP of the request; same_listener sends it on the newest connection of this server. Applies while strict_connection_routing is true." },
    "max_connections": { "type": "integer", "default": 4096, "description": "server mode: maximum concurrent connections (0 = unlimited)." },
    "visa_src_id": { "type": "string", "description": "visa variant: source station id in the VAP header." },
    "visa_dst_id": { "type": "string", "description": "visa variant: destination station id in the VAP header." },
    "unsafe_raw_frame_log": { "type": "boolean", "default": false, "description": "log raw frame bytes (hex) at TRACE. Off by default; raw frames carry PAN/SAD, so never enable inside a CDE." },
    "tls": {
      "type": "object",
      "description": "native TLS/mTLS for this socket.",
      "properties": {
        "enabled": { "type": "boolean", "description": "enable TLS on the socket." },
        "cert_file": { "type": "string", "description": "PEM certificate presented by this gear." },
        "key_file": { "type": "string", "description": "PEM private key for cert_file." },
        "ca_file": { "type": "string", "description": "PEM CA bundle used to verify the peer." },
        "server_name": { "type": "string", "description": "expected server name (SNI / verification)." },
        "client_auth": { "type": "boolean", "description": "require and verify a client certificate (mTLS)." }
      }
    },
    "read_timeout": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "5s", "description": "max time to read the body of a frame already in progress, e.g. '5s'." },
    "write_timeout": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "2s", "description": "max time for a single socket write." },
    "connect_timeout": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "5s", "description": "client mode: max time for the TCP dial." },
    "idle_timeout": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "15s", "description": "max time a connection may go without receiving a frame before it is closed. Every inbound frame restarts the timer; frames this gear writes do not, so a generated echo needs a reply, and an interval well below this value, to hold the link open." },
    "tcp_keepalive": { "type": "boolean", "default": true, "description": "enable TCP keep-alive probes on accepted (server) and dialed (client) sockets. Probes keep NAT/firewall state alive and detect a dead peer; they do not reset idle_timeout." },
    "tcp_keepalive_period": { "type": "string", "pattern": "^[0-9]+(s|ms|m|h)$", "default": "15s", "description": "how long the socket is quiet before the first TCP keep-alive probe, and the time between probes, e.g. '15s'. '0s' selects the default." }
  },
  "required": ["mode"]
}`
}
