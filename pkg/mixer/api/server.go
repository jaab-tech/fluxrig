// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	httpSwagger "github.com/swaggo/http-swagger"
	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/controller"
	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/gears"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/mixer/api/docs" // Swagger docs
	"github.com/jaab-tech/fluxrig/pkg/pki"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/registry/kvstore"
	"github.com/jaab-tech/fluxrig/pkg/runstats"
	"github.com/jaab-tech/fluxrig/pkg/security"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
	"github.com/jaab-tech/fluxrig/pkg/version"
	"github.com/jaab-tech/fluxrig/pkg/wasm/catalog"
)

// swag bakes the @version annotation into docs.go as a literal, so the checked-in
// spec carries the 0.0.0-dev placeholder and regenerating it never dirties the
// tree. Report the build's real version at serve time instead, from the same
// ldflag the rest of the binary reads.
func init() {
	docs.SwaggerInfo.Version = version.Version
}

type Server struct {
	reg           registry.Registry
	pub           message.Publisher
	signer        *pki.ClusterKey
	scenarioCtrl  controller.ScenarioManager
	metricsCache  *telemetry.MetricsCache
	mixerID       uuid.UUID
	mixerEntityID uuid.UUID
	cfg           *config.MixerConfig
	wasmCatalog   WasmCatalog
	gearFactory   *gears.Factory
	specs         manager.Manager
	// ctrlNC is a persistent NATS connection used to confirm a control-plane
	// command reached a listening gear (see handleSimControl). Nil in tests
	// that do not exercise that endpoint; handleSimControl reports 503 rather
	// than panicking when it is.
	ctrlNC *nats.Conn
	// lease is the write lease of a Mixer cluster, nil with the lease off.
	lease        LeaseReader
	leaseTimeout time.Duration
	// records writes the Mixer's control-plane audit events. Nil when the
	// audit trail is off, which is why every call site goes through emit.
	records *record.Emitter
	// trail reads the sealed chain for the record endpoints. Nil when the
	// audit trail is off; those endpoints then answer 501.
	trail *record.Store
	// trailSigners pins verification to the public keys the operator trusts.
	// It carries the old keys too, after rotation, so old seals still verify.
	trailSigners []string
	// sink reads the newest seal of the object copy, so verification can check
	// the trail against it. Nil when no object sink is configured.
	sink *record.SinkReader
	// recordMetrics counts writes, queries, and verification failures.
	recordMetrics *record.Metrics

	// sessions are the browser sessions that POST /api/v1/session made.
	sessions sessions
}

// SetRecordSink gives verification the reader of the object sink. Called once
// after SetRecordWiring, and only when record.sink is an object store.
func (s *Server) SetRecordSink(reader *record.SinkReader) {
	s.sink = reader
}

// SetRecordWiring attaches the audit trail to the API. Called once after the
// server is built, so the constructor that many tests use keeps its shape.
func (s *Server) SetRecordWiring(emit *record.Emitter, trail *record.Store, signers []string, metrics *record.Metrics) {
	s.records = emit
	s.trail = trail
	s.trailSigners = append([]string(nil), signers...)
	s.recordMetrics = metrics
}

// emit writes one control-plane audit event. A failure is logged, never
// returned: an action must not fail because its audit copy could not be
// written, and the Mixer still has the trail in the stream.
func (s *Server) emit(ctx context.Context, ev record.Event) {
	if s.records == nil {
		return
	}
	if ev.Actor == "" {
		ev.Actor = actorOf(ctx)
	}
	if err := s.records.Emit(ctx, ev); err != nil {
		slog.Warn("record: the audit event was not written", "action", ev.Action, "error", err)
	}
}

// actorOf names who asked. The API authenticates with one token, so the
// caller can say who it is on behalf of with a header; without it the trail
// records that the request came through the API.
func actorOf(ctx context.Context) string {
	if v, ok := ctx.Value(actorKey{}).(string); ok && v != "" {
		return v
	}
	return "api"
}

type actorKey struct{}

// LeaseReader is what /health needs from the write lease.
type LeaseReader interface {
	Held() bool
	Holder(ctx context.Context) (kvstore.LeaseHolder, bool, error)
}

// WithLease makes /health report the write lease. timeout bounds the read of
// the lease key, so a cluster that cannot answer does not hold the probe.
func (s *Server) WithLease(l LeaseReader, timeout time.Duration) *Server {
	s.lease, s.leaseTimeout = l, timeout
	return s
}

// WithSpecStore gives the API the content-addressed store, so a spec that was
// imported can be fetched and its protocol reference rendered. Without one those
// routes answer 503 rather than disappearing: an endpoint that is documented and
// missing is harder to diagnose than one that says why it cannot serve.
func (s *Server) WithSpecStore(m manager.Manager) *Server {
	s.specs = m
	return s
}

// WasmCatalog is the Wasm catalog and its keyring of trusted vendors.
type WasmCatalog interface {
	Import(ctx context.Context, payload []byte, allowUnsigned bool) (catalog.WasmMetadata, error)
	List(ctx context.Context) ([]catalog.WasmMetadata, error)
	ListKeys(ctx context.Context) ([]catalog.TrustedKey, error)
	TrustKey(ctx context.Context, vendor string, pub []byte) error
	RevokeKey(ctx context.Context, vendor string) error
}

func NewServer(reg registry.Registry, pub message.Publisher, signer *pki.ClusterKey,
	sc controller.ScenarioManager, cache *telemetry.MetricsCache,
	mixerID uuid.UUID, mixerEntityID uuid.UUID, cfg *config.MixerConfig, wasmCat WasmCatalog,
	ctrlNC *nats.Conn) *Server {
	return &Server{
		reg: reg, pub: pub, signer: signer, scenarioCtrl: sc,
		metricsCache: cache, mixerID: mixerID, mixerEntityID: mixerEntityID, cfg: cfg,
		wasmCatalog: wasmCat,
		// The gear manifest catalog is static (built into the binary), so a
		// single factory serves it. The Mixer knows the same gears a Rack of
		// the same build does.
		gearFactory: gears.NewFactory(),
		ctrlNC:      ctrlNC,
	}
}

// Handler builds the full route table wrapped in authMiddleware, so a test
// can exercise the real request path (including auth) without binding a
// socket. Start serves exactly this handler.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /api/v1/health", s.handleHealth)
	mux.HandleFunc("GET /api/v1/config", s.handleConfig)
	mux.HandleFunc("GET /api/v1/racks", s.handleRacks)
	mux.HandleFunc("DELETE /api/v1/racks/{id}", s.handleRackRemove)
	mux.HandleFunc("POST /api/v1/racks/{id}/{action}", s.handleRackAction)
	mux.HandleFunc("GET /api/v1/telemetry/{type}", s.handleTelemetry)
	mux.HandleFunc("GET /api/v1/records", s.handleRecords)
	mux.HandleFunc("POST /api/v1/records", s.handleRecordsWrite)
	mux.HandleFunc("GET /api/v1/records/export", s.handleRecordsExport)
	mux.HandleFunc("POST /api/v1/records/verify", s.handleRecordsVerify)
	mux.HandleFunc("GET /api/v1/entities/stats", s.handleEntityStats)
	mux.HandleFunc("POST /api/v1/scenario/import", s.handleScenarioImport)
	mux.HandleFunc("GET /api/v1/scenario/active", s.handleScenarioActive)
	mux.HandleFunc("GET /api/v1/topology/status", s.handleTopologyStatus)
	mux.HandleFunc("GET /api/v1/topology/list", s.handleTopologyList)
	mux.HandleFunc("GET /api/v1/topology/calm", s.handleTopologyCalm)
	mux.HandleFunc("GET /api/v1/scenario/active/gears/{gear}/spec/doc", s.handleGearSpecDoc)
	mux.HandleFunc("POST /api/v1/wasm/import", s.handleWasmImport)
	mux.HandleFunc("GET /api/v1/wasm/catalog", s.handleWasmCatalog)
	mux.HandleFunc("GET /api/v1/wasm/keys", s.handleWasmKeys)
	mux.HandleFunc("PUT /api/v1/wasm/keys/{vendor}", s.handleWasmKeyTrust)
	mux.HandleFunc("DELETE /api/v1/wasm/keys/{vendor}", s.handleWasmKeyRevoke)
	mux.HandleFunc("GET /api/v1/gears", s.handleGears)
	mux.HandleFunc("GET /api/v1/gears/{type}", s.handleGearManifest)
	mux.HandleFunc("GET /api/v1/specs", s.handleSpecs)
	mux.HandleFunc("POST /api/v1/specs", s.handleSpecUpload)
	mux.HandleFunc("POST /api/v1/scenarios", s.handleScenarioUpload)
	mux.HandleFunc("POST /api/v1/scenarios/validate", s.handleScenarioValidate)
	mux.HandleFunc("GET /api/v1/scenarios", s.handleScenarioList)
	mux.HandleFunc("GET /api/v1/scenarios/{name}", s.handleScenarioHistory)
	mux.HandleFunc("GET /api/v1/scenarios/{name}/{tag}", s.handleScenarioSource)
	mux.HandleFunc("POST /api/v1/scenarios/{name}/{tag}/activate", s.handleScenarioActivate)
	mux.HandleFunc("GET /api/v1/specs/{name}", s.handleSpecHistory)
	mux.HandleFunc("GET /api/v1/specs/{name}/{tag}", s.handleSpecSource)
	mux.HandleFunc("GET /api/v1/specs/{name}/{tag}/doc", s.handleSpecDoc)

	// Simulator control plane endpoints
	mux.HandleFunc("POST /api/v1/control/sim/{action}", s.handleSimControl)

	// Swagger UI
	mux.Handle("/swagger/", httpSwagger.WrapHandler)

	// The routes of registered extensions sit beside the API, each behind
	// its own authentication, and get the API past authentication to call it
	// in process. POST /api/v1/session takes the token in its body.
	outer := http.NewServeMux()
	outer.HandleFunc("POST /api/v1/session", s.handleSessionCreate)
	outer.HandleFunc("GET /api/v1/session", s.handleSessionCheck)
	outer.HandleFunc("DELETE /api/v1/session", s.handleSessionEnd)
	s.mountExtensions(outer, mux)
	// The whole API takes the bearer token or a browser session. A write made
	// with a session must also send the console header.
	outer.Handle("/", s.sessionAuth(mux))
	return outer
}

// authMiddleware requires "Authorization: Bearer <api.auth_token>" on every
// route except health. A nil Server config, or a token that fails to compare,
// fails closed (401): the one route this must never do is serve a mutating
// request because a check could not run.
func (s *Server) authMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/health" {
			next.ServeHTTP(w, r)
			return
		}
		if s.cfg == nil || (s.cfg.API.AuthToken == "" && !s.cfg.API.AuthDisabledDangerously) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		if s.cfg.API.AuthToken == "" {
			// auth_disabled_dangerously was set explicitly; Start already
			// logged the warning once at startup.
			next.ServeHTTP(w, r)
			return
		}
		const prefix = "Bearer "
		auth := r.Header.Get("Authorization")
		if !strings.HasPrefix(auth, prefix) ||
			!security.SecretsEqual(strings.TrimPrefix(auth, prefix), s.cfg.API.AuthToken) {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Start serves Handler() on addr. It refuses to run with no auth token
// configured unless api.auth_disabled_dangerously says so explicitly, so an
// operator who forgets to set a token gets a refusal to start, not a silently
// open management API.
func (s *Server) Start(addr string) error {
	l, err := s.Listen(addr)
	if err != nil {
		return err
	}
	return s.Serve(l)
}

// Listen checks the API configuration and binds addr. It is separate from
// Serve so that the Mixer can refuse to start, rather than run without its
// API, when the token is missing or the port cannot be bound.
func (s *Server) Listen(addr string) (net.Listener, error) {
	if s.cfg == nil {
		return nil, fmt.Errorf("mixer API: no config; refusing to start")
	}
	if s.cfg.API.AuthToken == "" {
		if !s.cfg.API.AuthDisabledDangerously {
			return nil, fmt.Errorf("mixer API: api.auth_token is not set; set it, or set " +
				"api.auth_disabled_dangerously = true to run with no auth (not recommended)")
		}
		slog.Warn("Mixer management API starting with authentication disabled",
			"setting", "api.auth_disabled_dangerously")
	}

	slog.Info("Mixer Control Plane listening", "addr", addr)

	lc := net.ListenConfig{
		Control: func(network, address string, c syscall.RawConn) error {
			var opErr error
			if err := c.Control(func(fd uintptr) {
				opErr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
			}); err != nil {
				return err
			}
			return opErr
		},
	}
	// Resilient Bind-Retry Loop
	// Handles transient port conflicts on macOS during rapid CI cycles.
	var l net.Listener
	var err error
	maxAttempts := 3
	for i := 1; i <= maxAttempts; i++ {
		l, err = lc.Listen(context.Background(), "tcp", addr)
		if err == nil {
			break
		}
		if i < maxAttempts {
			slog.Info("Mixer API bind failed, retrying...", "attempt", i, "addr", addr, "error", err)
			time.Sleep(250 * time.Millisecond)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("mixer API bind failed after %d attempts: %w", maxAttempts, err)
	}
	return l, nil
}

// Serve answers API requests on l until the listener closes.
func (s *Server) Serve(l net.Listener) error {
	readTimeout, _ := time.ParseDuration(s.cfg.API.ReadHeaderTimeout)
	server := &http.Server{
		Addr:              l.Addr().String(),
		Handler:           s.Handler(),
		ReadHeaderTimeout: readTimeout,
	}

	if s.cfg.API.TLSCertFile != "" && s.cfg.API.TLSKeyFile != "" {
		slog.Info("Enabling HTTPS for API", "cert", s.cfg.API.TLSCertFile)
		// Clean close of the TCP listener we just opened, as ListenAndServeTLS creates its own
		// OR we can use ServeTLS with the existing listener. Let's use ServeTLS for consistency with 'l'
		return server.ServeTLS(l, s.cfg.API.TLSCertFile, s.cfg.API.TLSKeyFile)
	}

	return server.Serve(l)
}

// handleHealth godoc
// @Summary Health Check
// @Description Returns the operational status of the Mixer
// @Tags core
// @Produce json
// @Success 200 {object} HealthResponse
// @Router /health [get]
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	_ = json.NewEncoder(w).Encode(HealthResponse{
		Status:    "ok",
		Version:   version.String(),
		MachineID: s.mixerID,
		EntityID:  s.mixerEntityID,
		Lease:     s.leaseStatus(r.Context()),
	})
}

// leaseStatus reads the write lease for /health. A read that fails is
// reported in the answer, not as a failed probe: the Mixer itself is up. The
// answer carries only a generic "unavailable": /health is unauthenticated, and
// the raw JetStream error would leak cluster internals to any caller.
func (s *Server) leaseStatus(ctx context.Context) *LeaseStatus {
	if s.lease == nil {
		return nil
	}
	st := &LeaseStatus{Held: s.lease.Held()}
	ctx, cancel := context.WithTimeout(ctx, s.leaseTimeout)
	defer cancel()
	h, ok, err := s.lease.Holder(ctx)
	switch {
	case err != nil:
		st.Error = "unavailable"
	case ok:
		id := h.MixerID
		st.Holder = &id
		if !h.Since.IsZero() {
			since := h.Since
			st.HolderSince = &since
		}
		if !h.Renewed.IsZero() {
			renewed := h.Renewed
			st.Renewed = &renewed
		}
	}
	return st
}

// handleConfig godoc
// @Summary Get Configuration
// @Description Returns the current Mixer configuration
// @Tags core
// @Produce json
// @Success 200 {object} config.MixerConfig
// @Router /config [get]
func (s *Server) handleConfig(w http.ResponseWriter, r *http.Request) {
	if s.cfg == nil {
		http.Error(w, "Config not available", http.StatusNotFound)
		return
	}
	public := *s.cfg
	public.Snake.URL = redactNATSURLUserInfo(public.Snake.URL)
	_ = json.NewEncoder(w).Encode(&public)
}

// redactNATSURLUserInfo removes credentials from every server in a NATS URL
// list before the configuration is returned by the unauthenticated API.
func redactNATSURLUserInfo(raw string) string {
	servers := strings.Split(raw, ",")
	for i, server := range servers {
		parsed, err := url.Parse(strings.TrimSpace(server))
		if err != nil || parsed.User == nil {
			continue
		}
		parsed.User = nil
		servers[i] = parsed.String()
	}
	return strings.Join(servers, ",")
}

// handleRacks godoc
// @Summary List Racks
// @Description Returns a list of all known Racks
// @Tags registry
// @Produce json
// @Param status query string false "Filter by status (active, pending, offline)"
// @Success 200 {array} api.RackResponse
// @Router /racks [get]
// @externalDocs.description Node Architecture
// @externalDocs.url https://fluxrig.org/docs/architecture/nodes
func (s *Server) handleRacks(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		status := r.URL.Query().Get("status")
		list, err := s.reg.List(r.Context(), status)
		if err != nil {
			http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
			return
		}
		// Marshal before writing: an encode failure after the header is sent
		// answers 200 with an empty body, which reads as "no Racks".
		body, err := json.Marshal(list)
		if err != nil {
			http.Error(w, "encode rack list: "+err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(append(body, '\n'))
		return
	}
	// POST: Manual Registration (if needed)
	http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
}

// handleRackRemove godoc
// @Summary Remove a Rack
// @Description Removes a Rack from the registry. The Rack is named by its machine ID or by its name. The same handler as the other Rack actions answers it, so the removal is recorded in the audit trail as "rack.remove".
// @Tags registry
// @Produce json
// @Param id path string true "Rack machine ID or name"
// @Success 200 {object} ActionResponse
// @Failure 404 {string} string "Rack not found"
// @Router /racks/{id} [delete]
func (s *Server) handleRackRemove(w http.ResponseWriter, r *http.Request) {
	s.handleRackAction(w, r)
}

// handleRackAction godoc
// @Summary Rack Actions
// @Description Perform actions on Racks (Approve, Suspend, Activate, Remove, Log-Level). Note: This single endpoint handles multiple actions for simplicity in this Alpha version.
// @Tags registry
// @Accept json
// @Produce json
// @Param id path string true "Rack ID"
// @Param action path string false "Action (approve, suspend, activate)"
// @Param body body ApproveRequest false "Approve Request Body"
// @Success 200 {object} ActionResponse
// @Router /racks/{id}/{action} [post]
func (s *Server) handleRackAction(w http.ResponseWriter, r *http.Request) {
	idStr := r.PathValue("id")
	action := r.PathValue("action")

	// One audit record per successful action, whichever branch answers. The
	// recorder keeps the emitted event tied to the response the caller got.
	rec := &statusRecorder{ResponseWriter: w}
	w = rec
	defer func() {
		if rec.status != 0 && (rec.status < 200 || rec.status > 299) {
			return
		}
		name := action
		if name == "" {
			name = "remove"
		}
		s.emit(r.Context(), record.Event{Action: "rack." + name,
			Object: idStr, Attrs: map[string]string{"rack_id": idStr}})
	}()

	id, err := uuid.Parse(idStr)
	// If not a valid UUID, we'll try to use it as a Name in some actions (like DELETE)
	isUUID := err == nil

	// Handle DELETE /racks/{id} (where id could be Name)
	if r.Method == http.MethodDelete && action == "" {
		if isUUID {
			err = s.reg.Remove(r.Context(), id)
		} else {
			err = s.reg.RemoveByName(r.Context(), idStr)
		}

		if err != nil {
			if err == registry.ErrNotFound {
				http.Error(w, "Rack not found", http.StatusNotFound)
				return
			}
			http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"removed"}`))
		return
	}

	if !isUUID {
		http.Error(w, "Invalid UUID required for this action", http.StatusBadRequest)
		return
	}

	// Handle POST /racks/{id}/{action}
	if r.Method == http.MethodPost {
		// Definition of SetLogLevelRequest
		type SetLogLevelRequest struct {
			Level string `json:"level"`
		}

		switch action {
		case "approve":
			var req ApproveRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid JSON", http.StatusBadRequest)
				return
			}

			// The status before the approval says whether the Rack becomes
			// active now. A Rack that is active already runs the scenario.
			// The name before it says where the Rack listens: an approval
			// that renames it reaches it under the name it has now.
			wasActive, listening := false, ""
			if prev, errPrev := s.reg.Get(r.Context(), id); errPrev == nil {
				wasActive, listening = prev.Status == "active", prev.Name
			}
			approvedAt := time.Now()
			rack, err := s.reg.Approve(r.Context(), id, req.Name)
			if err != nil {
				if err == registry.ErrNotFound {
					http.Error(w, "Rack not found", http.StatusNotFound)
					return
				}
				slog.Error("Approve failed", "error", err)
				http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
				return
			}
			var passportBytes []byte
			if s.signer != nil {
				rackState := pki.RackState{
					MixerID:     s.mixerID,
					MachineID:   rack.MachineID,
					Name:        rack.Name,
					Status:      rack.Status, // "active"
					Secret:      rack.Secret,
					MixerPublic: s.signer.Public,
				}
				if env, err := s.signer.Sign(&rackState); err == nil {
					if b, err := cbor.Marshal(env); err == nil {
						passportBytes = b
					}
				}
			}

			// NOTIFY RACK
			if listening == "" {
				listening = rack.Name
			}
			s.publishStatus(listening, id, "active", "approved", passportBytes)
			if !wasActive {
				s.pushActiveToApprovedRack(r.Context(), rack.Name, approvedAt)
			}
			_ = json.NewEncoder(w).Encode(rack)
			return

		case "suspend":
			if err := s.reg.UpdateStatus(r.Context(), id, "inactive"); err != nil {
				if err == registry.ErrNotFound {
					http.Error(w, "Rack not found", http.StatusNotFound)
					return
				}
				http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
				return
			}
			var passportBytes []byte
			if rack, err := s.reg.Get(r.Context(), id); err == nil && s.signer != nil {
				rackState := pki.RackState{
					MixerID:     s.mixerID,
					MachineID:   rack.MachineID,
					Name:        rack.Name,
					Status:      rack.Status, // "inactive"
					Secret:      rack.Secret,
					MixerPublic: s.signer.Public,
				}
				if env, err := s.signer.Sign(&rackState); err == nil {
					if b, err := cbor.Marshal(env); err == nil {
						passportBytes = b
					}
				}
			}

			// NOTIFY RACK
			s.publishStatus(s.rackName(r.Context(), id), id, "inactive", "suspended", passportBytes)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"suspended"}`))
			return

		case "activate":
			if err := s.reg.UpdateStatus(r.Context(), id, "active"); err != nil {
				if err == registry.ErrNotFound {
					http.Error(w, "Rack not found", http.StatusNotFound)
					return
				}
				http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
				return
			}
			var passportBytes []byte
			if rack, err := s.reg.Get(r.Context(), id); err == nil && s.signer != nil {
				rackState := pki.RackState{
					MixerID:     s.mixerID,
					MachineID:   rack.MachineID,
					Name:        rack.Name,
					Status:      rack.Status, // "active"
					Secret:      rack.Secret,
					MixerPublic: s.signer.Public,
				}
				if env, err := s.signer.Sign(&rackState); err == nil {
					if b, err := cbor.Marshal(env); err == nil {
						passportBytes = b
					}
				}
			}

			// NOTIFY RACK
			s.publishStatus(s.rackName(r.Context(), id), id, "active", "activated", passportBytes)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"activated"}`))
			return

		case "log-level":
			var req SetLogLevelRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "Invalid JSON", http.StatusBadRequest)
				return
			}

			// Validate Level
			validLevels := map[string]bool{"debug": true, "info": true, "warn": true, "error": true, "trace": true}
			if !validLevels[strings.ToLower(req.Level)] {
				http.Error(w, "Invalid Log Level", http.StatusBadRequest)
				return
			}

			// Get current rack to find status
			rack, err := s.reg.Get(r.Context(), id)
			if err != nil {
				if err == registry.ErrNotFound {
					http.Error(w, "Rack not found", http.StatusNotFound)
					return
				}
				http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
				return
			}

			// NOTIFY RACK
			s.publishStatus(rack.Name, id, rack.Status, "set_log_level:"+req.Level, nil)

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "ok", "level": req.Level})
			return

		case "shutdown":
			// Get current rack to find status
			rack, err := s.reg.Get(r.Context(), id)
			if err != nil {
				if err == registry.ErrNotFound {
					http.Error(w, "Rack not found", http.StatusNotFound)
					return
				}
				http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
				return
			}

			// NOTIFY RACK with "agent:shutdown" command
			s.publishStatus(rack.Name, id, rack.Status, "agent:shutdown", nil)

			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]string{"status": "shutdown_command_sent"})
		}
	}

	http.Error(w, "Not found", http.StatusNotFound)
}

// handleTelemetry godoc
// @Summary Query Telemetry
// @Description Query Logs or Metrics from DuckDB
// @Tags telemetry
// @Produce json
// @Param type path string true "Type of telemetry (logs, metrics)"
// @Param entity query string false "Filter by Entity Name"
// @Param min_level query string false "Filter by Level (logs only)"
// @Param since query string false "Start time (e.g. 1h, 2023-01-01T00:00:00Z)"
// @Param limit query int false "Max records (default 100)"
// @Success 200 {array} map[string]interface{}
// @Router /telemetry/{type} [get]
func (s *Server) handleTelemetry(w http.ResponseWriter, r *http.Request) {
	// /api/v1/telemetry/logs or /metrics
	path := r.PathValue("type")
	q := r.URL.Query()

	limitStr := q.Get("limit")
	limit := 100
	if limitStr != "" {
		if v, err := strconv.Atoi(limitStr); err == nil {
			limit = v
		}
	}

	parseTime := func(k string) time.Time {
		val := q.Get(k)
		if val == "" {
			return time.Time{}
		}
		// Try RFC3339
		if t, err := time.Parse(time.RFC3339, val); err == nil {
			return t
		}
		// Try Duration (relative to now)
		if d, err := time.ParseDuration(val); err == nil {
			return time.Now().Add(-d)
		}
		return time.Time{}
	}

	if path == "logs" {
		query := registry.LogQuery{
			Limit:      limit,
			MinLevel:   q.Get("min_level"),
			EntityName: q.Get("entity"),
			Since:      parseTime("since"),
			Until:      parseTime("until"),
		}

		logs, err := s.reg.QueryLogs(r.Context(), query)
		if errors.Is(err, registry.ErrTelemetryElsewhere) {
			http.Error(w, err.Error(), http.StatusNotImplemented)
			return
		}
		if err != nil {
			slog.Error("QueryLogs failed", "error", err, "query", query)
			http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
			return
		}
		if err := json.NewEncoder(w).Encode(logs); err != nil {
			slog.Error("API: Encode Logs failed", "error", err)
		}
		return
	}

	if path == "metrics" {
		query := registry.MetricQuery{
			Limit:      limit,
			Name:       q.Get("name"),
			EntityName: q.Get("entity"),
			Since:      parseTime("since"),
			Until:      parseTime("until"),
		}

		metrics, err := s.reg.QueryMetrics(r.Context(), query)
		if errors.Is(err, registry.ErrTelemetryElsewhere) {
			http.Error(w, err.Error(), http.StatusNotImplemented)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), errorStatus(err, http.StatusInternalServerError))
			return
		}
		_ = json.NewEncoder(w).Encode(metrics)
		return
	}

	http.Error(w, "Not found", http.StatusNotFound)
}

// handleEntityStats godoc
// @Summary Get Entity Stats
// @Description Returns cached metrics for a specific entity or all entities.
// @Tags telemetry
// @Produce json
// @Param id query string false "Entity ID"
// @Success 200 {object} map[string]interface{}
// @Router /entities/stats [get]
func (s *Server) handleEntityStats(w http.ResponseWriter, r *http.Request) {
	if s.metricsCache == nil {
		http.Error(w, "Metrics cache not initialized", http.StatusServiceUnavailable)
		return
	}

	idStr := r.URL.Query().Get("id")
	if idStr != "" {
		id, err := uuid.Parse(idStr)
		if err != nil {
			http.Error(w, "Invalid ID", http.StatusBadRequest)
			return
		}

		stats := s.metricsCache.GetStats(id)
		if stats == nil {
			http.Error(w, "Entity stats not found", http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(stats)
		return
	}

	// List all
	ids := s.metricsCache.GetAllStats()
	_ = json.NewEncoder(w).Encode(ids)
}

// validateGearConfigs checks the configuration of every gear of a scenario
// against the manifest of its type, the check a Rack makes when it applies the
// scenario. A scenario that does not parse is left to Import, which reports it.
// A gear type that the Mixer has no manifest for is not checked here.
func (s *Server) validateGearConfigs(data []byte) error {
	var sc registry.Scenario
	if err := yaml.Unmarshal(data, &sc); err != nil {
		return nil
	}
	var msgs []string
	for _, g := range sc.Gears {
		if err := s.gearFactory.ValidateConfig(g.Type, g.Config); err != nil {
			msgs = append(msgs, fmt.Sprintf("gear %q: %v", g.Name, err))
		}
	}
	if len(msgs) == 0 {
		return nil
	}
	return errors.New(strings.Join(msgs, "; "))
}

// handleScenarioImport godoc
// @Summary Import Scenario
// @Description Upload a YAML scenario definition to update the topology.
// @Tags scenario
// @Accept application/x-yaml
// @Produce json
// @Param dry_run query boolean false "Validate without applying"
// @Param activate query boolean false "Immediately activate after import"
// @Param body body registry.Scenario true "Scenario YAML"
// @Success 200 {object} ScenarioImportResponse
// @Success 202 {string} string "Imported and active, but not yet delivered: no target Rack was reachable"
// @Failure 400 {string} string "The scenario could not be read or failed validation"
// @Failure 409 {string} string "Imported, but not activated: a gear deploys to a name that is not an active Rack"
// @Failure 500 {string} string "Imported, but activation failed"
// @Failure 503 {string} string "No Mixer holds the write lease, or the cluster cannot answer yet: retry"
// @Router /scenario/import [post]
func (s *Server) handleScenarioImport(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	dryRunVal := r.URL.Query().Get("dry_run")
	dryRun := dryRunVal == "true" || dryRunVal == "1"

	activateVal := r.URL.Query().Get("activate")
	shouldActivate := activateVal == "true" || activateVal == "1"

	// Read Body
	// Limit size to prevent DoS
	r.Body = http.MaxBytesReader(w, r.Body, 10*1024*1024) // 10MB limit
	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Read error", http.StatusBadRequest)
		return
	}

	// The gear configs are checked here, on the import, so a misspelt option
	// is refused with a 400 that names it, and does not show up later as an
	// error in the log of a Rack. A dry run is checked the same way.
	if errCfg := s.validateGearConfigs(data); errCfg != nil {
		slog.Error("Import failed", "error", errCfg)
		http.Error(w, fmt.Sprintf("Import failed: invalid gear config: %v", errCfg), http.StatusBadRequest)
		return
	}

	name, err := s.scenarioCtrl.Import(r.Context(), data, dryRun)
	if err != nil {
		slog.Error("Import failed", "error", err)
		http.Error(w, fmt.Sprintf("Import failed: %v", err), errorStatus(err, http.StatusBadRequest))
		return
	}
	if !dryRun {
		s.emit(r.Context(), record.Event{Action: "scenario.import", Object: name})
	}

	// Activate if requested and not dry-run
	if shouldActivate && !dryRun {
		if s.activateScenario(w, r, name, name, nil, "Imported") {
			return
		}
	}

	w.WriteHeader(http.StatusOK)
	resp := ScenarioImportResponse{
		Status: "imported",
		Name:   name,
	}
	if dryRun {
		resp.Status = "validated"
	} else if shouldActivate {
		resp.Status = "imported_and_activated"
	}
	_ = json.NewEncoder(w).Encode(resp)
}

// activateScenario activates a scenario by name, and writes the answer when the
// activation did not complete: 202 when it is active but not yet delivered, and
// the error otherwise. stored is how the answer says the scenario was kept ("Imported"
// or "Stored"). object and attrs are what the audit record names. It reports
// whether it wrote an answer.
func (s *Server) activateScenario(w http.ResponseWriter, r *http.Request, name, object string, attrs map[string]string, stored string) bool {
	if err := s.scenarioCtrl.Activate(r.Context(), name); err != nil {
		if errors.Is(err, controller.ErrNoRackReached) {
			// The scenario is active; delivery to a still-disconnected Rack
			// is pending, not failed, and a Rack that enrolls afterwards
			// still gets it. Neither a client nor a server fault.
			slog.Info("Activated with no Rack currently reachable", "scenario", name, "detail", err)
			s.emit(r.Context(), record.Event{Action: "scenario.activate", Object: object, Attrs: attrs,
				Outcome: "pending_delivery", Reason: "no Rack currently reachable"})
			http.Error(w, fmt.Sprintf("%s and active, but not yet delivered: %v", stored, err), http.StatusAccepted)
			return true
		}

		// A deploy target that is not an active Rack is a state the caller can
		// fix by enrolling it, not a fault of the Mixer. A control write
		// with no lease holder is retryable, not a server fault.
		status := http.StatusInternalServerError
		if errors.Is(err, controller.ErrUnknownDeployTarget) {
			status = http.StatusConflict
		}
		status = errorStatus(err, status)
		slog.Error("Activation failed", "scenario", name, "error", err)
		http.Error(w, fmt.Sprintf("%s but activation failed: %v", stored, err), status)
		return true
	}
	s.emit(r.Context(), record.Event{Action: "scenario.activate", Object: object, Attrs: attrs})
	return false
}

// handleScenarioActive godoc
// @Summary Get Active Scenario
// @Description Returns the currently active scenario as YAML.
// @Tags scenario
// @Produce application/yaml
// @Success 200 {string} string "Scenario YAML"
// @Router /scenario/active [get]
func (s *Server) handleScenarioActive(w http.ResponseWriter, r *http.Request) {
	if s.scenarioCtrl == nil {
		http.Error(w, "Scenario controller not initialized", http.StatusServiceUnavailable)
		return
	}

	scenario := s.scenarioCtrl.GetActiveScenario()
	if scenario == nil {
		http.Error(w, "No active scenario", http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/yaml")
	w.WriteHeader(http.StatusOK)
	if err := yaml.NewEncoder(w).Encode(scenario); err != nil {
		slog.Error("Failed to encode active scenario", "error", err)
	}
}

// handleTopologyStatus godoc
// @Summary Topology Status
// @Description Returns synchronization status of the fleet
// @Tags topology
// @Produce json
// @Success 200 {object} TopologyStatusResponse
// @Router /topology/status [get]
func (s *Server) handleTopologyStatus(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Query registry for all racks
	racks, err := s.reg.List(ctx, "")
	racksTotal := 0
	if err == nil {
		racksTotal = len(racks)
	}

	// Get active scenario details
	activeVer := "unknown"
	activeScenario := "none"
	if s.scenarioCtrl != nil {
		activeVer = s.scenarioCtrl.CurrentVersion()
		activeScenario = s.scenarioCtrl.CurrentName()
	}

	status := TopologyStatusResponse{
		SyncStatus:     "synchronized",
		ActiveScenario: activeScenario,
		ActiveVer:      activeVer,
		RacksTotal:     racksTotal,
	}
	_ = json.NewEncoder(w).Encode(status)
}

// handleTopologyList godoc
// @Summary List Topology
// @Description Returns the projected topology with rack and gear details.
// @Tags topology
// @Produce json
// @Success 200 {object} map[string]interface{}
// @Router /topology/list [get]
func (s *Server) handleTopologyList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	// Query registry for all racks
	racks, err := s.reg.List(ctx, "")
	rackList := []map[string]any{}
	if err == nil {
		for _, rack := range racks {
			rackList = append(rackList, map[string]any{
				"machine_id": rack.MachineID,
				"name":       rack.Name,
				"status":     rack.Status,
				"last_seen":  rack.LastSeen,
			})
		}
	}

	// Get gears from scenario controller
	gearList := []string{}
	if s.scenarioCtrl != nil {
		scenario := s.scenarioCtrl.GetActiveScenario()
		if scenario != nil {
			for _, g := range scenario.Gears {
				gearList = append(gearList, g.Name)
			}
		}
	}

	topology := map[string]any{
		"racks": rackList,
		"gears": gearList,
	}
	_ = json.NewEncoder(w).Encode(topology)
}

// defaultApprovalPushTimeout is used when Config.API.ApprovalPushTimeout is
// unset or does not parse.
const defaultApprovalPushTimeout = 10 * time.Second

// pushActiveToApprovedRack pushes the active scenario to a Rack that an
// operator has just approved. A pending Rack is not a target of an
// activation or of the push after its enrollment, so without this it runs no
// global gear until something else pushes. The push skips a Rack that an
// activation has reached since approvedAt.
//
// The push does not take the request's cancellation: a client that
// disconnects must not stop it halfway. api.approval_push_timeout bounds it
// instead. A failed push does not undo the approval. It is logged, and the
// operator activates the scenario again to reach the Rack.
func (s *Server) pushActiveToApprovedRack(ctx context.Context, rackName string, approvedAt time.Time) {
	if s.scenarioCtrl == nil {
		return
	}
	timeout := defaultApprovalPushTimeout
	if s.cfg != nil {
		if d, err := time.ParseDuration(s.cfg.API.ApprovalPushTimeout); err == nil && d > 0 {
			timeout = d
		}
	}
	pushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	if err := s.scenarioCtrl.PushActiveToRackSince(pushCtx, rackName, approvedAt); err != nil {
		slog.Warn("failed to push the active scenario to the approved rack", "rack", rackName, "error", err)
	}
}

// rackName returns the registered name of a Rack, or "" when the registry
// cannot give it.
func (s *Server) rackName(ctx context.Context, id uuid.UUID) string {
	if rack, err := s.reg.Get(ctx, id); err == nil {
		return rack.Name
	}
	return ""
}

// publishStatus sends a Rack named name its status, a command and its passport.
func (s *Server) publishStatus(name string, id uuid.UUID, status string, cmd string, passport []byte) {
	if s.pub == nil {
		return
	}

	topic := fluxmsg.NotifySubject(name, id)

	payload := map[string]any{
		"status":   status,
		"command":  cmd,
		"passport": passport,
	}

	fm := fluxmsg.New()
	fm.FluxID = uuid.Nil
	fm.SrcGearID = uuid.Nil
	fm.Data = payload

	b, err := cbor.Marshal(fm)
	if err != nil {
		slog.Error("failed to marshal fluxmsg", "error", err)
		return
	}

	msg := message.NewMessage(watermill.NewUUID(), b)
	if err := s.pub.Publish(topic, msg); err != nil {
		slog.Error("failed to publish notification", "topic", topic, "error", err)
	} else {
		slog.Info("Notification Sent", "id", id.String(), "status", status)
	}
}

// handleWasmImport godoc
// @Summary Import Wasm Module
// @Description Securely imports, validates, and distributes a Wasm payload
// @Tags wasm
// @Accept application/octet-stream
// @Produce json
// @Param allow_unsigned query boolean false "Allow unsigned modules"
// @Param body body []byte true "Wasm binary payload"
// @Success 200 {object} catalog.WasmMetadata
// @Failure 400 {string} string "The module is refused: no trusted signature, or it fails the sandbox"
// @Failure 503 {string} string "The catalog store on the bus did not take the module: nothing was imported"
// @Router /wasm/import [post]
func (s *Server) handleWasmImport(w http.ResponseWriter, r *http.Request) {
	if s.wasmCatalog == nil {
		http.Error(w, "Wasm Catalog is not initialized", http.StatusServiceUnavailable)
		return
	}

	allowUnsignedVal := r.URL.Query().Get("allow_unsigned")
	allowUnsigned := allowUnsignedVal == "true" || allowUnsignedVal == "1"

	r.Body = http.MaxBytesReader(w, r.Body, 50*1024*1024) // 50MB limit for Wasm modules
	data, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "Failed to read Wasm payload", http.StatusBadRequest)
		return
	}

	meta, err := s.wasmCatalog.Import(r.Context(), data, allowUnsigned)
	if errors.Is(err, catalog.ErrUnavailable) {
		http.Error(w, fmt.Sprintf("Wasm import failed, nothing was imported: %v", err), http.StatusServiceUnavailable)
		return
	}
	if err != nil {
		http.Error(w, fmt.Sprintf("Wasm validation failed: %v", err), http.StatusBadRequest)
		return
	}
	s.emit(r.Context(), record.Event{Action: "wasm.import", Object: meta.Hash,
		Attrs: map[string]string{"status": meta.Status}})

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(meta)
}

// handleWasmCatalog godoc
// @Summary List Wasm Catalog
// @Description Returns the Wasm modules of the shared catalog, the same on every Mixer
// @Tags wasm
// @Produce json
// @Success 200 {array} catalog.WasmMetadata
// @Failure 503 {string} string "The catalog store on the bus is not available"
// @Router /wasm/catalog [get]
func (s *Server) handleWasmCatalog(w http.ResponseWriter, r *http.Request) {
	if s.wasmCatalog == nil {
		http.Error(w, "Wasm Catalog is not initialized", http.StatusServiceUnavailable)
		return
	}

	list, err := s.wasmCatalog.List(r.Context())
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to read Wasm catalog: %v", err), wasmErrorStatus(err))
		return
	}

	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(list)
}

// wasmErrorStatus maps a catalog error to its HTTP status.
func wasmErrorStatus(err error) int {
	switch {
	case errors.Is(err, catalog.ErrUnavailable):
		return http.StatusServiceUnavailable
	case errors.Is(err, catalog.ErrInvalidKey):
		return http.StatusBadRequest
	default:
		return http.StatusInternalServerError
	}
}

// handleWasmKeys godoc
// @Summary List trusted Wasm vendors
// @Description Returns the vendors of the shared keyring, the same on every Mixer, revoked ones included
// @Tags wasm
// @Produce json
// @Success 200 {array} catalog.TrustedKey
// @Failure 503 {string} string "The keyring store on the bus is not available"
// @Router /wasm/keys [get]
func (s *Server) handleWasmKeys(w http.ResponseWriter, r *http.Request) {
	if s.wasmCatalog == nil {
		http.Error(w, "Wasm Catalog is not initialized", http.StatusServiceUnavailable)
		return
	}
	keys, err := s.wasmCatalog.ListKeys(r.Context())
	if err != nil {
		http.Error(w, fmt.Sprintf("Failed to read the keyring: %v", err), wasmErrorStatus(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(keys)
}

// handleWasmKeyTrust godoc
// @Summary Trust a Wasm vendor
// @Description Adds the vendor's Ed25519 public key (32 raw bytes) to the shared keyring, or replaces it. Every Mixer trusts it at its next import.
// @Tags wasm
// @Accept application/octet-stream
// @Param vendor path string true "Vendor name: letters, digits, - and _"
// @Param body body []byte true "Ed25519 public key, 32 bytes"
// @Success 204
// @Failure 400 {string} string "Invalid vendor name or key"
// @Failure 503 {string} string "The keyring store on the bus is not available"
// @Router /wasm/keys/{vendor} [put]
func (s *Server) handleWasmKeyTrust(w http.ResponseWriter, r *http.Request) {
	if s.wasmCatalog == nil {
		http.Error(w, "Wasm Catalog is not initialized", http.StatusServiceUnavailable)
		return
	}
	pub, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	if err != nil {
		http.Error(w, "Failed to read the public key", http.StatusBadRequest)
		return
	}
	if err = s.wasmCatalog.TrustKey(r.Context(), r.PathValue("vendor"), pub); err != nil {
		http.Error(w, err.Error(), wasmErrorStatus(err))
		return
	}
	fingerprint := sha256.Sum256(pub)
	s.emit(r.Context(), record.Event{Action: "wasm.key.trust", Object: r.PathValue("vendor"),
		Attrs: map[string]string{"fingerprint": hex.EncodeToString(fingerprint[:])}})
	w.WriteHeader(http.StatusNoContent)
}

// handleWasmKeyRevoke godoc
// @Summary Revoke a Wasm vendor
// @Description Stops trusting the vendor on every Mixer. The vendor stays in the keyring as revoked, so a key file a Mixer still holds does not add it back.
// @Tags wasm
// @Param vendor path string true "Vendor name"
// @Success 204
// @Failure 400 {string} string "Invalid vendor name"
// @Failure 503 {string} string "The keyring store on the bus is not available"
// @Router /wasm/keys/{vendor} [delete]
func (s *Server) handleWasmKeyRevoke(w http.ResponseWriter, r *http.Request) {
	if s.wasmCatalog == nil {
		http.Error(w, "Wasm Catalog is not initialized", http.StatusServiceUnavailable)
		return
	}
	if err := s.wasmCatalog.RevokeKey(r.Context(), r.PathValue("vendor")); err != nil {
		http.Error(w, err.Error(), wasmErrorStatus(err))
		return
	}
	s.emit(r.Context(), record.Event{Action: "wasm.key.revoke", Object: r.PathValue("vendor")})
	w.WriteHeader(http.StatusNoContent)
}

// handleGears godoc
// @Summary List gear manifests
// @Description Returns the manifest catalog: every gear type this build can run, with identity, ports, and config schema
// @Tags gears
// @Produce json
// @Success 200 {array} sdk.Manifest
// @Router /gears [get]
func (s *Server) handleGears(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(s.gearFactory.Manifests())
}

// handleGearManifest godoc
// @Summary Get one gear manifest
// @Description Returns the manifest for a single gear type
// @Tags gears
// @Produce json
// @Param type path string true "Gear type (e.g. io_iso8583)"
// @Success 200 {object} sdk.Manifest
// @Failure 404 {object} map[string]string
// @Router /gears/{type} [get]
func (s *Server) handleGearManifest(w http.ResponseWriter, r *http.Request) {
	typ := r.PathValue("type")
	m, ok := s.gearFactory.Manifest(typ)
	if !ok {
		http.Error(w, fmt.Sprintf("unknown gear type %q", typ), http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(m)
}

// defaultControlConfirmTimeout is used when Config.API.ControlConfirmTimeout is
// unset or does not parse, including when handleSimControl runs against a
// Server built without a *config.MixerConfig at all (as most tests do).
const defaultControlConfirmTimeout = 2 * time.Second

// SimControlArgs represents arguments for simulator control commands
type SimControlArgs struct {
	Gear  string  `json:"gear"`
	Seed  int64   `json:"seed,omitempty"`
	TPS   float64 `json:"tps,omitempty"`
	Shape string  `json:"shape,omitempty"`
	From  float64 `json:"from,omitempty"`
	To    float64 `json:"to,omitempty"`
	Over  string  `json:"over,omitempty"`
	// RunID names the run that a start opens, for a gear that controls runs
	// (sim_load): it is used instead of the run id the gear is configured with,
	// so every start is a run of its own. Letters, digits, "-" and "_", at most 64.
	RunID string `json:"run_id,omitempty" example:"smoke-20261209-1"`
	// TestCase names the test case a start runs, instead of the active one of
	// the gear's configuration.
	TestCase string `json:"test_case,omitempty" example:"smoke"`
}

// runIDPattern is what a run id may be: it ends the NATS subject that the
// evidence of the run is filed under, so it is one token.
var runIDPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`)

// handleSimControl godoc
// @Summary Simulator control
// @Description Sends a start, stop, rate, or reset command to a named gear and waits for it to acknowledge receiving the command. The gear must be running on an enrolled Rack and subscribed to its control plane; the response reflects delivery, not that the gear finished acting on the command. A start also carries the URN and the hash of the active scenario when it is one of the content store, so a run can say what it ran against; run_id and test_case select the run and its test case on a gear that controls runs.
// @Tags control
// @Accept json
// @Produce json
// @Param action path string true "Command" Enums(start, stop, rate, reset)
// @Param body body SimControlArgs true "Target gear and, for rate/reset, its arguments"
// @Success 200 {object} map[string]string
// @Failure 400 {object} map[string]string "Invalid JSON, missing gear, or an unknown action"
// @Failure 503 {object} map[string]string "No control-plane connection, or no gear acknowledged the command"
// @Failure 500 {object} map[string]string
// @Router /control/sim/{action} [post]
func (s *Server) handleSimControl(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var args SimControlArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return
	}

	if args.Gear == "" {
		http.Error(w, "gear is required", http.StatusBadRequest)
		return
	}

	// The gear names the NATS subject the command is published on
	// ("flux.ctrl.<gear>", see ctrl.ConfirmedPublish). A separator or
	// wildcard would publish beside the named gear: to every gear, with ">" —
	// or fail to match any, with "." splitting the token. Reject those names
	// rather than remapping them: the gears subscribe under their own names,
	// so a remapped subject would acknowledge nobody and read as down.
	if strings.ContainsAny(args.Gear, ". *>") {
		http.Error(w, `gear must be one subject token, without ".", " " or wildcards ("*" and ">")`, http.StatusBadRequest)
		return
	}

	// Determine command from path
	action := r.PathValue("action")
	var cmd ctrl.Command

	switch action {
	case "start":
		cmd = ctrl.Command{
			Cmd:  ctrl.CmdSimStart,
			Args: map[string]string{"gear": args.Gear},
		}
		if args.Seed != 0 {
			cmd.Args["seed"] = fmt.Sprintf("%d", args.Seed)
		}
		if args.RunID != "" {
			if !runIDPattern.MatchString(args.RunID) {
				http.Error(w, `run_id must be letters, digits, "-" and "_", at most 64`, http.StatusBadRequest)
				return
			}
			cmd.Args[runstats.RunKey] = args.RunID
		}
		if args.TestCase != "" {
			if len(args.TestCase) > 128 {
				http.Error(w, "test_case is longer than 128 characters", http.StatusBadRequest)
				return
			}
			cmd.Args[runstats.TestCaseKey] = args.TestCase
		}
		// The scenario the run is made against, as the activation recorded it.
		if urn, hash := s.activeScenarioIdentity(r.Context()); urn != "" {
			cmd.Args[runstats.ScenarioURNKey] = urn
			cmd.Args[runstats.ScenarioHashKey] = hash
		}
	case "stop":
		cmd = ctrl.Command{
			Cmd:  ctrl.CmdSimStop,
			Args: map[string]string{"gear": args.Gear},
		}
	case "rate":
		cmd = ctrl.Command{
			Cmd:  ctrl.CmdSimRate,
			Args: map[string]string{"gear": args.Gear, "tps": fmt.Sprintf("%f", args.TPS)},
		}
		if args.Shape != "" {
			cmd.Args["shape"] = args.Shape
		}
		if args.From != 0 {
			cmd.Args["from"] = fmt.Sprintf("%f", args.From)
		}
		if args.To != 0 {
			cmd.Args["to"] = fmt.Sprintf("%f", args.To)
		}
		if args.Over != "" {
			cmd.Args["over"] = args.Over
		}
	case "reset":
		cmd = ctrl.Command{
			Cmd:  ctrl.CmdSimReset,
			Args: map[string]string{"gear": args.Gear},
		}
		if args.Seed != 0 {
			cmd.Args["seed"] = fmt.Sprintf("%d", args.Seed)
		}
	default:
		http.Error(w, "Invalid action", http.StatusBadRequest)
		return
	}

	// Publish the command through the control plane and wait for a gear to
	// acknowledge it, rather than trusting NATS having accepted the publish:
	// with nobody subscribed, or a subscriber whose queue was already full,
	// the old fire-and-forget publish still reported 200.
	if s.ctrlNC == nil {
		http.Error(w, "Control plane not available", http.StatusServiceUnavailable)
		return
	}

	confirmTimeout := defaultControlConfirmTimeout
	if s.cfg != nil {
		if d, parseErr := time.ParseDuration(s.cfg.API.ControlConfirmTimeout); parseErr == nil && d > 0 {
			confirmTimeout = d
		}
	}
	confirmCtx, cancel := context.WithTimeout(r.Context(), confirmTimeout)
	defer cancel()

	if err := ctrl.ConfirmedPublish(confirmCtx, s.ctrlNC, args.Gear, cmd); err != nil {
		if errors.Is(err, ctrl.ErrNoAck) {
			slog.Warn("control command not acknowledged by any gear", "gear", args.Gear, "action", action, "error", err)
			http.Error(w, fmt.Sprintf("no gear named %q acknowledged the command", args.Gear), http.StatusServiceUnavailable)
			return
		}
		slog.Error("failed to publish control command", "gear", args.Gear, "action", action, "error", err)
		http.Error(w, "Failed to publish command", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	status := "ok"
	switch action {
	case "start":
		status = "started"
	case "stop":
		status = "stopped"
	case "rate":
		status = "rate_changed"
	case "reset":
		status = "reset"
	}
	_ = json.NewEncoder(w).Encode(map[string]string{"status": status})
}
