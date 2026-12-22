// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// Defaults for api.tap_timeout and api.tap_ttl, used when the configuration
// does not give a positive duration.
const (
	defaultTapTimeout = 2 * time.Second
	defaultTapTTL     = 2 * time.Minute
)

// TapOpenRequest opens or renews a tap.
type TapOpenRequest struct {
	// TTL is how long the tap lives without a renewal. Empty takes api.tap_ttl.
	// The Rack caps it at its rack.tap.max_ttl.
	TTL string `json:"ttl,omitempty" example:"2m"`
	// Clear asks for values that are not masked. The Rack refuses it unless
	// its rack.tap.allow_clear is on. Absent, a renewal leaves the tap clear
	// or masked as it is, and a new tap is masked.
	Clear *bool `json:"clear,omitempty" example:"false"`
	// Keep is how long the Mixer keeps each record of the tap. Empty leaves
	// the keep of an open tap as it is, and a new tap keeps nothing. "0s"
	// stops the keep. The Mixer caps it at tap.store.max_keep, and refuses it
	// when tap.store.enabled is off. The records are kept masked unless
	// tap.store.keep_clear is on.
	Keep string `json:"keep,omitempty" example:"1h"`
	// Viewer names who holds the tap open, so the Rack counts the viewers of
	// a port and a close that names one ends only its part. At most 64
	// characters.
	Viewer string `json:"viewer,omitempty" example:"studio-3f2a"`
}

// maxTapViewer bounds the name of a viewer.
const maxTapViewer = 64

// TapResponse lists the taps that one request opened, renewed or found open.
type TapResponse struct {
	// Rack is the name of the Rack that answered.
	Rack string `json:"rack" example:"rack-01"`
	// Subject is where the records of the opened tap arrive. Empty for a list
	// and for a close.
	Subject string     `json:"subject,omitempty" example:"flux.tap.rack-01.decode-request.in"`
	Taps    []tap.Open `json:"taps"`
}

// TapRefusal says why the Rack refused a tap request.
type TapRefusal struct {
	// Code is one of bad_request, unknown_rack, unknown_gear, unknown_port,
	// clear_not_allowed, keep_not_allowed.
	Code  string `json:"code" example:"unknown_port"`
	Error string `json:"error" example:"gear \"router\" has no port \"reply\""`
}

// handleTapOpen godoc
// @Summary Open or renew a tap
// @Description Asks a Rack to copy each message that crosses one port of a gear to flux.tap.<rack>.<gear>.<port>, for a time to live. Any port can be tapped. A request for a tap that is open renews it. A gear that knows the spec of its messages, such as codec_iso8583, gives the fields, masked by the spec unless the request asks for clear values and the Rack's rack.tap.allow_clear is on. Any other gear gives the identity, the path and the metadata of each message, and its payload only when the tap is clear. With a keep, the Mixer also stores each record for that long, masked unless tap.store.keep_clear is on. A renewal without a keep leaves the keep as it is, and one without clear leaves the tap clear or masked as it is. The audit trail records an opening, and a renewal that changes the keep, not a plain renewal.
// @Tags taps
// @Accept json
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Param gear path string true "Gear name in the running scenario"
// @Param port path string true "Port of the gear, such as in or out"
// @Param body body TapOpenRequest false "Time to live and clear values"
// @Success 200 {object} TapResponse
// @Failure 400 {object} TapRefusal "Invalid body or time to live"
// @Failure 403 {object} TapRefusal "The Rack does not allow clear taps, or the Mixer does not store tap records"
// @Failure 404 {object} TapRefusal "No such Rack, no such gear on it, or no such port on the gear"
// @Failure 503 {string} string "No control-plane connection"
// @Failure 504 {string} string "The Rack did not answer within api.tap_timeout"
// @Router /racks/{rack}/gears/{gear}/ports/{port}/tap [post]
func (s *Server) handleTapOpen(w http.ResponseWriter, r *http.Request) {
	var body TapOpenRequest
	if r.ContentLength != 0 {
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeTapRefusal(w, http.StatusBadRequest, tap.CodeBadRequest, "invalid JSON")
			return
		}
	}
	ttl := tapDuration(s.tapTTLSetting(), defaultTapTTL)
	if body.TTL != "" {
		d, err := time.ParseDuration(body.TTL)
		if err != nil || d <= 0 {
			writeTapRefusal(w, http.StatusBadRequest, tap.CodeBadRequest, fmt.Sprintf("ttl must be a positive duration, got %q", body.TTL))
			return
		}
		ttl = d
	}
	keep, refusal := s.tapKeep(body.Keep)
	if refusal != nil {
		status := http.StatusBadRequest
		if refusal.Code == tap.CodeKeepNotAllowed {
			status = http.StatusForbidden
		}
		writeTapRefusal(w, status, refusal.Code, refusal.Error)
		return
	}
	keepClear := keep > 0 && s.cfg != nil && s.cfg.Tap.Store.KeepClear
	if len(body.Viewer) > maxTapViewer {
		writeTapRefusal(w, http.StatusBadRequest, tap.CodeBadRequest, fmt.Sprintf("a viewer is named in at most %d characters", maxTapViewer))
		return
	}
	gear, port := r.PathValue("gear"), r.PathValue("port")
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	reply, ok := s.tapRequest(r.Context(), w, rack, tap.Request{
		Op: tap.OpOpen, Gear: gear, Port: port, TTLMillis: ttl.Milliseconds(), Clear: body.Clear != nil && *body.Clear, ClearSet: body.Clear != nil,
		KeepMillis: keep.Milliseconds(), KeepClear: keepClear, KeepSet: body.Keep != "", Viewer: body.Viewer,
	})
	if !ok {
		return
	}
	for _, t := range reply.Taps {
		if t.Renewed {
			continue
		}
		attrs := map[string]string{
			"rack": rack, "gear": t.Gear, "port": t.Port, "clear": strconv.FormatBool(t.Clear), "expires": t.Expires.UTC().Format(time.RFC3339),
		}
		if t.KeepMillis > 0 {
			attrs["keep"] = (time.Duration(t.KeepMillis) * time.Millisecond).String()
			attrs["keep_clear"] = strconv.FormatBool(keepClear)
		}
		s.emit(r.Context(), record.Event{Action: "rack.tap.open", Object: rack + "/" + t.Gear + "/" + t.Port, Attrs: attrs})
	}
	writeTapResponse(w, TapResponse{Rack: rack, Subject: tap.Subject(rack, gear, port), Taps: reply.Taps})
}

// handleTapClose godoc
// @Summary Close a tap
// @Description Asks a Rack to stop copying the messages of one port. Closing a tap that is not open succeeds. A tap that the scenario declares stays open: the close ends only what the viewers asked of it. With viewer, the close ends only that viewer's part, and the tap stays open while another viewer holds it: the answer lists it then. The audit trail records a close that ended the viewers' tap.
// @Tags taps
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Param gear path string true "Gear name in the running scenario"
// @Param port path string true "Port of the gear"
// @Param viewer query string false "The viewer that leaves"
// @Success 200 {object} TapResponse
// @Failure 404 {object} TapRefusal "No such Rack"
// @Failure 503 {string} string "No control-plane connection"
// @Failure 504 {string} string "The Rack did not answer within api.tap_timeout"
// @Router /racks/{rack}/gears/{gear}/ports/{port}/tap [delete]
func (s *Server) handleTapClose(w http.ResponseWriter, r *http.Request) {
	gear, port := r.PathValue("gear"), r.PathValue("port")
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	viewer := r.URL.Query().Get("viewer")
	if len(viewer) > maxTapViewer {
		writeTapRefusal(w, http.StatusBadRequest, tap.CodeBadRequest, fmt.Sprintf("a viewer is named in at most %d characters", maxTapViewer))
		return
	}
	reply, ok := s.tapRequest(r.Context(), w, rack, tap.Request{Op: tap.OpClose, Gear: gear, Port: port, Viewer: viewer})
	if !ok {
		return
	}
	if len(reply.Taps) > 0 {
		// Another viewer holds the tap: only this one's part ended.
		writeTapResponse(w, TapResponse{Rack: rack, Taps: reply.Taps})
		return
	}
	attrs := map[string]string{"rack": rack, "gear": gear, "port": port}
	if viewer != "" {
		attrs["viewer"] = viewer
	}
	s.emit(r.Context(), record.Event{Action: "rack.tap.close", Object: rack + "/" + gear + "/" + port, Attrs: attrs})
	writeTapResponse(w, TapResponse{Rack: rack, Taps: []tap.Open{}})
}

// handleTapList godoc
// @Summary List the open taps of a Rack
// @Description Asks a Rack which of its ports are tapped now, with the expiry of each tap and whether it carries clear values.
// @Tags taps
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Success 200 {object} TapResponse
// @Failure 404 {object} TapRefusal "No such Rack"
// @Failure 503 {string} string "No control-plane connection"
// @Failure 504 {string} string "The Rack did not answer within api.tap_timeout"
// @Router /racks/{rack}/taps [get]
func (s *Server) handleTapList(w http.ResponseWriter, r *http.Request) {
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	reply, ok := s.tapRequest(r.Context(), w, rack, tap.Request{Op: tap.OpList})
	if !ok {
		return
	}
	taps := reply.Taps
	if taps == nil {
		taps = []tap.Open{}
	}
	writeTapResponse(w, TapResponse{Rack: rack, Taps: taps})
}

// tapRack names the Rack of the request path, given by name or machine ID. It
// answers 404 itself when the registry does not know the Rack.
func (s *Server) tapRack(w http.ResponseWriter, r *http.Request) (string, bool) {
	ref := r.PathValue("rack")
	if id, err := uuid.Parse(ref); err == nil {
		rack, errGet := s.reg.Get(r.Context(), id)
		if errGet == nil {
			return rack.Name, true
		}
		if !errors.Is(errGet, registry.ErrNotFound) {
			s.writeError(w, errGet, errGet.Error(), errorStatus(errGet, http.StatusInternalServerError))
			return "", false
		}
	} else {
		racks, errList := s.reg.List(r.Context(), "")
		if errList != nil {
			s.writeError(w, errList, errList.Error(), errorStatus(errList, http.StatusInternalServerError))
			return "", false
		}
		for _, rack := range racks {
			if rack.Name == ref {
				return rack.Name, true
			}
		}
	}
	writeTapRefusal(w, http.StatusNotFound, "unknown_rack", fmt.Sprintf("no Rack named %q", ref))
	return "", false
}

// tapRequest sends req to the Rack and waits for its reply. It answers the
// HTTP request itself when the Rack does not answer or refuses.
func (s *Server) tapRequest(ctx context.Context, w http.ResponseWriter, rack string, req tap.Request) (tap.Reply, bool) {
	if s.ctrlNC == nil {
		http.Error(w, "Control plane not available", http.StatusServiceUnavailable)
		return tap.Reply{}, false
	}
	data, err := json.Marshal(req)
	if err != nil {
		http.Error(w, "Failed to encode the tap request", http.StatusInternalServerError)
		return tap.Reply{}, false
	}
	reqCtx, cancel := context.WithTimeout(ctx, tapDuration(s.tapTimeoutSetting(), defaultTapTimeout))
	defer cancel()
	msg, err := s.ctrlNC.RequestWithContext(reqCtx, tap.CtrlSubject(rack), data)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) {
			// The Rack is not connected: after a restart of the Mixer, the
			// sessions of Studio renew their taps before the Racks are back.
			// The registry shows a Rack that is away, so this is no warning.
			slog.Debug("tap: the Rack is not connected", "rack", rack, "op", req.Op, "gear", req.Gear, "port", req.Port)
			http.Error(w, fmt.Sprintf("Rack %q did not answer the tap request", rack), http.StatusGatewayTimeout)
			return tap.Reply{}, false
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) {
			slog.Warn("tap: the Rack did not answer", "rack", rack, "op", req.Op, "gear", req.Gear, "port", req.Port, "error", err)
			http.Error(w, fmt.Sprintf("Rack %q did not answer the tap request", rack), http.StatusGatewayTimeout)
			return tap.Reply{}, false
		}
		slog.Error("tap: the request failed", "rack", rack, "op", req.Op, "gear", req.Gear, "port", req.Port, "error", err)
		http.Error(w, "Failed to send the tap request", http.StatusInternalServerError)
		return tap.Reply{}, false
	}
	var reply tap.Reply
	if err := json.Unmarshal(msg.Data, &reply); err != nil {
		http.Error(w, fmt.Sprintf("Rack %q gave a reply that does not decode", rack), http.StatusBadGateway)
		return tap.Reply{}, false
	}
	if !reply.OK {
		writeTapRefusal(w, tapRefusalStatus(reply.Code), reply.Code, reply.Error)
		return tap.Reply{}, false
	}
	return reply, true
}

// tapRefusalStatus maps a refusal code of the Rack to an HTTP status.
func tapRefusalStatus(code string) int {
	switch code {
	case tap.CodeUnknownGear, tap.CodeUnknownPort:
		return http.StatusNotFound
	case tap.CodeClearNotAllowed:
		return http.StatusForbidden
	default:
		return http.StatusBadRequest
	}
}

func (s *Server) tapTimeoutSetting() string {
	if s.cfg == nil {
		return ""
	}
	return s.cfg.API.TapTimeout
}

// tapKeep reads the keep a tap asks for: zero for none, capped at
// tap.store.max_keep. A keep is refused when the Mixer does not store tap
// records.
func (s *Server) tapKeep(raw string) (time.Duration, *TapRefusal) {
	if raw == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		return 0, &TapRefusal{Code: tap.CodeBadRequest, Error: fmt.Sprintf("keep must be a duration that is not negative, got %q", raw)}
	}
	if d == 0 {
		return 0, nil
	}
	if s.cfg == nil || !s.cfg.Tap.Store.Enabled {
		return 0, &TapRefusal{Code: tap.CodeKeepNotAllowed, Error: "this Mixer does not store tap records: tap.store.enabled is off"}
	}
	if limit := s.cfg.Tap.Store.KeepLimit(); limit > 0 && d > limit {
		d = limit
	}
	return d, nil
}

func (s *Server) tapTTLSetting() string {
	if s.cfg == nil {
		return ""
	}
	return s.cfg.API.TapTTL
}

// tapDuration parses a duration setting, and takes def when it is empty, does
// not parse or is not positive.
func tapDuration(setting string, def time.Duration) time.Duration {
	if d, err := time.ParseDuration(setting); err == nil && d > 0 {
		return d
	}
	return def
}

func writeTapResponse(w http.ResponseWriter, resp TapResponse) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func writeTapRefusal(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(TapRefusal{Code: code, Error: msg})
}
