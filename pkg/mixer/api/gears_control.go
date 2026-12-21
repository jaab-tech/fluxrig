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
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go"

	"github.com/jaab-tech/fluxrig/pkg/gearctl"
)

// gearCtlTimeout bounds a pause, a resume, a restart or an injection on the
// Rack: a pause waits for the messages the gear is processing, and a resume
// starts the gear again. A list uses api.tap_timeout.
const gearCtlTimeout = 30 * time.Second

// maxInjectBody bounds the body of an injection when mixer.max_payload_size is
// not set.
const maxInjectBody = 1 << 20

// GearsResponse is the state of the gears of a Rack: every gear for a list,
// the one changed for an action.
type GearsResponse struct {
	Rack  string         `json:"rack" example:"rack-switch"`
	Gears []gearctl.Gear `json:"gears"`
}

// GearActionRequest is the optional body of a pause or a restart.
type GearActionRequest struct {
	Reason string `json:"reason,omitempty" example:"the issuer asked for a quiet hour"`
}

// InjectRequest is a message to hand to an input port. Give the payload as
// base64 (payload), hex (payload_hex) or text (payload_text), at most one of
// them. Data are fields for a gear that reads decoded messages.
type InjectRequest struct {
	Payload     []byte            `json:"payload,omitempty" swaggertype:"string" format:"base64"`
	PayloadHex  string            `json:"payload_hex,omitempty" example:"0800822000000000000004000000000000001220103000000001"`
	PayloadText string            `json:"payload_text,omitempty"`
	Data        map[string]any    `json:"data,omitempty"`
	Metadata    map[string]string `json:"metadata,omitempty"`
}

// InjectResponse names the message the Rack made.
type InjectResponse struct {
	Rack   string `json:"rack" example:"rack-switch"`
	Gear   string `json:"gear" example:"encode-request"`
	Port   string `json:"port" example:"in"`
	FluxID string `json:"flux_id" example:"019b3c2a-7d10-7c4e-9a51-2f0c8e6d1b77"`
}

// GearRefusal is why a Rack refused a gear request. Gear is the state of the
// gear when the request changed something before it failed: a resume that left
// the gear paused.
type GearRefusal struct {
	Code  string        `json:"code" example:"unknown_gear"`
	Error string        `json:"error"`
	Gear  *gearctl.Gear `json:"gear,omitempty"`
	// FluxID names an injected message that the gear refused.
	FluxID string `json:"flux_id,omitempty"`
}

// handleGearList godoc
// @Summary List the gears of a Rack
// @Description Asks a Rack for the gears of its running scenario: whether each runs or is paused, who paused or restarted it, when and why, and the ports a message can be injected into.
// @Tags gears
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Success 200 {object} GearsResponse
// @Failure 404 {object} TapRefusal "No such Rack"
// @Failure 503 {string} string "No control-plane connection"
// @Failure 504 {string} string "The Rack did not answer within api.tap_timeout"
// @Router /racks/{rack}/gears [get]
func (s *Server) handleGearList(w http.ResponseWriter, r *http.Request) {
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	reply, ok := s.gearRequest(r.Context(), w, rack, gearctl.Request{Op: gearctl.OpList}, tapDuration(s.tapTimeoutSetting(), defaultTapTimeout))
	if !ok {
		return
	}
	gears := reply.Gears
	if gears == nil {
		gears = []gearctl.Gear{}
	}
	writeJSON(w, http.StatusOK, GearsResponse{Rack: rack, Gears: gears})
}

// handleGearAction godoc
// @Summary Pause, resume or restart a gear
// @Description pause stops the gear. The bus wires into it stop taking messages, which wait in the stream. What the wires inside the Rack bring waits in the lane, and a sender that finds the lane full fails after its send timeout. resume starts a new instance of the gear with the configuration of the scenario, and what waited reaches it. restart does both in one step. What a gear keeps only in memory does not survive. A pause of a paused gear and a resume of a running one change nothing. Each request is recorded in the audit trail before it is sent, and its outcome after.
// @Tags gears
// @Accept json
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Param gear path string true "Gear name"
// @Param action path string true "pause, resume or restart"
// @Param body body GearActionRequest false "Why"
// @Success 200 {object} GearsResponse
// @Failure 400 {string} string "An unknown action, or a body that does not decode"
// @Failure 404 {object} GearRefusal "No such Rack or gear"
// @Failure 500 {object} GearRefusal "The gear did not start again: it stays paused"
// @Failure 503 {string} string "No control-plane connection, or the audit trail cannot record the request"
// @Failure 504 {string} string "The Rack did not answer"
// @Router /racks/{rack}/gears/{gear}/{action} [post]
func (s *Server) handleGearAction(w http.ResponseWriter, r *http.Request) {
	op, ok := gearctl.ParseOp(r.PathValue("action"))
	if !ok {
		http.Error(w, fmt.Sprintf("unknown action %q: pause, resume or restart", r.PathValue("action")), http.StatusBadRequest)
		return
	}
	var body GearActionRequest
	raw, err := io.ReadAll(io.LimitReader(r.Body, 8<<10))
	if err != nil {
		http.Error(w, "the body could not be read", http.StatusBadRequest)
		return
	}
	if strings.TrimSpace(string(raw)) != "" {
		if errDecode := json.Unmarshal(raw, &body); errDecode != nil {
			http.Error(w, fmt.Sprintf("the body does not decode: %v", errDecode), http.StatusBadRequest)
			return
		}
	}
	body.Reason = strings.TrimSpace(body.Reason)
	if utf8.RuneCountInString(body.Reason) > maxRetireReason {
		http.Error(w, fmt.Sprintf("the reason is longer than %d characters", maxRetireReason), http.StatusBadRequest)
		return
	}
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	gear := r.PathValue("gear")
	attrs := map[string]string{"rack": rack, "gear": gear}
	if body.Reason != "" {
		attrs["reason"] = body.Reason
	}
	finish, err := s.auditAttemptOf(r.Context(), "management", "rack.gear."+string(op), rack+"/"+gear, withSessionAttrs(r.Context(), attrs))
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	reply, ok := s.gearRequest(r.Context(), w, rack, gearctl.Request{Op: op, Gear: gear, By: actorOf(r.Context()), Reason: body.Reason}, gearCtlTimeout)
	if !ok {
		finish(errors.New("refused or not answered"))
		return
	}
	finish(nil)
	writeJSON(w, http.StatusOK, GearsResponse{Rack: rack, Gears: reply.Gears})
}

// handleGearInject godoc
// @Summary Inject a message into a gear
// @Description Hands one message to an input port of a gear, by the path a wire delivers on: the hop, the tap and the metrics of the port. The answer comes once the gear has processed it. The message carries the metadata flux.injected and flux.injected_by. The ports a gear takes a message on are listed by GET /racks/{rack}/gears. The audit trail records the request before it is sent, with the size and the SHA-256 of the payload, and its outcome after.
// @Tags gears
// @Accept json
// @Produce json
// @Param rack path string true "Rack name or machine ID"
// @Param gear path string true "Gear name"
// @Param port path string true "Input port"
// @Param body body InjectRequest true "The message"
// @Success 200 {object} InjectResponse
// @Failure 400 {string} string "A body that does not decode, or two payloads"
// @Failure 404 {object} GearRefusal "No such Rack, gear or port"
// @Failure 409 {object} GearRefusal "The gear is paused"
// @Failure 413 {string} string "The body is larger than mixer.max_payload_size"
// @Failure 422 {object} GearRefusal "The gear refused the message"
// @Failure 503 {string} string "No control-plane connection, or the audit trail cannot record the request"
// @Failure 504 {string} string "The Rack did not answer"
// @Router /racks/{rack}/gears/{gear}/ports/{port}/inject [post]
func (s *Server) handleGearInject(w http.ResponseWriter, r *http.Request) {
	limit := int64(maxInjectBody)
	if s.cfg != nil && s.cfg.Mixer.MaxPayloadSize > 0 {
		limit = int64(s.cfg.Mixer.MaxPayloadSize)
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		http.Error(w, "the body could not be read", http.StatusBadRequest)
		return
	}
	if int64(len(raw)) > limit {
		http.Error(w, fmt.Sprintf("the body is larger than %d bytes", limit), http.StatusRequestEntityTooLarge)
		return
	}
	var body InjectRequest
	if errDecode := json.Unmarshal(raw, &body); errDecode != nil {
		http.Error(w, fmt.Sprintf("the body does not decode: %v", errDecode), http.StatusBadRequest)
		return
	}
	payload, err := injectPayload(body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	rack, ok := s.tapRack(w, r)
	if !ok {
		return
	}
	gear, port := r.PathValue("gear"), r.PathValue("port")
	sum := sha256.Sum256(payload)
	attrs := map[string]string{
		"rack": rack, "gear": gear, "port": port,
		"size": strconv.Itoa(len(payload)), "sha256": hex.EncodeToString(sum[:]),
	}
	finish, err := s.auditAttemptOf(r.Context(), "management", "rack.gear.inject", rack+"/"+gear+"/"+port, withSessionAttrs(r.Context(), attrs))
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	req := gearctl.Request{Op: gearctl.OpInject, Gear: gear, Port: port, By: actorOf(r.Context()),
		Payload: payload, Data: body.Data, Metadata: body.Metadata}
	reply, ok := s.gearRequest(r.Context(), w, rack, req, gearCtlTimeout)
	if !ok {
		finish(errors.New("refused or not answered"))
		return
	}
	finish(nil)
	writeJSON(w, http.StatusOK, InjectResponse{Rack: rack, Gear: gear, Port: port, FluxID: reply.FluxID})
}

// injectPayload reads the one payload of an injection, which may be empty.
func injectPayload(body InjectRequest) ([]byte, error) {
	given := 0
	for _, set := range []bool{len(body.Payload) > 0, body.PayloadHex != "", body.PayloadText != ""} {
		if set {
			given++
		}
	}
	if given > 1 {
		return nil, errors.New("give the payload once: payload, payload_hex or payload_text")
	}
	switch {
	case body.PayloadHex != "":
		clean := strings.Map(func(r rune) rune {
			if r == ' ' || r == '\n' || r == '\t' || r == '\r' {
				return -1
			}
			return r
		}, body.PayloadHex)
		b, err := hex.DecodeString(clean)
		if err != nil {
			return nil, fmt.Errorf("payload_hex is not hex: %w", err)
		}
		return b, nil
	case body.PayloadText != "":
		return []byte(body.PayloadText), nil
	}
	return body.Payload, nil
}

// gearRequest sends req to the Rack and waits up to timeout for its reply. It
// answers the HTTP request itself when the Rack does not answer or refuses.
func (s *Server) gearRequest(ctx context.Context, w http.ResponseWriter, rack string, req gearctl.Request, timeout time.Duration) (gearctl.Reply, bool) {
	if s.ctrlNC == nil {
		http.Error(w, "Control plane not available", http.StatusServiceUnavailable)
		return gearctl.Reply{}, false
	}
	data, err := json.Marshal(req)
	if err != nil {
		http.Error(w, "Failed to encode the gear request", http.StatusInternalServerError)
		return gearctl.Reply{}, false
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	msg, err := s.ctrlNC.RequestWithContext(reqCtx, gearctl.CtrlSubject(rack), data)
	if err != nil {
		if errors.Is(err, nats.ErrNoResponders) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) {
			slog.Warn("gearctl: the Rack did not answer", "rack", rack, "op", req.Op, "gear", req.Gear, "error", err)
			http.Error(w, fmt.Sprintf("Rack %q did not answer the gear request", rack), http.StatusGatewayTimeout)
			return gearctl.Reply{}, false
		}
		slog.Error("gearctl: the request failed", "rack", rack, "op", req.Op, "gear", req.Gear, "error", err)
		http.Error(w, "Failed to send the gear request", http.StatusInternalServerError)
		return gearctl.Reply{}, false
	}
	var reply gearctl.Reply
	if err := json.Unmarshal(msg.Data, &reply); err != nil {
		http.Error(w, fmt.Sprintf("Rack %q gave a reply that does not decode", rack), http.StatusBadGateway)
		return gearctl.Reply{}, false
	}
	if !reply.OK {
		ref := GearRefusal{Code: reply.Code, Error: reply.Error, FluxID: reply.FluxID}
		if len(reply.Gears) == 1 {
			ref.Gear = &reply.Gears[0]
		}
		writeJSON(w, gearRefusalStatus(reply.Code), ref)
		return gearctl.Reply{}, false
	}
	return reply, true
}

// gearRefusalStatus maps a refusal code of the Rack to an HTTP status.
func gearRefusalStatus(code string) int {
	switch code {
	case gearctl.CodeUnknownGear, gearctl.CodeUnknownPort:
		return http.StatusNotFound
	case gearctl.CodePaused:
		return http.StatusConflict
	case gearctl.CodeProcessFailed:
		return http.StatusUnprocessableEntity
	case gearctl.CodeStartFailed:
		return http.StatusInternalServerError
	default:
		return http.StatusBadRequest
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
