// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/gearctl"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/snake"
)

type gearFixture struct {
	handler http.Handler
	events  *capturePub
	mu      sync.Mutex
	got     []gearctl.Request
}

func (f *gearFixture) requests() []gearctl.Request {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]gearctl.Request(nil), f.got...)
}

// newGearFixture starts NATS, a Rack rack-1 that answers gear requests with
// answer, and a Mixer API that knows rack-1.
func newGearFixture(t *testing.T, answer func(gearctl.Request) gearctl.Reply) *gearFixture {
	t.Helper()
	ns, err := snake.NewServer(context.Background(), snake.Config{Port: -1, ClusterName: "gear-api-test", StoreDir: t.TempDir()})
	require.NoError(t, err)
	t.Cleanup(ns.Shutdown)
	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	f := &gearFixture{events: &capturePub{}}
	if answer != nil {
		sub, errSub := nc.Subscribe(gearctl.CtrlSubject("rack-1"), func(m *nats.Msg) {
			var req gearctl.Request
			_ = json.Unmarshal(m.Data, &req)
			f.mu.Lock()
			f.got = append(f.got, req)
			f.mu.Unlock()
			data, _ := json.Marshal(answer(req))
			_ = m.Respond(data)
		})
		require.NoError(t, errSub)
		t.Cleanup(func() { _ = sub.Unsubscribe() })
	}
	reg := &MockRegistry{ListFunc: func(context.Context, string) ([]*registry.Rack, error) {
		return []*registry.Rack{{MachineID: uuid.MustParse("00000000-0000-0000-0000-000000000001"), Name: "rack-1", Status: "active"}}, nil
	}}
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = tapTestToken
	cfg.API.TapTimeout = "300ms"
	srv := NewServer(reg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nc)
	srv.records = &record.Emitter{Pub: f.events, Subject: "flux.record.mixer"}
	f.handler = srv.Handler()
	return f
}

func (f *gearFixture) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tapTestToken)
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

func gearReplyFor(req gearctl.Request) gearctl.Reply {
	switch {
	case req.Gear == "nothing":
		return gearctl.Reply{Code: gearctl.CodeUnknownGear, Error: "no gear"}
	case req.Gear == "broken":
		return gearctl.Reply{Code: gearctl.CodeStartFailed, Error: "init failed",
			Gears: []gearctl.Gear{{Gear: "broken", State: gearctl.StatePaused, Error: "init failed"}}}
	case req.Op == gearctl.OpList:
		return gearctl.Reply{OK: true, Gears: []gearctl.Gear{{Gear: "codec", State: gearctl.StateRunning, Inputs: []string{"in"}}}}
	case req.Op == gearctl.OpInject:
		return gearctl.Reply{OK: true, FluxID: "019b3c2a-7d10-7c4e-9a51-2f0c8e6d1b77"}
	}
	return gearctl.Reply{OK: true, Gears: []gearctl.Gear{{Gear: req.Gear, State: gearctl.StatePaused, By: req.By, Reason: req.Reason}}}
}

// A pause reaches the Rack with who asked and why, and the trail records the
// request and its outcome.
func TestGearAPIPausesAGear(t *testing.T) {
	f := newGearFixture(t, gearReplyFor)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/pause", `{"reason":"quiet hour"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp GearsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Len(t, resp.Gears, 1)
	require.Equal(t, gearctl.StatePaused, resp.Gears[0].State)

	got := f.requests()
	require.Len(t, got, 1)
	require.Equal(t, gearctl.OpPause, got[0].Op)
	require.Equal(t, "api", got[0].By)
	require.Equal(t, "quiet hour", got[0].Reason)

	require.Len(t, f.events.events, 2)
	require.Equal(t, "rack.gear.pause", f.events.events[0].Action)
	require.Equal(t, "requested", f.events.events[0].Outcome)
	require.Equal(t, "rack-1/codec", f.events.events[0].Object)
	require.Equal(t, "ok", f.events.events[1].Outcome)
}

func TestGearAPIRefusals(t *testing.T) {
	f := newGearFixture(t, gearReplyFor)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/explode", "").Code)
	require.Equal(t, http.StatusNotFound, f.do(t, http.MethodPost, "/api/v1/racks/rack-9/gears/codec/pause", "").Code)
	require.Equal(t, http.StatusNotFound, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/nothing/restart", "").Code)

	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/broken/resume", "")
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	var ref GearRefusal
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &ref))
	require.Equal(t, gearctl.CodeStartFailed, ref.Code)
	require.NotNil(t, ref.Gear, "the refusal says the gear stayed paused")
	require.Equal(t, gearctl.StatePaused, ref.Gear.State)
	require.Equal(t, "failed", f.events.events[len(f.events.events)-1].Outcome)
}

func TestGearAPIListsTheGears(t *testing.T) {
	f := newGearFixture(t, gearReplyFor)
	rec := f.do(t, http.MethodGet, "/api/v1/racks/rack-1/gears", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp GearsResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.Equal(t, []string{"in"}, resp.Gears[0].Inputs)
	require.Empty(t, f.events.events, "a list is not recorded")
}

// An injection sends the payload as bytes, whatever form it came in, and the
// trail records its size and hash, not its bytes.
func TestGearAPIInjects(t *testing.T) {
	f := newGearFixture(t, gearReplyFor)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/inject", `{"payload_hex":"08 00","metadata":{"k":"v"}}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var resp InjectResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp))
	require.NotEmpty(t, resp.FluxID)
	got := f.requests()
	require.Equal(t, []byte{0x08, 0x00}, got[0].Payload)
	require.Equal(t, "in", got[0].Port)
	require.Equal(t, "v", got[0].Metadata["k"])
	require.Equal(t, "rack.gear.inject", f.events.events[0].Action)
	require.Equal(t, "2", f.events.events[0].Attrs["size"])
	require.Len(t, f.events.events[0].Attrs["sha256"], 64)

	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/inject", `{"payload_hex":"zz"}`).Code)
	require.Equal(t, http.StatusBadRequest, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/inject", `{"payload_hex":"00","payload_text":"a"}`).Code)
}

// A Rack that does not answer is a timeout, and the trail says the request
// failed.
func TestGearAPIRackDoesNotAnswer(t *testing.T) {
	f := newGearFixture(t, nil)
	rec := f.do(t, http.MethodGet, "/api/v1/racks/rack-1/gears", "")
	require.Equal(t, http.StatusGatewayTimeout, rec.Code)
}
