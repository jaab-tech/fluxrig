// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/snake"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

const tapTestToken = "tap-test-token"

// tapViewer is a gear that can be tapped.
type tapViewer struct{}

func (tapViewer) TapView(_ *fluxmsg.FluxMsg, _ bool) (tap.View, error) {
	return tap.View{Protocol: "iso8583", MTI: "0100"}, nil
}

type tapFixture struct {
	srv     *Server
	handler http.Handler
	nc      *nats.Conn
	rack    *tap.Rack
	events  *capturePub
}

// newTapFixture starts a NATS server, a Rack named rack-1 that answers tap
// requests with the real tap manager, and a Mixer API that knows rack-1. The
// gear "codec" knows the spec of its messages; the gear "router" does not.
// Both have every port but "nope".
func newTapFixture(t *testing.T, allowClear bool, rackAnswers bool) *tapFixture {
	t.Helper()
	ns, err := snake.NewServer(context.Background(), snake.Config{
		Port: -1, ClusterName: "tap-api-test", StoreDir: t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(ns.Shutdown)

	nc, err := nats.Connect(ns.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	rack := tap.NewRack("rack-1", tap.Config{AllowClear: allowClear}, func(subject string, data []byte) error {
		return nc.Publish(subject, data)
	})
	lookup := func(gear, port string) (tap.Viewer, bool, bool) {
		switch gear {
		case "codec":
			return tapViewer{}, true, port != "nope"
		case "router":
			return nil, true, port != "nope"
		}
		return nil, false, false
	}
	if rackAnswers {
		sub, errSub := nc.Subscribe(tap.CtrlSubject("rack-1"), func(m *nats.Msg) {
			var req tap.Request
			_ = json.Unmarshal(m.Data, &req)
			data, _ := json.Marshal(rack.Handle(req, lookup))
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
	cfg.API.TapTTL = "1m"
	srv := NewServer(reg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nc)
	events := &capturePub{}
	srv.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}
	return &tapFixture{srv: srv, handler: srv.Handler(), nc: nc, rack: rack, events: events}
}

func (f *tapFixture) do(t *testing.T, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+tapTestToken)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	f.handler.ServeHTTP(rec, req)
	return rec
}

func decodeTapResponse(t *testing.T, rec *httptest.ResponseRecorder) TapResponse {
	t.Helper()
	var resp TapResponse
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
	return resp
}

func decodeTapRefusal(t *testing.T, rec *httptest.ResponseRecorder) TapRefusal {
	t.Helper()
	var ref TapRefusal
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &ref), rec.Body.String())
	return ref
}

// An open reaches the Rack, the records of the gear start to flow on the
// subject the response names, the list shows the tap, and a close stops it.
func TestTapAPIOpensListsAndClosesATapOnTheRack(t *testing.T) {
	f := newTapFixture(t, false, true)

	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"ttl":"30s"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	resp := decodeTapResponse(t, rec)
	require.Equal(t, "rack-1", resp.Rack)
	require.Equal(t, tap.Subject("rack-1", "codec", "in"), resp.Subject)
	require.Len(t, resp.Taps, 1)
	require.Equal(t, "codec", resp.Taps[0].Gear)
	require.Equal(t, "in", resp.Taps[0].Port)
	require.False(t, resp.Taps[0].Clear)
	ttl := time.Until(resp.Taps[0].Expires)
	require.True(t, ttl > 20*time.Second && ttl <= 30*time.Second, "expires in %v, want about 30s", ttl)

	sub, err := f.nc.SubscribeSync(resp.Subject)
	require.NoError(t, err)
	require.NoError(t, f.nc.Flush())
	f.rack.Observe("codec", "in", tap.In, fluxmsg.New())
	m, err := sub.NextMsg(2 * time.Second)
	require.NoError(t, err)
	var got tap.Record
	require.NoError(t, json.Unmarshal(m.Data, &got))
	require.Equal(t, "0100", got.MTI)

	rec = f.do(t, http.MethodGet, "/api/v1/racks/rack-1/taps", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Len(t, decodeTapResponse(t, rec).Taps, 1)

	rec = f.do(t, http.MethodDelete, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.False(t, f.rack.Active("codec", "in"))

	rec = f.do(t, http.MethodGet, "/api/v1/racks/rack-1/taps", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.JSONEq(t, `{"rack":"rack-1","taps":[]}`, rec.Body.String())
}

// The trail records an opening once, with whether it is clear, and the close.
// A renewal is not recorded.
func TestTapAPIRecordsTheOpeningOnceAndTheClose(t *testing.T) {
	f := newTapFixture(t, true, true)

	require.Equal(t, http.StatusOK, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true}`).Code)
	require.Equal(t, http.StatusOK, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true}`).Code)
	require.Equal(t, http.StatusOK, f.do(t, http.MethodDelete, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", "").Code)

	require.Len(t, f.events.events, 2)
	require.Equal(t, "rack.tap.open", f.events.events[0].Action)
	require.Equal(t, "rack-1/codec/in", f.events.events[0].Object)
	require.Equal(t, "true", f.events.events[0].Attrs["clear"])
	require.Equal(t, "rack.tap.close", f.events.events[1].Action)
}

// Without a ttl in the body, the tap lives api.tap_ttl.
func TestTapAPITakesTheConfiguredTTL(t *testing.T) {
	f := newTapFixture(t, false, true)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	ttl := time.Until(decodeTapResponse(t, rec).Taps[0].Expires)
	require.True(t, ttl > 50*time.Second && ttl <= time.Minute, "expires in %v, want about 1m", ttl)
}

// The Rack's refusals map to HTTP statuses and keep their code and reason.
func TestTapAPIPassesOnTheRefusalsOfTheRack(t *testing.T) {
	f := newTapFixture(t, false, true)
	cases := []struct {
		name, path, body string
		status           int
		code             string
	}{
		{"no such port", "/api/v1/racks/rack-1/gears/router/ports/nope/tap", "", http.StatusNotFound, tap.CodeUnknownPort},
		{"no such gear", "/api/v1/racks/rack-1/gears/nope/ports/in/tap", "", http.StatusNotFound, tap.CodeUnknownGear},
		{"clear not allowed", "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true}`, http.StatusForbidden, tap.CodeClearNotAllowed},
		{"bad ttl", "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"ttl":"soon"}`, http.StatusBadRequest, tap.CodeBadRequest},
		{"no such rack", "/api/v1/racks/rack-9/gears/codec/ports/in/tap", "", http.StatusNotFound, "unknown_rack"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := f.do(t, http.MethodPost, c.path, c.body)
			require.Equal(t, c.status, rec.Code, rec.Body.String())
			ref := decodeTapRefusal(t, rec)
			require.Equal(t, c.code, ref.Code)
			require.NotEmpty(t, ref.Error)
		})
	}
	require.Empty(t, f.events.events, "a refused open is recorded")
}

// A Rack named by its machine ID is reached under its name.
func TestTapAPIFindsTheRackByMachineID(t *testing.T) {
	f := newTapFixture(t, false, true)
	rec := f.do(t, http.MethodGet, "/api/v1/racks/00000000-0000-0000-0000-000000000001/taps", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, "rack-1", decodeTapResponse(t, rec).Rack)
}

// A Rack that does not answer gives 504, and nothing is recorded.
func TestTapAPIGivesGatewayTimeoutWhenTheRackDoesNotAnswer(t *testing.T) {
	f := newTapFixture(t, false, false)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", "")
	require.Equal(t, http.StatusGatewayTimeout, rec.Code, rec.Body.String())
	require.Empty(t, f.events.events)
}

// A route that does not exist for the rack actions keeps its old answer: the
// tap routes do not shadow POST /racks/{id}/{action}.
func TestTapRoutesDoNotShadowRackActions(t *testing.T) {
	f := newTapFixture(t, false, true)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/not-a-uuid/suspend", "")
	require.Equal(t, http.StatusBadRequest, rec.Code, rec.Body.String())
}

// A keep reaches the Rack capped at tap.store.max_keep, with keep_clear from
// the Mixer's setting, and the trail records it with the opening. A renewal
// that changes the keep is recorded again.
func TestTapAPIPassesTheKeepOnAndRecordsIt(t *testing.T) {
	f := newTapFixture(t, true, true)
	f.srv.cfg.Tap.Store = config.TapStoreConfig{Enabled: true, MaxKeep: "2h"}

	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true,"keep":"30h"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	require.Equal(t, (2 * time.Hour).Milliseconds(), decodeTapResponse(t, rec).Taps[0].KeepMillis, "capped at max_keep")
	require.Equal(t, "2h0m0s", f.events.events[0].Attrs["keep"])
	require.Equal(t, "false", f.events.events[0].Attrs["keep_clear"])

	require.Equal(t, http.StatusOK, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true,"keep":"2h"}`).Code)
	require.Len(t, f.events.events, 1, "the same keep is a renewal")
	require.Equal(t, http.StatusOK, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true,"keep":"1h"}`).Code)
	require.Len(t, f.events.events, 2, "a new keep is recorded")
	require.Equal(t, "1h0m0s", f.events.events[1].Attrs["keep"])
	rec = f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Equal(t, time.Hour.Milliseconds(), decodeTapResponse(t, rec).Taps[0].KeepMillis, "a renewal without a keep leaves it")
	require.Len(t, f.events.events, 2, "and is a plain renewal")

	f.srv.cfg.Tap.Store.KeepClear = true
	require.Equal(t, http.StatusOK, f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"clear":true,"keep":"10m"}`).Code)
	require.Equal(t, "true", f.events.events[2].Attrs["keep_clear"])

	list := decodeTapResponse(t, f.do(t, http.MethodGet, "/api/v1/racks/rack-1/taps", ""))
	require.Equal(t, (10 * time.Minute).Milliseconds(), list.Taps[0].KeepMillis)
}

// A keep is refused when the Mixer does not store tap records, and a keep that
// is not a duration is a bad request. A tap without a keep is not affected.
func TestTapAPIRefusesAKeepItCannotHonour(t *testing.T) {
	f := newTapFixture(t, false, true)

	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"keep":"1h"}`)
	require.Equal(t, http.StatusForbidden, rec.Code)
	require.Equal(t, tap.CodeKeepNotAllowed, decodeTapRefusal(t, rec).Code)

	f.srv.cfg.Tap.Store = config.TapStoreConfig{Enabled: true, MaxKeep: "24h"}
	rec = f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"keep":"soon"}`)
	require.Equal(t, http.StatusBadRequest, rec.Code)

	rec = f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{}`)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Zero(t, decodeTapResponse(t, rec).Taps[0].KeepMillis)
}

// A gear that knows no spec can be tapped on any of its ports.
func TestTapAPITapsAPortWithoutSpec(t *testing.T) {
	f := newTapFixture(t, false, true)
	rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/router/ports/approved/tap", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	resp := decodeTapResponse(t, rec)
	require.Equal(t, tap.Subject("rack-1", "router", "approved"), resp.Subject)
	require.True(t, f.rack.Active("router", "approved"))
	require.False(t, f.rack.Active("router", "in"))
}

// Two viewers hold one tap: the first to leave ends only its part, which the
// trail does not record, and the last closes the tap.
func TestTapAPICountsTheViewers(t *testing.T) {
	f := newTapFixture(t, false, true)
	for _, v := range []string{"a", "b"} {
		rec := f.do(t, http.MethodPost, "/api/v1/racks/rack-1/gears/codec/ports/in/tap", `{"ttl":"30s","viewer":"`+v+`"}`)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	resp := decodeTapResponse(t, f.do(t, http.MethodGet, "/api/v1/racks/rack-1/taps", ""))
	require.Len(t, resp.Taps, 1)
	require.Equal(t, 2, resp.Taps[0].Viewers)

	opened := len(f.events.events)
	resp = decodeTapResponse(t, f.do(t, http.MethodDelete, "/api/v1/racks/rack-1/gears/codec/ports/in/tap?viewer=a", ""))
	require.Len(t, resp.Taps, 1, "b still watches")
	require.Len(t, f.events.events, opened, "one viewer leaving is not a close")

	resp = decodeTapResponse(t, f.do(t, http.MethodDelete, "/api/v1/racks/rack-1/gears/codec/ports/in/tap?viewer=b", ""))
	require.Empty(t, resp.Taps)
	last := f.events.events[len(f.events.events)-1]
	require.Equal(t, "rack.tap.close", last.Action)
	require.Equal(t, "b", last.Attrs["viewer"])
}
