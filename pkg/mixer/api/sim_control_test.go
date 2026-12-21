// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/ctrl"
	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/runstats"
	"github.com/jaab-tech/fluxrig/pkg/snake"
)

func newSimControlServer(t *testing.T) (*Server, *nats.Conn) {
	t.Helper()
	s, err := snake.NewServer(context.Background(), snake.Config{
		Port:        -1,
		ClusterName: "sim-control-test",
		StoreDir:    t.TempDir(),
	})
	require.NoError(t, err)
	t.Cleanup(s.Shutdown)

	nc, err := nats.Connect(s.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)

	cfg := &config.MixerConfig{}
	cfg.API.ControlConfirmTimeout = "500ms"
	srv := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nc)
	return srv, nc
}

// Before this fix, a bare fire-and-forget publish reported 200 whether or not
// any gear was listening. With a gear actually subscribed, the command must
// both reach it and answer 200.
func TestHandleSimControl_AckedWhenAGearIsListening(t *testing.T) {
	srv, nc := newSimControlServer(t)
	ch, err := ctrl.NewNATSControlPlane(nc).Subscribe("sim-source-1")
	require.NoError(t, err)

	req := httptest.NewRequest("POST", "/api/v1/control/sim/start",
		strings.NewReader(`{"gear":"sim-source-1"}`))
	req.SetPathValue("action", "start")
	w := httptest.NewRecorder()

	srv.handleSimControl(w, req)

	require.Equal(t, http.StatusOK, w.Result().StatusCode, "body: %s", w.Body.String())
	select {
	case cmd := <-ch:
		require.Equal(t, ctrl.CmdSimStart, cmd.Cmd)
	case <-time.After(2 * time.Second):
		t.Fatal("the gear must actually receive the command, not just have the request answer 200")
	}
}

// The regression this whole fix closes: nobody subscribed on the target
// gear's subject must not read as success.
func TestHandleSimControl_FailsWhenNoGearIsListening(t *testing.T) {
	srv, _ := newSimControlServer(t)

	req := httptest.NewRequest("POST", "/api/v1/control/sim/start",
		strings.NewReader(`{"gear":"nobody-home"}`))
	req.SetPathValue("action", "start")
	w := httptest.NewRecorder()

	srv.handleSimControl(w, req)

	require.Equal(t, http.StatusServiceUnavailable, w.Result().StatusCode)
	require.Contains(t, w.Body.String(), "nobody-home")
}

// Without a control-plane connection at all (a Server built without one, as
// most tests here do), the endpoint must say so rather than panic on a nil
// *nats.Conn.
func TestHandleSimControl_FailsCleanlyWithNoControlPlaneConnection(t *testing.T) {
	srv := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	req := httptest.NewRequest("POST", "/api/v1/control/sim/start",
		strings.NewReader(`{"gear":"sim-source-1"}`))
	req.SetPathValue("action", "start")
	w := httptest.NewRecorder()

	srv.handleSimControl(w, req)

	require.Equal(t, http.StatusServiceUnavailable, w.Result().StatusCode)
	require.Contains(t, w.Body.String(), "Control plane not available")
}

// subscribedServer is a Mixer API whose store holds a scenario that is active,
// with a gear listening on the control plane.
func subscribedServer(t *testing.T, active *MockScenarioController) (*Server, <-chan ctrl.Command, []byte) {
	t.Helper()
	srv, nc := newSimControlServer(t)
	store, err := manager.NewManager(filepath.Join(t.TempDir(), "store"))
	require.NoError(t, err)
	doc := []byte("meta:\n  name: switch\n  version: \"1.2.0\"\n")
	_, _, _, err = store.ImportScenarioContent(context.Background(), doc, "switch", "")
	require.NoError(t, err)
	srv.scenarioCtrl = active
	srv.WithSpecStore(store)
	ch, err := ctrl.NewNATSControlPlane(nc).Subscribe("driver")
	require.NoError(t, err)
	return srv, ch, doc
}

func startRun(srv *Server, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("POST", "/api/v1/control/sim/start", strings.NewReader(body))
	req.SetPathValue("action", "start")
	w := httptest.NewRecorder()
	srv.handleSimControl(w, req)
	return w
}

// A start carries the run, the test case and the scenario the run is made
// against, as the activation recorded it: the URN and the hash of the bytes.
func TestHandleSimControl_AStartNamesTheRunAndTheScenario(t *testing.T) {
	srv, ch, doc := subscribedServer(t, &MockScenarioController{Name: "switch", Version: "1.2.0"})

	w := startRun(srv, `{"gear":"driver","run_id":"smoke-1","test_case":"smoke"}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	select {
	case cmd := <-ch:
		sum := sha256.Sum256(doc)
		require.Equal(t, "smoke-1", cmd.Args[runstats.RunKey])
		require.Equal(t, "smoke", cmd.Args[runstats.TestCaseKey])
		require.Equal(t, "switch:v1.2.0", cmd.Args[runstats.ScenarioURNKey])
		require.Equal(t, hex.EncodeToString(sum[:]), cmd.Args[runstats.ScenarioHashKey])
	case <-time.After(2 * time.Second):
		t.Fatal("the gear did not receive the command")
	}
}

// What is not known is not made up: with no active scenario, or one that is not
// in the store, the start names none.
func TestHandleSimControl_AStartNamesNoScenarioItDoesNotKnow(t *testing.T) {
	for name, active := range map[string]*MockScenarioController{
		"none active":         {},
		"another not stored":  {Name: "other", Version: "1.0.0"},
		"a version not filed": {Name: "switch", Version: "9.9.9"},
	} {
		t.Run(name, func(t *testing.T) {
			srv, ch, _ := subscribedServer(t, active)
			require.Equal(t, http.StatusOK, startRun(srv, `{"gear":"driver"}`).Code)
			cmd := <-ch
			require.NotContains(t, cmd.Args, runstats.ScenarioURNKey)
			require.NotContains(t, cmd.Args, runstats.ScenarioHashKey)
			require.NotContains(t, cmd.Args, runstats.RunKey)
		})
	}
}

// The run id ends a NATS subject, so it is one token; a bad one is refused and
// nothing is sent.
func TestHandleSimControl_ARunIDThatIsNotOneTokenIsRefused(t *testing.T) {
	srv, ch, _ := subscribedServer(t, &MockScenarioController{})
	for _, id := range []string{"a.b", "a b", "a>", "a*", "-lead", strings.Repeat("x", 65), "ñ"} {
		w := startRun(srv, `{"gear":"driver","run_id":`+quoteJSON(id)+`}`)
		require.Equal(t, http.StatusBadRequest, w.Code, "run id %q", id)
	}
	require.Equal(t, http.StatusBadRequest, startRun(srv, `{"gear":"driver","test_case":"`+strings.Repeat("x", 129)+`"}`).Code)
	select {
	case cmd := <-ch:
		t.Fatalf("a refused start reached the gear: %+v", cmd)
	default:
	}
	// A stop never carries them.
	req := httptest.NewRequest("POST", "/api/v1/control/sim/stop", strings.NewReader(`{"gear":"driver","run_id":"a.b"}`))
	req.SetPathValue("action", "stop")
	w := httptest.NewRecorder()
	srv.handleSimControl(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	require.NotContains(t, (<-ch).Args, runstats.RunKey)
}

// A command a gear acknowledged is recorded in the trail, with the gear and the
// arguments of the command. A command no gear acknowledged changed nothing and
// is not recorded.
func TestHandleSimControl_AnAcknowledgedCommandIsRecorded(t *testing.T) {
	srv, ch, _ := subscribedServer(t, &MockScenarioController{Name: "switch", Version: "1.2.0"})
	events := &capturePub{}
	srv.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}

	require.Equal(t, http.StatusOK, startRun(srv, `{"gear":"driver","run_id":"smoke-1","test_case":"smoke"}`).Code)
	<-ch
	require.Len(t, events.events, 1)
	ev := events.events[0]
	require.Equal(t, "sim.start", ev.Action)
	require.Equal(t, "driver", ev.Object)
	require.Equal(t, "smoke-1", ev.Attrs[runstats.RunKey])
	require.Equal(t, "smoke", ev.Attrs[runstats.TestCaseKey])
	require.Equal(t, "switch:v1.2.0", ev.Attrs[runstats.ScenarioURNKey])

	req := httptest.NewRequest("POST", "/api/v1/control/sim/stop", strings.NewReader(`{"gear":"driver"}`))
	req.SetPathValue("action", "stop")
	w := httptest.NewRecorder()
	srv.handleSimControl(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	<-ch
	require.Len(t, events.events, 2)
	require.Equal(t, "sim.stop", events.events[1].Action)

	require.Equal(t, http.StatusServiceUnavailable, startRun(srv, `{"gear":"nobody-home"}`).Code)
	require.Len(t, events.events, 2, "a command no gear acknowledged is not recorded")
}
