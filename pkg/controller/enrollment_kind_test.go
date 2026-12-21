// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package controller

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/fxamacker/cbor/v2"
	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/pki"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// namedGate records which nodes got a push.
type namedGate struct {
	mu    sync.Mutex
	names []string
}

func (g *namedGate) PushActiveToRackSince(_ context.Context, name string, _ time.Time) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.names = append(g.names, name)
	return nil
}

func (g *namedGate) pushed() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.names...)
}

func kindHello(t *testing.T, name, kind string) *message.Message {
	t.Helper()
	data, err := (&fluxmsg.HelloPayload{Name: name, IP: "10.0.0.1", Port: 8080, Nonce: name + "-nonce", Kind: kind}).ToData()
	if err != nil {
		t.Fatal(err)
	}
	fm := fluxmsg.New()
	fm.Data = data
	payload, err := cbor.Marshal(fm)
	if err != nil {
		t.Fatal(err)
	}
	return message.NewMessage(watermill.NewUUID(), payload)
}

func kindEnrollment(t *testing.T, reg registry.Registry, pub message.Publisher) *EnrollmentController {
	t.Helper()
	pk, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return NewEnrollmentController(slog.Default(), reg, pub, &pki.ClusterKey{Private: priv, Public: pk}, uuid.New(), 0)
}

// A kind the Mixer does not know registers nothing and gets no reply.
func TestEnrollment_UnknownKindIsRefused(t *testing.T) {
	reg := &MockRegistry{RegisterFunc: func(context.Context, uuid.UUID, string, string, string, int, string, map[string]any, uuid.UUID) (*registry.Rack, error) {
		t.Error("a Hello with an unknown kind reached the registry")
		return nil, nil
	}}
	pub := &MockPublisher{}
	ctrl := kindEnrollment(t, reg, pub)

	if _, err := ctrl.HandleHello(kindHello(t, "node-x", "gateway")); err != nil {
		t.Fatalf("HandleHello: %v", err)
	}
	if pub.PublishedTopic != "" {
		t.Errorf("a refused Hello got a reply on %q", pub.PublishedTopic)
	}
}

// A runner enrolls, its kind reaches the audit trail, and it gets no
// scenario. A Rack enrolled after it is the control: it gets its push.
func TestEnrollment_RunnerGetsNoScenario(t *testing.T) {
	pub := &MockPublisher{}
	ctrl := kindEnrollment(t, &MockRegistry{}, pub)
	gate := &namedGate{}
	ctrl.SetScenario(gate)
	var mu sync.Mutex
	var events []record.Event
	ctrl.SetAuditRecorder(func(_ context.Context, e record.Event) error {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
		return nil
	})

	for _, h := range []struct{ name, kind string }{{"runner-a", registry.KindRobotRunner}, {"rack-a", ""}} {
		if _, err := ctrl.HandleHello(kindHello(t, h.name, h.kind)); err != nil {
			t.Fatalf("HandleHello %s: %v", h.name, err)
		}
	}
	if pub.PublishedTopic == "" {
		t.Fatal("the enrollments got no passport")
	}

	deadline := time.Now().Add(5 * time.Second)
	for len(gate.pushed()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := gate.pushed()
	if len(got) != 1 || got[0] != "rack-a" {
		t.Fatalf("pushes = %v, want only rack-a", got)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(events) != 2 {
		t.Fatalf("audit events = %d, want 2", len(events))
	}
	if events[0].Attrs["kind"] != registry.KindRobotRunner {
		t.Errorf("runner audit attrs = %v, want kind=%s", events[0].Attrs, registry.KindRobotRunner)
	}
	if _, ok := events[1].Attrs["kind"]; ok {
		t.Errorf("Rack audit attrs carry a kind: %v", events[1].Attrs)
	}
}
