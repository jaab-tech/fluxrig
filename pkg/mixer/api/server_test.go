// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/controller"
	"github.com/jaab-tech/fluxrig/pkg/pki"
	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/telemetry"
)

// MockRegistry for testing
type MockRegistry struct {
	ListFunc         func(ctx context.Context, status string) ([]*registry.Rack, error)
	ApproveFunc      func(ctx context.Context, machineID uuid.UUID, name string) (*registry.Rack, error)
	QueryLogsFunc    func(ctx context.Context, query registry.LogQuery) ([]registry.LogEntry, error)
	LogStatsFunc     func(ctx context.Context, query registry.LogQuery) ([]registry.LogCount, error)
	QueryMetricsFunc func(ctx context.Context, query registry.MetricQuery) ([]registry.MetricEntry, error)
	CalledHeartbeat  bool
	// Add helpers for extended tests
	RemoveFunc       func(ctx context.Context, machineID uuid.UUID) error
	RemoveByNameFunc func(ctx context.Context, name string) error
	UpdateStatusFunc func(ctx context.Context, machineID uuid.UUID, status string) error
}

func (m *MockRegistry) SetAutoAdopt(enabled bool)        {}
func (m *MockRegistry) SetBootstrapSecret(secret string) {}

func (m *MockRegistry) Register(ctx context.Context, machineID uuid.UUID, name string, secret string, ip string, port int, version string, config map[string]any, mixerID uuid.UUID) (*registry.Rack, error) {
	return nil, nil // Not used in API server tests yet
}
func (m *MockRegistry) RegisterEntity(ctx context.Context, typeID uint8, machineID uuid.UUID, name string, secret string, ip string, port int, version string, config map[string]any, attrs map[string]any, mixerID uuid.UUID) (*registry.Rack, error) {
	return nil, nil
}
func (m *MockRegistry) Get(ctx context.Context, machineID uuid.UUID) (*registry.Rack, error) {
	// For testing Passport generation, we need to return a rack
	if machineID.String() == "00000000-0000-0000-0000-000000000001" {
		return &registry.Rack{MachineID: machineID, Name: "rack-1", Status: "active", Secret: "test-secret"}, nil
	}
	return nil, registry.ErrNotFound
}

func (m *MockRegistry) List(ctx context.Context, status string) ([]*registry.Rack, error) {
	if m.ListFunc != nil {
		return m.ListFunc(ctx, status)
	}
	return nil, nil
}

func (m *MockRegistry) Approve(ctx context.Context, machineID uuid.UUID, name string) (*registry.Rack, error) {
	if m.ApproveFunc != nil {
		return m.ApproveFunc(ctx, machineID, name)
	}
	return nil, nil
}

func (m *MockRegistry) Heartbeat(ctx context.Context, machineID uuid.UUID, stats map[string]any, config map[string]any) error {
	m.CalledHeartbeat = true
	return nil
}
func (m *MockRegistry) HeartbeatEntity(ctx context.Context, typeID uint8, machineID uuid.UUID, stats map[string]any, config map[string]any) error {
	return nil
}

func (m *MockRegistry) Remove(ctx context.Context, machineID uuid.UUID) error {
	if m.RemoveFunc != nil {
		return m.RemoveFunc(ctx, machineID)
	}
	return nil
}
func (m *MockRegistry) RemoveByName(ctx context.Context, name string) error {
	if m.RemoveByNameFunc != nil {
		return m.RemoveByNameFunc(ctx, name)
	}
	return nil
}
func (m *MockRegistry) RemoveEntity(ctx context.Context, typeID uint8, machineID uuid.UUID) error {
	return nil
}

func (m *MockRegistry) UpdateStatus(ctx context.Context, machineID uuid.UUID, status string) error {
	if m.UpdateStatusFunc != nil {
		return m.UpdateStatusFunc(ctx, machineID, status)
	}
	return nil
}
func (m *MockRegistry) UpdateStatusEntity(ctx context.Context, typeID uint8, machineID uuid.UUID, status string) error {
	return nil
}

func (m *MockRegistry) LogStats(ctx context.Context, query registry.LogQuery) ([]registry.LogCount, error) {
	if m.LogStatsFunc != nil {
		return m.LogStatsFunc(ctx, query)
	}
	return nil, nil
}

func (m *MockRegistry) QueryLogs(ctx context.Context, query registry.LogQuery) ([]registry.LogEntry, error) {
	if m.QueryLogsFunc != nil {
		return m.QueryLogsFunc(ctx, query)
	}
	return nil, nil
}
func (m *MockRegistry) QueryMetrics(ctx context.Context, query registry.MetricQuery) ([]registry.MetricEntry, error) {
	if m.QueryMetricsFunc != nil {
		return m.QueryMetricsFunc(ctx, query)
	}
	return nil, nil
}
func (m *MockRegistry) ClearScenarioEntities(ctx context.Context) error {
	return nil
}

func TestHandleHealth(t *testing.T) {
	s := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)
	req := httptest.NewRequest("GET", "/api/v1/health", nil)
	w := httptest.NewRecorder()

	s.handleHealth(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleRacks_List(t *testing.T) {
	mockReg := &MockRegistry{
		ListFunc: func(ctx context.Context, status string) ([]*registry.Rack, error) {
			return []*registry.Rack{{Name: "test-rack"}}, nil
		},
	}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/racks", nil)
	w := httptest.NewRecorder()

	s.handleRacks(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleRackAction(t *testing.T) {
	mockReg := &MockRegistry{
		ApproveFunc: func(ctx context.Context, machineID uuid.UUID, name string) (*registry.Rack, error) {
			if machineID.String() == "00000000-0000-0000-0000-000000000099" {
				return nil, registry.ErrNotFound
			}
			return &registry.Rack{Name: name, Status: "active"}, nil
		},
	}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// 1. Invalid Path (No ID)
	req1 := httptest.NewRequest("POST", "/api/v1/racks/", nil)
	w1 := httptest.NewRecorder()
	s.handleRackAction(w1, req1)
	if w1.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("Expected 400 for empty ID, got %d", w1.Result().StatusCode)
	}

	// 2. Approve Success
	body := `{"name": "new-name"}`
	id1 := "00000000-0000-0000-0000-000000000001"
	req2 := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/approve", strings.NewReader(body))
	req2.SetPathValue("id", id1)
	req2.SetPathValue("action", "approve")
	w2 := httptest.NewRecorder()
	s.handleRackAction(w2, req2)
	if w2.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w2.Result().StatusCode)
	}

	// 3. Not Found
	id99 := "00000000-0000-0000-0000-000000000099"
	req3 := httptest.NewRequest("POST", "/api/v1/racks/"+id99+"/approve", strings.NewReader(body))
	req3.SetPathValue("id", id99)
	req3.SetPathValue("action", "approve")
	w3 := httptest.NewRecorder()
	s.handleRackAction(w3, req3)
	if w3.Result().StatusCode != http.StatusNotFound {
		t.Errorf("Expected 404, got %d", w3.Result().StatusCode)
	}

	// 4. Invalid JSON
	req4 := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/approve", strings.NewReader("bad"))
	req4.SetPathValue("id", id1)
	req4.SetPathValue("action", "approve")
	w4 := httptest.NewRecorder()
	s.handleRackAction(w4, req4)
	if w4.Result().StatusCode != http.StatusBadRequest {
		t.Errorf("Expected 400 for bad json, got %d", w4.Result().StatusCode)
	}
}

func TestHandleRackAction_Extended(t *testing.T) {
	mockReg := &MockRegistry{
		RemoveFunc: func(ctx context.Context, machineID uuid.UUID) error {
			if machineID.String() == "00000000-0000-0000-0000-000000000099" {
				return registry.ErrNotFound
			}
			return nil
		},
		UpdateStatusFunc: func(ctx context.Context, machineID uuid.UUID, status string) error {
			if machineID.String() == "00000000-0000-0000-0000-000000000099" {
				return registry.ErrNotFound
			}
			return nil
		},
	}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	id1 := "00000000-0000-0000-0000-000000000001"
	id99 := "00000000-0000-0000-0000-000000000099"

	// DELETE
	reqDel := httptest.NewRequest("DELETE", "/api/v1/racks/"+id1, nil)
	reqDel.SetPathValue("id", id1)
	wDel := httptest.NewRecorder()
	s.handleRackAction(wDel, reqDel)
	if wDel.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 DELETE, got %d", wDel.Result().StatusCode)
	}

	// DELETE Not Found
	reqDelNF := httptest.NewRequest("DELETE", "/api/v1/racks/"+id99, nil)
	reqDelNF.SetPathValue("id", id99)
	wDelNF := httptest.NewRecorder()
	s.handleRackAction(wDelNF, reqDelNF)
	if wDelNF.Result().StatusCode != http.StatusNotFound {
		t.Errorf("Expected 404 DELETE, got %d", wDelNF.Result().StatusCode)
	}

	// Suspend
	reqSus := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/suspend", nil)
	reqSus.SetPathValue("id", id1)
	reqSus.SetPathValue("action", "suspend")
	wSus := httptest.NewRecorder()
	s.handleRackAction(wSus, reqSus)
	if wSus.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 Suspend, got %d", wSus.Result().StatusCode)
	}

	// Activate
	reqAct := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/activate", nil)
	reqAct.SetPathValue("id", id1)
	reqAct.SetPathValue("action", "activate")
	wAct := httptest.NewRecorder()
	s.handleRackAction(wAct, reqAct)
	if wAct.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 Activate, got %d", wAct.Result().StatusCode)
	}
}

func TestHandleRackAction_WithSigner(t *testing.T) {
	// Generate signer
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	signer := &pki.ClusterKey{Private: priv, Public: pub}

	mockReg := &MockRegistry{
		ApproveFunc: func(ctx context.Context, machineID uuid.UUID, name string) (*registry.Rack, error) {
			return &registry.Rack{
				MachineID: machineID,
				Name:      name,
				Status:    "active",
				Secret:    "test-secret",
			}, nil
		},
	}
	s := NewServer(mockReg, nil, signer, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// Approve with Signer
	body := `{"name": "signed-rack"}`
	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/approve", strings.NewReader(body))
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "approve")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}

	// Verify response has passport (implicitly tested by code not panicking)
}

// MockPublisher for testing publishStatus
type MockPublisher struct {
	PublishedTopic string
	PublishedMsg   []byte
}

func (m *MockPublisher) Publish(topic string, messages ...*message.Message) error {
	if len(messages) > 0 {
		m.PublishedTopic = topic
		m.PublishedMsg = messages[0].Payload
	}
	return nil
}
func (m *MockPublisher) Close() error { return nil }

func TestHandleRacks_Post(t *testing.T) {
	mockReg := &MockRegistry{}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// POST (Method not allowed)
	req := httptest.NewRequest("POST", "/api/v1/racks", nil)
	w := httptest.NewRecorder()
	s.handleRacks(w, req)
	if w.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("Expected 405, got %d", w.Result().StatusCode)
	}
}
func TestHandleRacks_ListError(t *testing.T) {
	mockReg := &MockRegistry{
		ListFunc: func(ctx context.Context, status string) ([]*registry.Rack, error) {
			return nil, errors.New("db error")
		},
	}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/racks", nil)
	w := httptest.NewRecorder()
	s.handleRacks(w, req)
	if w.Result().StatusCode != http.StatusInternalServerError {
		t.Errorf("Expected 500, got %d", w.Result().StatusCode)
	}
}

func TestHandleRackAction_WithPublisher(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	signer := &pki.ClusterKey{Private: priv, Public: pub}
	mockPub := &MockPublisher{}

	mockReg := &MockRegistry{
		ApproveFunc: func(ctx context.Context, machineID uuid.UUID, name string) (*registry.Rack, error) {
			return &registry.Rack{
				MachineID: machineID,
				Name:      name,
				Status:    "active",
				Secret:    "test-secret",
			}, nil
		},
	}
	s := NewServer(mockReg, mockPub, signer, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// Approve with Publisher
	body := `{"name": "pub-test"}`
	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/approve", strings.NewReader(body))
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "approve")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}

	// The approval renames rack-1 to pub-test, and reaches it under the name
	// it listens on until it takes the new one.
	if mockPub.PublishedTopic != "flux.agent.notify.rack-1."+id1 {
		t.Errorf("Wrong topic: %s", mockPub.PublishedTopic)
	}
}

func TestHandleRackAction_SuspendWithPublisher(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	signer := &pki.ClusterKey{Private: priv, Public: pub}
	mockPub := &MockPublisher{}

	mockReg := &MockRegistry{
		UpdateStatusFunc: func(ctx context.Context, machineID uuid.UUID, status string) error {
			return nil
		},
	}
	s := NewServer(mockReg, mockPub, signer, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/suspend", nil)
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "suspend")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}

	// Verify publishStatus was called
	if mockPub.PublishedTopic != "flux.agent.notify.rack-1."+id1 {
		t.Errorf("Wrong topic: %s", mockPub.PublishedTopic)
	}
}

func TestHandleRackAction_ActivateWithPublisher(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	signer := &pki.ClusterKey{Private: priv, Public: pub}
	mockPub := &MockPublisher{}

	mockReg := &MockRegistry{
		UpdateStatusFunc: func(ctx context.Context, machineID uuid.UUID, status string) error {
			return nil
		},
	}
	s := NewServer(mockReg, mockPub, signer, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/activate", nil)
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "activate")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}

	if mockPub.PublishedTopic != "flux.agent.notify.rack-1."+id1 {
		t.Errorf("Wrong topic: %s", mockPub.PublishedTopic)
	}
}
func TestHandleConfig(t *testing.T) {
	cfg := &config.MixerConfig{
		API: config.ApiConfig{Port: 8090},
	}
	s := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/config", nil)
	w := httptest.NewRecorder()
	s.handleConfig(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleTopology(t *testing.T) {
	mockReg := &MockRegistry{
		ListFunc: func(ctx context.Context, status string) ([]*registry.Rack, error) {
			id1, _ := uuid.Parse("00000000-0000-0000-0000-000000000001")
			return []*registry.Rack{{MachineID: id1, Name: "rack-1"}}, nil
		},
	}
	s := NewServer(mockReg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// STATUS
	reqStatus := httptest.NewRequest("GET", "/api/v1/topology/status", nil)
	wStatus := httptest.NewRecorder()
	s.handleTopologyStatus(wStatus, reqStatus)
	if wStatus.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 for status, got %d", wStatus.Result().StatusCode)
	}

	// LIST
	reqList := httptest.NewRequest("GET", "/api/v1/topology/list", nil)
	wList := httptest.NewRecorder()
	s.handleTopologyList(wList, reqList)
	if wList.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 for list, got %d", wList.Result().StatusCode)
	}
}

// A shutdown answers once, and the audit trail records it.
func TestHandleRackAction_Shutdown(t *testing.T) {
	events := &capturePub{}
	s := NewServer(&MockRegistry{}, &MockPublisher{}, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)
	s.records = &record.Emitter{Pub: events, Subject: "flux.record.mixer"}

	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/shutdown", nil)
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "shutdown")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)

	require.Equal(t, http.StatusOK, w.Code)
	require.JSONEq(t, `{"status":"shutdown_command_sent"}`, w.Body.String(), "the answer is the command sent, and nothing after it")
	require.Len(t, events.events, 1)
	require.Equal(t, "rack.shutdown", events.events[0].Action)
}

func TestHandleRackAction_LogLevel(t *testing.T) {
	mockPub := &MockPublisher{}
	mockReg := &MockRegistry{}
	s := NewServer(mockReg, mockPub, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	body := `{"level": "debug"}`
	id1 := "00000000-0000-0000-0000-000000000001"
	req := httptest.NewRequest("POST", "/api/v1/racks/"+id1+"/log-level", strings.NewReader(body))
	req.SetPathValue("id", id1)
	req.SetPathValue("action", "log-level")
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleEntityStats(t *testing.T) {
	cache := telemetry.NewMetricsCache()
	s := NewServer(&MockRegistry{}, nil, nil, nil, cache, uuid.Nil, uuid.Nil, nil, nil, nil)

	// 1. All Stats
	reqAll := httptest.NewRequest("GET", "/api/v1/entities/stats", nil)
	wAll := httptest.NewRecorder()
	s.handleEntityStats(wAll, reqAll)
	if wAll.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 All, got %d", wAll.Result().StatusCode)
	}

	// 2. Single ID (Not found)
	id123 := "00000000-0000-0000-0000-000000000123"
	reqSingle := httptest.NewRequest("GET", "/api/v1/entities/stats?id="+id123, nil)
	wSingle := httptest.NewRecorder()
	s.handleEntityStats(wSingle, reqSingle)
	if wSingle.Result().StatusCode != http.StatusNotFound {
		t.Errorf("Expected 404 Single, got %d", wSingle.Result().StatusCode)
	}
}

type MockScenarioController struct {
	ImportFunc   func(ctx context.Context, data []byte, dryRun bool) (string, error)
	ActivateFunc func(ctx context.Context, name string) error
	// PushActiveToRackSinceFunc, when set, replaces the push.
	PushActiveToRackSinceFunc func(ctx context.Context, rack string, since time.Time) error
	// Name and Version are what CurrentName and CurrentVersion answer, when set.
	Name, Version string
	// ActiveScenario is what GetActiveScenario answers; nil means none is active.
	ActiveScenario *registry.Scenario
}

func (m *MockScenarioController) Import(ctx context.Context, data []byte, dryRun bool) (string, error) {
	if m.ImportFunc != nil {
		return m.ImportFunc(ctx, data, dryRun)
	}
	return "test-scenario", nil
}
func (m *MockScenarioController) Activate(ctx context.Context, name string) error {
	if m.ActivateFunc != nil {
		return m.ActivateFunc(ctx, name)
	}
	return nil
}
func (m *MockScenarioController) CurrentVersion() string {
	if m.Version != "" {
		return m.Version
	}
	return "1.0"
}
func (m *MockScenarioController) CurrentName() string {
	if m.Name != "" {
		return m.Name
	}
	return "test-scenario"
}
func (m *MockScenarioController) GetActiveScenario() *registry.Scenario {
	return m.ActiveScenario
}
func (m *MockScenarioController) PushActiveToRackSince(ctx context.Context, rack string, since time.Time) error {
	if m.PushActiveToRackSinceFunc != nil {
		return m.PushActiveToRackSinceFunc(ctx, rack, since)
	}
	return nil
}

func TestHandleScenarioImport(t *testing.T) {
	mockSC := &MockScenarioController{}
	s := NewServer(&MockRegistry{}, nil, nil, mockSC, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// 1. GET (Method not allowed)
	reqGet := httptest.NewRequest("GET", "/api/v1/scenario/import", nil)
	wGet := httptest.NewRecorder()
	s.handleScenarioImport(wGet, reqGet)
	if wGet.Result().StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("Expected 405, got %d", wGet.Result().StatusCode)
	}

	// 2. POST (Dry Run)
	reqPost := httptest.NewRequest("POST", "/api/v1/scenario/import?dry_run=true", strings.NewReader("name: test"))
	wPost := httptest.NewRecorder()
	s.handleScenarioImport(wPost, reqPost)
	if wPost.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 POST, got %d", wPost.Result().StatusCode)
	}

	// 3. POST (Activate)
	reqAct := httptest.NewRequest("POST", "/api/v1/scenario/import?activate=true", strings.NewReader("name: test"))
	wAct := httptest.NewRecorder()
	s.handleScenarioImport(wAct, reqAct)
	if wAct.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 Activate, got %d", wAct.Result().StatusCode)
	}
}

// A deploy target that is not an active Rack is a state the caller can fix, so
// the import that was filed but could not be activated answers 409. Reaching
// no target Rack at all is not a failure of anything - the scenario is active
// and a Rack that enrolls later still gets it - so it answers 202, not 500.
// Any other activation failure stays a 500.
func TestHandleScenarioImport_ActivationFailures(t *testing.T) {
	tests := []struct {
		name           string
		activate       error
		wantStatus     int
		wantBodySubstr string
	}{
		{
			name:           "unknown deploy target",
			activate:       fmt.Errorf("deploy target validation failed: %w", fmt.Errorf("gear g deploys to %w 'rack-1'", controller.ErrUnknownDeployTarget)),
			wantStatus:     http.StatusConflict,
			wantBodySubstr: "Imported but activation failed",
		},
		{
			name:           "no rack reached",
			activate:       fmt.Errorf("scenario %q is active but was not delivered: %w", "test-scenario", controller.ErrNoRackReached),
			wantStatus:     http.StatusAccepted,
			wantBodySubstr: "Imported and active, but not yet delivered",
		},
		{
			name:           "any other failure",
			activate:       errors.New("scenario not found: test-scenario"),
			wantStatus:     http.StatusInternalServerError,
			wantBodySubstr: "Imported but activation failed",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockSC := &MockScenarioController{
				ActivateFunc: func(context.Context, string) error { return tc.activate },
			}
			s := NewServer(&MockRegistry{}, nil, nil, mockSC, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

			req := httptest.NewRequest("POST", "/api/v1/scenario/import?activate=true", strings.NewReader("name: test"))
			w := httptest.NewRecorder()
			s.handleScenarioImport(w, req)

			if w.Result().StatusCode != tc.wantStatus {
				t.Errorf("Expected %d, got %d", tc.wantStatus, w.Result().StatusCode)
			}
			if !strings.Contains(w.Body.String(), tc.wantBodySubstr) {
				t.Errorf("Body should contain %q, got %q", tc.wantBodySubstr, w.Body.String())
			}
		})
	}
}

func TestHandleTopologyStatus(t *testing.T) {
	mockSC := &MockScenarioController{}
	s := NewServer(&MockRegistry{}, nil, nil, mockSC, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/topology/status", nil)
	w := httptest.NewRecorder()
	s.handleTopologyStatus(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleTopologyList(t *testing.T) {
	mockSC := &MockScenarioController{}
	s := NewServer(&MockRegistry{}, nil, nil, mockSC, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	req := httptest.NewRequest("GET", "/api/v1/topology/list", nil)
	w := httptest.NewRecorder()
	s.handleTopologyList(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200, got %d", w.Result().StatusCode)
	}
}

func TestHandleRackAction_Delete(t *testing.T) {
	reg := &MockRegistry{}
	s := NewServer(reg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	id123 := "00000000-0000-0000-0000-000000000123"
	req := httptest.NewRequest("DELETE", "/api/v1/racks/"+id123, nil)
	req.SetPathValue("id", id123)
	w := httptest.NewRecorder()
	s.handleRackAction(w, req)

	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("Expected 200 DELETE, got %d", w.Result().StatusCode)
	}
}
func TestServer_StartFailure(t *testing.T) {
	cfg := &config.MixerConfig{
		API: config.ApiConfig{
			Port: 8090,
		},
	}
	s := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, cfg, nil, nil)

	// Using an invalid address to trigger listener failure
	err := s.Start("999.999.999.999:80")
	if err == nil {
		t.Error("Expected error for invalid bind address, got nil")
	}
}

func TestHandleGears(t *testing.T) {
	s := NewServer(&MockRegistry{}, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	// Catalog: every gear type with a manifest.
	req := httptest.NewRequest("GET", "/api/v1/gears", nil)
	w := httptest.NewRecorder()
	s.handleGears(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Fatalf("gears catalog: status %d", w.Result().StatusCode)
	}
	var catalog []map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &catalog); err != nil {
		t.Fatalf("decode catalog: %v", err)
	}
	if len(catalog) < 5 {
		t.Fatalf("catalog too small: %d gears", len(catalog))
	}

	// One manifest by type.
	req = httptest.NewRequest("GET", "/api/v1/gears/io_iso8583", nil)
	req.SetPathValue("type", "io_iso8583")
	w = httptest.NewRecorder()
	s.handleGearManifest(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Fatalf("io_iso8583 manifest: status %d", w.Result().StatusCode)
	}
	var man map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &man); err != nil {
		t.Fatalf("decode manifest: %v", err)
	}
	if man["type"] != "io_iso8583" || man["terminus"] != "io" {
		t.Fatalf("unexpected manifest: %+v", man)
	}

	// Unknown type -> 404.
	req = httptest.NewRequest("GET", "/api/v1/gears/nope", nil)
	req.SetPathValue("type", "nope")
	w = httptest.NewRecorder()
	s.handleGearManifest(w, req)
	if w.Result().StatusCode != http.StatusNotFound {
		t.Fatalf("unknown gear: status %d, want 404", w.Result().StatusCode)
	}
}

// A scenario whose gear config has a key the gear does not declare is refused
// on the import, with a 400 that names the gear and the key, and nothing is
// stored. A dry run is refused the same way. A scenario with only declared keys
// goes through.
func TestHandleScenarioImport_RefusesUnknownGearConfigKey(t *testing.T) {
	imported := 0
	mockSC := &MockScenarioController{ImportFunc: func(context.Context, []byte, bool) (string, error) {
		imported++
		return "ok", nil
	}}
	s := NewServer(&MockRegistry{}, nil, nil, mockSC, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	scenario := func(extra string) string {
		return "meta:\n  name: t\n  version: \"1\"\ngears:\n  - name: srv\n    type: io_iso8583\n    config:\n      mode: server\n      bind: \":8583\"\n" + extra
	}
	for _, q := range []string{"?dry_run=true", "?activate=true", ""} {
		imported = 0
		req := httptest.NewRequest("POST", "/api/v1/scenario/import"+q, strings.NewReader(scenario("      stric_connection_routing: false\n")))
		w := httptest.NewRecorder()
		s.handleScenarioImport(w, req)
		body := w.Body.String()
		if w.Result().StatusCode != http.StatusBadRequest {
			t.Errorf("%q: status = %d, want 400 (%s)", q, w.Result().StatusCode, body)
		}
		for _, want := range []string{"invalid gear config", `gear "srv"`, "io_iso8583", "stric_connection_routing"} {
			if !strings.Contains(body, want) {
				t.Errorf("%q: the answer lacks %q: %s", q, want, body)
			}
		}
		if imported != 0 {
			t.Errorf("%q: the controller was called %d time(s) for a refused scenario", q, imported)
		}
	}

	req := httptest.NewRequest("POST", "/api/v1/scenario/import?dry_run=true", strings.NewReader(scenario("")))
	w := httptest.NewRecorder()
	s.handleScenarioImport(w, req)
	if w.Result().StatusCode != http.StatusOK {
		t.Errorf("a scenario with declared keys only: status = %d, want 200 (%s)", w.Result().StatusCode, w.Body.String())
	}
}
