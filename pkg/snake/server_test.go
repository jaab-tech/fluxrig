// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package snake_test

import (
	"context"
	"os"
	"testing"

	"github.com/nats-io/nats.go"

	"github.com/jaab-tech/fluxrig/pkg/snake"
)

func TestNewServer_Provisioning(t *testing.T) {
	// Setup temp dir
	tmpDir, err := os.MkdirTemp("", "snake-test")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	cfg := snake.Config{
		Port:           -1, // Random port
		ClusterName:    "test-cluster",
		StoreDir:       tmpDir,
		StreamName:     "TEST_STREAM",
		StreamSubjects: []string{"test.>"},
	}

	// 1. Start Server (Should provision stream)
	srv, err := snake.NewServer(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Failed to start server: %v", err)
	}
	defer srv.Shutdown()

	// 2. Verify Stream Exists
	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatalf("Failed to connect: %v", err)
	}
	defer nc.Close()

	// Use JetStream management to check
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}

	info, err := js.StreamInfo("TEST_STREAM")
	if err != nil {
		t.Fatalf("Stream not found: %v", err)
	}

	if info.Config.Name != "TEST_STREAM" {
		t.Errorf("Wrong stream name: %s", info.Config.Name)
	}
}

func TestNewServer_Idempotency(t *testing.T) {
	// Setup temp dir
	tmpDir, err := os.MkdirTemp("", "snake-test-idem")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	cfg := snake.Config{
		Port:           -1,
		ClusterName:    "test-cluster",
		StoreDir:       tmpDir,
		StreamName:     "TEST_STREAM_2",
		StreamSubjects: []string{"test2.>"},
	}

	// 1. Start Server First Time
	srv1, err := snake.NewServer(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	srv1.Shutdown()

	// 2. Restart Server (Should not fail on existing stream)
	srv2, err := snake.NewServer(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Failed to restart server (idempotency check): %v", err)
	}
	defer srv2.Shutdown()
}

// The embedded server takes a message as large as the applications may send,
// with its envelope, and stores it.
func TestNewServer_TakesTheLargestMessage(t *testing.T) {
	const largest = 2 << 20
	srv, err := snake.NewServer(context.Background(), snake.Config{
		Port: -1, StoreDir: t.TempDir(), StreamName: "TEST", StreamSubjects: []string{"test.>"}, MaxMessageSize: largest,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Shutdown()
	nc, err := nats.Connect(srv.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	if nc.MaxPayload() <= largest {
		t.Fatalf("the server takes %d bytes, the message alone may have %d", nc.MaxPayload(), largest)
	}
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err = js.Publish("test.a", make([]byte, largest+100_000)); err != nil {
		t.Fatal(err)
	}
}
