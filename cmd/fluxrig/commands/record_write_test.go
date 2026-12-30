// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package commands

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The write command sends the file as the body, under the subject it names,
// and reports what the Mixer accepted.
func TestRecordWriteSendsTheFileUnderItsSubject(t *testing.T) {
	const body = `{"type":"test","run":"run-42","response":"00"}`
	var gotSubject, gotBody string
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/v1/records" {
			http.NotFound(w, r)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		gotSubject, gotBody = r.URL.Query().Get("subject"), string(raw)
		w.WriteHeader(http.StatusCreated)
	}))
	defer mock.Close()

	file := filepath.Join(t.TempDir(), "record.json")
	if err := os.WriteFile(file, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := executeCommand(rootCmd, "record", "write", "--subject", "flux.record.test.run-42", "--file", file, "--api-url", mock.URL)
	if err != nil {
		t.Fatalf("write failed: %v", err)
	}
	if gotSubject != "flux.record.test.run-42" || gotBody != body {
		t.Fatalf("the Mixer got subject %q body %q", gotSubject, gotBody)
	}
	if !strings.Contains(out, "written to flux.record.test.run-42") {
		t.Fatalf("output = %q", out)
	}
}

func TestRecordWriteNeedsASubjectAndAFile(t *testing.T) {
	if _, err := executeCommand(rootCmd, "record", "write", "--file", "x.json"); err == nil {
		t.Fatal("a write without --subject must fail")
	}
	if _, err := executeCommand(rootCmd, "record", "write", "--subject", "flux.record.test"); err == nil {
		t.Fatal("a write without --file must fail")
	}
}
