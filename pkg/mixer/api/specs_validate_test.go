// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func validateSpec(t *testing.T, h http.Handler, query string, body []byte) SpecValidation {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/specs/validate"+query, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	req.Header.Set("Content-Type", "application/yaml")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("validate: %d %s", rec.Code, rec.Body.String())
	}
	var got SpecValidation
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	return got
}

// issue finds the first issue whose message holds text.
func issue(v SpecValidation, text string) (SpecIssue, bool) {
	for _, i := range v.Issues {
		if strings.Contains(i.Message, text) {
			return i, true
		}
	}
	return SpecIssue{}, false
}

// A valid spec says what an upload would file it as, and nothing is stored.
func TestSpecValidateAcceptsAndStoresNothing(t *testing.T) {
	h, mgr := uploadServer(t, 2*1024*1024)
	got := validateSpec(t, h, "", example(t, "specs/iso8583-v87-ascii.yaml"))
	if !got.Valid || got.Kind != ArtefactISO8583 || got.Name != "iso8583-v87-ascii" || got.Tag != "v3.1.2" || len(got.Issues) != 0 {
		t.Fatalf("got %+v", got)
	}
	if _, err := mgr.Load(context.Background(), "iso8583-v87-ascii:v3.1.2"); err == nil {
		t.Fatal("a validation stored the spec")
	}
}

func TestSpecValidateReportsWhatTheUploadRefuses(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	spec := example(t, "specs/iso8583-v87-ascii.yaml")

	// Not YAML: the line of the parse error.
	got := validateSpec(t, h, "", []byte("spec:\n  id: x\n  version: [\n"))
	if got.Valid || len(got.Issues) != 1 || got.Issues[0].Line == 0 {
		t.Errorf("broken YAML: %+v", got)
	}

	// A spec its loader refuses.
	got = validateSpec(t, h, "", []byte("spec:\n  id: broken\n  version: 1.0.0\n  wire:\n    source: moov-rtp20022\n"))
	if got.Valid || got.Kind != "" || len(got.Issues) == 0 || got.Issues[0].Severity != IssueError || got.Issues[0].Line != 1 {
		t.Errorf("broken ISO 20022 spec: %+v", got)
	}

	// A translation whose specs are not in the store.
	got = validateSpec(t, h, "", example(t, "specs/billpay-rtp.translation.yaml"))
	if _, ok := issue(got, "upload it first"); got.Valid || !ok {
		t.Errorf("translation before its specs: %+v", got)
	}

	// Data without a name and a tag.
	got = validateSpec(t, h, "", example(t, "lookups/billers.yaml"))
	if _, ok := issue(got, "name and tag"); got.Valid || !ok {
		t.Errorf("data without name: %+v", got)
	}
	got = validateSpec(t, h, "?name=billers&tag=v1", example(t, "lookups/billers.yaml"))
	if !got.Valid || got.Kind != ArtefactData || got.Name != "billers" || got.Tag != "v1" {
		t.Errorf("data with name and tag: %+v", got)
	}

	// A version that is not semantic.
	bad := strings.Replace(string(spec), `version: "3.1.2"`, `version: "three"`, 1)
	got = validateSpec(t, h, "", []byte(bad))
	if i, ok := issue(got, "not a semantic version"); got.Valid || !ok || i.Line != 69 || len(got.Issues) != 1 {
		t.Errorf("version three: %+v", got)
	}

	// The same name:tag with other content, after an upload; the same bytes are fine.
	if rec := upload(t, h, "", spec); rec.Code != http.StatusCreated {
		t.Fatalf("upload: %d %s", rec.Code, rec.Body.String())
	}
	if got = validateSpec(t, h, "", spec); !got.Valid {
		t.Errorf("the stored bytes again: %+v", got)
	}
	other := append(append([]byte(nil), spec...), "\n# another line\n"...)
	got = validateSpec(t, h, "", other)
	if i, ok := issue(got, "already names other content"); got.Valid || !ok || i.Line != 69 {
		t.Errorf("other content under v3.1.2: %+v", got)
	}

	// No version: the loader asks for one, once.
	unversioned := strings.Replace(string(spec), `  version: "3.1.2"`+"\n", "", 1)
	got = validateSpec(t, h, "", []byte(unversioned))
	if i, ok := issue(got, "spec.version is required"); got.Valid || !ok || i.Line != 66 || len(got.Issues) != 1 {
		t.Errorf("no version: %+v", got)
	}
}
