// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jaab-tech/fluxrig/pkg/config"
	"github.com/jaab-tech/fluxrig/pkg/manager"
)

const uploadToken = "upload-test-token"

func uploadServer(t *testing.T, maxPayload int) (http.Handler, manager.Manager) {
	t.Helper()
	mgr, err := manager.NewManager(filepath.Join(t.TempDir(), "store"))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.MixerConfig{}
	cfg.API.AuthToken = uploadToken
	cfg.Mixer.MaxPayloadSize = maxPayload
	s := &Server{cfg: cfg}
	return s.WithSpecStore(mgr).Handler(), mgr
}

func upload(t *testing.T, h http.Handler, query string, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/specs"+query, bytes.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	req.Header.Set("Content-Type", "application/yaml")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func example(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("../../../examples", path))
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// The bridge tutorial's artefacts, uploaded in order: each translation spec
// finds the protocol specs and the lookup records it names already in the
// store, and every artefact is then in the store under its reference.
func TestUploadTheBridgeArtefacts(t *testing.T) {
	h, mgr := uploadServer(t, 2*1024*1024)
	for _, c := range []struct{ path, query, urn, kind string }{
		{"specs/iso8583-v87-ascii.yaml", "", "iso8583-v87-ascii:v3.1.1", ArtefactISO8583},
		{"specs/iso20022-rtp.yaml", "", "iso20022-rtp:v1.0.0", ArtefactISO20022},
		{"lookups/billers.yaml", "?name=billers&tag=v1", "billers:v1", ArtefactData},
		{"specs/billpay-rtp.translation.yaml", "", "billpay-rtp:v1.0.0", ArtefactTranslation},
		{"specs/rail-sim.translation.yaml", "", "rail-sim:v1.0.0", ArtefactTranslation},
	} {
		rec := upload(t, h, c.query, example(t, c.path))
		if rec.Code != http.StatusCreated {
			t.Fatalf("%s: %d %s", c.path, rec.Code, rec.Body.String())
		}
		var got SpecUploaded
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatal(err)
		}
		if got.URN != c.urn || got.Kind != c.kind {
			t.Errorf("%s: filed as %s (%s), want %s (%s)", c.path, got.URN, got.Kind, c.urn, c.kind)
		}
		if _, err := mgr.Load(context.Background(), c.urn); err != nil {
			t.Errorf("%s does not resolve after the upload: %v", c.urn, err)
		}
	}
}

// Each stored artefact of the bridge tutorial answers its reference route:
// the ISO 8583 dialect with the document, every other kind with the reason it
// has none, and none of them with the loader's complaint that it is not a
// dialect.
// Every kind of stored spec has a reference: the protocol reference of an
// ISO 8583 or an ISO 20022 spec, the translation reference, and a table of
// lookup data.
func TestSpecReferenceByKind(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	for _, c := range []struct{ path, query string }{
		{"specs/iso8583-v87-ascii.yaml", ""},
		{"specs/iso20022-rtp.yaml", ""},
		{"lookups/billers.yaml", "?name=billers&tag=v1"},
		{"specs/billpay-rtp.translation.yaml", ""},
	} {
		if rec := upload(t, h, c.query, example(t, c.path)); rec.Code != http.StatusCreated {
			t.Fatalf("%s: %d %s", c.path, rec.Code, rec.Body.String())
		}
	}
	for _, c := range []struct {
		ref  string
		code int
		says string
	}{
		{"iso8583-v87-ascii/v3.1.1", http.StatusOK, "<!doctype html>"},
		{"iso20022-rtp/v1.0.0", http.StatusOK, "Protocol reference · ISO 20022"},
		{"billers/v1", http.StatusOK, "Lookup data"},
		{"billpay-rtp/v1.0.0", http.StatusOK, "Translation reference"},
	} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/specs/"+c.ref+"/doc", nil)
		req.Header.Set("Authorization", "Bearer "+uploadToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		body := rec.Body.String()
		if rec.Code != c.code || !strings.Contains(body, c.says) {
			t.Errorf("%s: %d %.120q, want %d with %q", c.ref, rec.Code, body, c.code, c.says)
		}
		if strings.Contains(body, "does not load") {
			t.Errorf("%s: answered as a spec that does not load: %.120q", c.ref, body)
		}
	}
}

// The translation reference says where every field of the target comes
// from, where both fields are on the wire, and links the specs it names.
func TestTranslationReference(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	for _, c := range []struct{ path, query string }{
		{"specs/iso8583-v87-ascii.yaml", ""},
		{"specs/iso20022-rtp.yaml", ""},
		{"lookups/billers.yaml", "?name=billers&tag=v1"},
		{"specs/billpay-rtp.translation.yaml", ""},
	} {
		if rec := upload(t, h, c.query, example(t, c.path)); rec.Code != http.StatusCreated {
			t.Fatalf("%s: %d %s", c.path, rec.Code, rec.Body.String())
		}
	}
	get := func(query string) (int, string, string) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/specs/billpay-rtp/v1.0.0/doc"+query, nil)
		req.Header.Set("Authorization", "Bearer "+uploadToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code, rec.Header().Get("Content-Type"), rec.Body.String()
	}
	code, ctype, body := get("")
	if code != http.StatusOK || !strings.HasPrefix(ctype, "text/html") {
		t.Fatalf("html: %d %s %.200q", code, ctype, body)
	}
	for _, want := range []string{
		`href="/api/v1/specs/iso8583-v87-ascii/v3.1.1/doc"`,
		`href="/api/v1/specs/iso20022-rtp/v1.0.0/doc"`,
		`id="t-payment_request"`, `id="t-payment_status"`,
		// A source field of ISO 8583 with its data element.
		`<code>txn_amount</code> <span class="at">DE 4</span>`,
		// A lookup, keyed by a field of the source.
		`<a href="#l-billers"><code>billers</code></a>`,
		// Two source fields through a table, and its default.
		`<a href="#tb-tx_status_to_resp_code">`, `<code>RJCT/AM04</code></td><td><code>51</code>`,
		`any other</span></td><td><code>05</code>`,
		// The records of the lookup were read.
		"record",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("html has no %q", want)
		}
	}
	code, ctype, body = get("?format=markdown")
	if code != http.StatusOK || !strings.HasPrefix(ctype, "text/markdown") {
		t.Fatalf("markdown: %d %s %.200q", code, ctype, body)
	}
	for _, want := range []string{"# billpay-rtp", "## Translation payment_request", "| `resp_code` (DE 39) | field `tx_status`"} {
		if !strings.Contains(body, want) {
			t.Errorf("markdown has no %q", want)
		}
	}
}

// The ISO 20022 reference lists each message with its elements, each element
// with its rules, and the value sets. Lookup data is a table of its records.
func TestISO20022AndDataReferences(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	for _, c := range []struct{ path, query string }{
		{"specs/iso20022-rtp.yaml", ""},
		{"lookups/billers.yaml", "?name=billers&tag=v1"},
	} {
		if rec := upload(t, h, c.query, example(t, c.path)); rec.Code != http.StatusCreated {
			t.Fatalf("%s: %d %s", c.path, rec.Code, rec.Body.String())
		}
	}
	get := func(ref, query string) string {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/specs/"+ref+"/doc"+query, nil)
		req.Header.Set("Authorization", "Bearer "+uploadToken)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s%s: %d %s", ref, query, rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}
	for ref, wants := range map[string][]string{
		"iso20022-rtp/v1.0.0": {
			`id="m-pacs-008-001-08"`, `id="m-pacs-002-001-10"`,
			`<code>AppHdr.Fr.FIId.FinInstnId.ClrSysMmbId.MmbId</code>`,
			`id="v-tx_status"`, `<code>RJCT</code></td><td>Rejected</td>`,
			`class="chip u-mandatory"`, "masked in the logs",
		},
		"billers/v1": {`<code>BILLER000000001</code>`, "Example Water Utility", "<th>routing</th>", "2 records, 3 fields."},
	} {
		body := get(ref, "")
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Errorf("%s html has no %q", ref, want)
			}
		}
	}
	if md := get("iso20022-rtp/v1.0.0", "?format=markdown"); !strings.Contains(md, "## Message pacs.008.001.08") || !strings.Contains(md, "## Value set tx_status") {
		t.Errorf("iso20022 markdown: %.300q", md)
	}
	if md := get("billers/v1", "?format=markdown"); !strings.Contains(md, "| `BILLER000000002` | 7700987654 | Example Power Company | 990000003 |") {
		t.Errorf("data markdown: %q", md)
	}
}

// The listing names the kind of every version, and the protocol of a spec
// that declares none.
func TestSpecListingNamesTheKind(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	for _, c := range []struct{ path, query string }{
		{"specs/iso8583-v87-ascii.yaml", ""},
		{"specs/iso20022-rtp.yaml", ""},
		{"lookups/billers.yaml", "?name=billers&tag=v1"},
		{"specs/billpay-rtp.translation.yaml", ""},
	} {
		if rec := upload(t, h, c.query, example(t, c.path)); rec.Code != http.StatusCreated {
			t.Fatalf("%s: %d %s", c.path, rec.Code, rec.Body.String())
		}
	}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/specs", nil)
	req.Header.Set("Authorization", "Bearer "+uploadToken)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var got []SpecSummary
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("%d %s: %v", rec.Code, rec.Body.String(), err)
	}
	want := map[string][2]string{
		"iso8583-v87-ascii": {ArtefactISO8583, "iso8583"},
		"iso20022-rtp":      {ArtefactISO20022, "iso20022"},
		"billers":           {ArtefactData, ""},
		"billpay-rtp":       {ArtefactTranslation, ""},
	}
	for _, g := range got {
		w, ok := want[g.Name]
		if !ok {
			continue
		}
		delete(want, g.Name)
		if g.Kind != w[0] || g.Protocol != w[1] {
			t.Errorf("%s: kind %q protocol %q, want %q %q", g.Name, g.Kind, g.Protocol, w[0], w[1])
		}
	}
	if len(want) > 0 {
		t.Errorf("not listed: %v", want)
	}
}

func TestUploadRefuses(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	billpay := example(t, "specs/billpay-rtp.translation.yaml")

	// A translation before the specs it names.
	if rec := upload(t, h, "", billpay); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "upload it first") {
		t.Errorf("translation before its specs: %d %s", rec.Code, rec.Body.String())
	}
	// A translation that names files.
	files := strings.Replace(string(billpay), `"iso8583-v87-ascii:v3.1.1"`, `"specs/iso8583-v87-ascii.yaml"`, 1)
	if rec := upload(t, h, "", []byte(files)); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "not files") {
		t.Errorf("translation naming files: %d %s", rec.Code, rec.Body.String())
	}
	// Data with no name and tag.
	if rec := upload(t, h, "", example(t, "lookups/billers.yaml")); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "name and tag") {
		t.Errorf("data without name: %d %s", rec.Code, rec.Body.String())
	}
	// A spec that does not load.
	if rec := upload(t, h, "", []byte("spec:\n  id: broken\n  wire:\n    source: moov-rtp20022\n")); rec.Code != http.StatusBadRequest {
		t.Errorf("broken ISO 20022 spec: %d %s", rec.Code, rec.Body.String())
	}
	// The same name:tag with other content.
	if rec := upload(t, h, "?name=billers&tag=v1", example(t, "lookups/billers.yaml")); rec.Code != http.StatusCreated {
		t.Fatalf("first upload: %d %s", rec.Code, rec.Body.String())
	}
	if rec := upload(t, h, "?name=billers&tag=v1", []byte("\"X\": {name: \"Other\"}\n")); rec.Code != http.StatusConflict {
		t.Errorf("rebinding billers:v1: %d %s", rec.Code, rec.Body.String())
	}
	// The same content again is not a conflict.
	if rec := upload(t, h, "?name=billers&tag=v1", example(t, "lookups/billers.yaml")); rec.Code != http.StatusCreated {
		t.Errorf("same content again: %d %s", rec.Code, rec.Body.String())
	}
}

func TestUploadNeedsTheToken(t *testing.T) {
	h, _ := uploadServer(t, 2*1024*1024)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/specs?name=billers&tag=v1", bytes.NewReader(example(t, "lookups/billers.yaml")))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("upload with no token: %d", rec.Code)
	}
}

func TestUploadIsBoundedByThePayloadSize(t *testing.T) {
	h, _ := uploadServer(t, 64)
	rec := upload(t, h, "?name=billers&tag=v1", example(t, "lookups/billers.yaml"))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("an artefact over max_payload_size: %d %s", rec.Code, rec.Body.String())
	}
}

// The Mixer calls Listen before it reports ready, so these refusals stop its
// start instead of leaving a Mixer that runs without an API.
func TestListenRefusesWhatWouldLeaveNoAPI(t *testing.T) {
	s := &Server{cfg: &config.MixerConfig{}}
	if _, err := s.Listen("127.0.0.1:0"); err == nil || !strings.Contains(err.Error(), "api.auth_token is not set") {
		t.Fatalf("no token: %v", err)
	}
	s.cfg.API.AuthToken = uploadToken
	l, err := s.Listen("127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = l.Close() }()
	busy := &Server{cfg: s.cfg}
	if _, err := busy.Listen(l.Addr().String()); err == nil {
		t.Fatal("a second Listen on a bound port succeeded")
	}
}
