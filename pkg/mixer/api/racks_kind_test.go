// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// GET /racks?kind= filters on the exact kind. Without the parameter every
// node is listed, and kind= with no value lists the Racks only.
func TestHandleRacks_KindFilter(t *testing.T) {
	reg := &MockRegistry{ListFunc: func(context.Context, string) ([]*registry.Rack, error) {
		return []*registry.Rack{
			{Name: "rack-a"},
			{Name: "runner-a", Kind: registry.KindRobotRunner},
		}, nil
	}}
	s := NewServer(reg, nil, nil, nil, nil, uuid.Nil, uuid.Nil, nil, nil, nil)

	for _, tc := range []struct {
		query string
		want  []string
		body  string
	}{
		{"", []string{"rack-a", "runner-a"}, ""},
		{"?kind=robot-runner", []string{"runner-a"}, ""},
		{"?kind=", []string{"rack-a"}, ""},
		{"?kind=gateway", nil, "[]"},
	} {
		w := httptest.NewRecorder()
		s.handleRacks(w, httptest.NewRequest("GET", "/api/v1/racks"+tc.query, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("%q: status %d", tc.query, w.Code)
		}
		var got []RackResponse
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("%q: %v (%s)", tc.query, err, w.Body.String())
		}
		names := make([]string, 0, len(got))
		for _, r := range got {
			names = append(names, r.Name)
			if r.Name == "runner-a" && r.Kind != registry.KindRobotRunner {
				t.Errorf("%q: runner-a kind = %q", tc.query, r.Kind)
			}
		}
		if len(names) != len(tc.want) {
			t.Fatalf("%q: names = %v, want %v", tc.query, names, tc.want)
		}
		for i := range tc.want {
			if names[i] != tc.want[i] {
				t.Fatalf("%q: names = %v, want %v", tc.query, names, tc.want)
			}
		}
		if tc.body != "" && w.Body.String() != tc.body && w.Body.String() != tc.body+"\n" {
			t.Errorf("%q: body = %q, want %s", tc.query, w.Body.String(), tc.body)
		}
	}
}
