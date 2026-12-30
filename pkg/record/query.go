// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package record

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Filter selects entries out of a chain. The zero Filter matches every entry.
type Filter struct {
	// From matches entries whose stream time is at or after it. Zero matches
	// from the beginning.
	From time.Time
	// To matches entries at or before it. Zero matches to the end.
	To time.Time
	// SubjectPrefix keeps only entries whose subject starts with it.
	SubjectPrefix string
	// Attrs keeps only entries whose payload is a JSON object with each of
	// these top-level fields equal to the value, compared as text. A payload
	// that is not a JSON object matches no attribute filter, so an operator
	// who filters gets only records that carry the attribute.
	Attrs map[string]string
}

// Match reports whether one entry passes the filter.
func (f Filter) Match(e Entry) bool {
	if !f.From.IsZero() && e.Time.Before(f.From) {
		return false
	}
	if !f.To.IsZero() && e.Time.After(f.To) {
		return false
	}
	if f.SubjectPrefix != "" && !strings.HasPrefix(e.Subject, f.SubjectPrefix) {
		return false
	}
	if len(f.Attrs) == 0 {
		return true
	}
	attrs := Attributes(e.Data)
	if attrs == nil {
		return false
	}
	for k, want := range f.Attrs {
		got, ok := attrs[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

// Query returns the entries of a chain that pass the filter, in chain order.
// It returns an error only for a chain that does not verify: an operator
// reading an audit trail must not receive entries from a chain that was
// altered, and a silent partial answer is worse than a refusal.
func Query(seals []Seal, f Filter) ([]Entry, error) {
	if len(seals) == 0 {
		return nil, nil
	}
	if err := VerifyChain(seals); err != nil {
		return nil, err
	}
	var out []Entry
	for _, s := range seals {
		for _, e := range s.Entries {
			if f.Match(e) {
				out = append(out, e)
			}
		}
	}
	return out, nil
}

// QueryUnverified is Query without the chain check. It exists for a caller
// that already verified the same seals and cannot pay for it twice, such as an
// export that verifies first and then walks the chain.
func QueryUnverified(seals []Seal, f Filter) []Entry {
	var out []Entry
	for _, s := range seals {
		for _, e := range s.Entries {
			if f.Match(e) {
				out = append(out, e)
			}
		}
	}
	return out
}

// Attributes returns the filterable fields of a JSON object payload, rendered
// as text, or nil when the payload is not a JSON object. Top-level scalars are
// attributes, and so are the scalar members of a top-level "attrs" object,
// which is where the Mixer writes the facts of its own events. Any other nested
// object or array is not an attribute: filtering on those would need a path
// language this version does not define.
func Attributes(data []byte) map[string]string {
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil {
		return nil
	}
	out := make(map[string]string, len(obj))
	for k, v := range obj {
		if k == "attrs" {
			if inner, ok := v.(map[string]any); ok {
				for ik, iv := range inner {
					if s, ok := scalar(iv); ok {
						out[ik] = s
					}
				}
				continue
			}
		}
		if s, ok := scalar(v); ok {
			out[k] = s
		}
	}
	return out
}

// scalar renders one JSON scalar as text and reports false for an object or an
// array.
func scalar(v any) (string, bool) {
	switch t := v.(type) {
	case string:
		return t, true
	case bool:
		return strconv.FormatBool(t), true
	case float64:
		return strconv.FormatFloat(t, 'f', -1, 64), true
	case nil:
		return "", true
	}
	return "", false
}

// AttrsFlag parses one k=v attribute from the command line. A value that
// carries '=' keeps it, so a filter on a URL works.
func AttrsFlag(values []string) (map[string]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(values))
	for _, v := range values {
		k, val, ok := strings.Cut(v, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("record: attribute %q is not key=value", v)
		}
		out[k] = val
	}
	return out, nil
}

// AttrKeys lists the attribute names a chain carries, so an operator can see
// what is filterable before writing a filter.
func AttrKeys(seals []Seal) []string {
	seen := map[string]struct{}{}
	for _, s := range seals {
		for _, e := range s.Entries {
			for k := range Attributes(e.Data) {
				seen[k] = struct{}{}
			}
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
