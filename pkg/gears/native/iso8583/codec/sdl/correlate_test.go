// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package sdl

import (
	"os"
	"testing"

	"gopkg.in/yaml.v3"
)

// Every key the reference spec declares in correlate_on must come back in the
// response it pairs with: a key a response does not carry pairs nothing. For
// each request in the catalog, each key's field must be echoed in the request's
// pairs_with response.
func TestReferenceSpecEchoesEveryCorrelationKey(t *testing.T) {
	data, err := os.ReadFile(refSpec)
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Spec struct {
			Messages struct {
				CorrelateOn []string `yaml:"correlate_on"`
			} `yaml:"messages"`
		} `yaml:"spec"`
	}
	if err = yaml.Unmarshal(data, &doc); err != nil {
		t.Fatal(err)
	}
	keys := doc.Spec.Messages.CorrelateOn
	if len(keys) == 0 {
		t.Fatal("the reference spec declares no correlate_on")
	}
	spec, err := ParseSemantic(data)
	if err != nil {
		t.Fatal(err)
	}
	byAlias := map[string]Field{}
	for _, f := range spec.Fields {
		if f.Alias != "" {
			byAlias[f.Alias] = f
		}
	}
	for _, key := range keys {
		f, ok := byAlias[key]
		if !ok {
			t.Errorf("correlate_on names %q, which no field has as its alias", key)
			continue
		}
		echoed, present := map[string]bool{}, map[string]bool{}
		for _, r := range f.Messages {
			for _, code := range r.Codes() {
				present[code] = true
				if r.ResponseValue == "echo" {
					echoed[code] = true
				}
			}
		}
		for code, m := range spec.Messages.Catalog {
			if m.Flow != "request" || m.PairsWith == "" || !present[code] {
				continue
			}
			if !echoed[m.PairsWith] {
				t.Errorf("correlate_on names %q, which %s carries and its response %s does not echo", key, code, m.PairsWith)
			}
		}
	}
}
