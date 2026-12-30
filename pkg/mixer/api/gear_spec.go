// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/translation"
	"github.com/jaab-tech/fluxrig/pkg/viz/protodoc"
)

// specRefOf reads the spec a gear config names, under the current key or the
// legacy alias the codecs still accept.
func specRefOf(cfg map[string]any) string {
	for _, key := range []string{"spec_path", "spec"} {
		if v, ok := cfg[key].(string); ok && v != "" {
			return v
		}
	}
	return ""
}

// gearSpecContent returns the bytes of the spec that a gear of the active
// scenario names. A store reference or a content hash is read from the store.
// A file is read from where the Mixer runs, the way the scenario names it, and
// only when it sits inside that directory: the scenario is data that an
// operator uploaded, and it must not be a way to read other files.
func (s *Server) gearSpecContent(ctx context.Context, ref string) ([]byte, int, error) {
	if s.specs == nil {
		return nil, http.StatusServiceUnavailable, errors.New("no spec store is configured")
	}
	if !looksLikeFile(ref) {
		content, err := s.specs.Load(ctx, ref)
		if err != nil {
			return nil, http.StatusNotFound, fmt.Errorf("no spec %q in the store: %w", ref, err)
		}
		return content, http.StatusOK, nil
	}
	if !filepath.IsLocal(ref) {
		return nil, http.StatusUnprocessableEntity, fmt.Errorf("the spec %q is a path outside the Mixer's directory, which the console does not read", ref)
	}
	limit := int64(s.cfg.Registry.SpecMaxSize)
	if limit <= 0 {
		limit = int64(s.cfg.Mixer.MaxPayloadSize)
	}
	f, err := os.Open(ref)
	if err != nil {
		return nil, http.StatusNotFound, fmt.Errorf("the spec %q is not a file where the Mixer runs: it may exist only on the Rack. Import it into the store and name it as name:tag to see it here", ref)
	}
	defer func() { _ = f.Close() }()
	content, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, http.StatusInternalServerError, fmt.Errorf("read %q: %w", ref, err)
	}
	if int64(len(content)) > limit {
		return nil, http.StatusRequestEntityTooLarge, fmt.Errorf("the spec %q is larger than %d bytes", ref, limit)
	}
	return content, http.StatusOK, nil
}

// looksLikeFile reports whether ref is a path to a YAML file, which has a path
// separator or a YAML extension. Anything else is a store reference (name:tag)
// or a hash.
func looksLikeFile(ref string) bool {
	return strings.ContainsAny(ref, `/\`) || strings.HasSuffix(ref, ".yaml") || strings.HasSuffix(ref, ".yml")
}

// handleGearSpecDoc renders the reference of the spec that a gear of the
// active scenario uses, for a person to read.
//
//	@Summary		The protocol reference of the spec a gear uses
//	@Description	Renders, for a person, the messages and the data elements of the spec that a gear of the active scenario names in its configuration (spec_path, or spec). The spec is read from the store when the scenario names it as name:tag or by hash, and from a file where the Mixer runs when it names a path inside that directory. The complete variant, which includes what the spec marks `scope: private`, is the default: this route requires the API token or a session.
//	@Tags			specs
//	@Produce		html
//	@Produce		plain
//	@Param			gear	path		string	true	"Name of the gear in the active scenario"
//	@Param			format	query		string	false	"html (default) or markdown"
//	@Param			scope	query		string	false	"complete (default) or public"
//	@Success		200		{string}	string	"the protocol reference"
//	@Failure		400		{string}	string	"unknown scope or format"
//	@Failure		404		{string}	string	"no active scenario, no such gear, the gear names no spec, or the spec is not where the Mixer can read it"
//	@Failure		422		{string}	string	"the spec does not load"
//	@Router			/scenario/active/gears/{gear}/spec/doc [get]
func (s *Server) handleGearSpecDoc(w http.ResponseWriter, r *http.Request) {
	if s.scenarioCtrl == nil {
		http.Error(w, "scenario controller not initialized", http.StatusServiceUnavailable)
		return
	}
	scope, format, ok := docParams(w, r, protodoc.ScopeComplete)
	if !ok {
		return
	}
	active := s.scenarioCtrl.GetActiveScenario()
	if active == nil {
		http.Error(w, "No active scenario", http.StatusNotFound)
		return
	}
	name := r.PathValue("gear")
	var gear *registry.GearSpec
	for i := range active.Gears {
		if active.Gears[i].Name == name {
			gear = &active.Gears[i]
			break
		}
	}
	if gear == nil {
		http.Error(w, fmt.Sprintf("the active scenario has no gear %q", name), http.StatusNotFound)
		return
	}
	ref := specRefOf(gear.Config)
	if ref == "" {
		http.Error(w, fmt.Sprintf("the gear %q names no spec (spec_path or spec)", name), http.StatusNotFound)
		return
	}
	content, status, err := s.gearSpecContent(r.Context(), ref)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	// A translation spec in the store names other specs of the store. One read
	// from a file names files beside it on the Rack, which the Mixer does not
	// have, so it has no reference here.
	var resolve translation.Resolver
	if !looksLikeFile(ref) {
		resolve = s.storeResolver(r.Context())
	}
	writeSpecDoc(w, content, scope, format, resolve, ref, "")
}
