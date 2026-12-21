// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"

	"golang.org/x/mod/semver"
	"gopkg.in/yaml.v3"

	"github.com/jaab-tech/fluxrig/pkg/manager"
)

// SpecIssue is one thing wrong, or doubtful, in a spec document.
type SpecIssue struct {
	Severity string `json:"severity" example:"error" enums:"error,warning"`
	Message  string `json:"message" example:"field 2: unknown type \"llvar\""`
	// Line of the document the issue is about, from 1; 0 when it is about the whole.
	Line int `json:"line,omitempty" example:"12"`
}

// SpecValidation is what checking a spec document finds.
type SpecValidation struct {
	// Valid reports that no issue is an error: the upload would accept it.
	Valid bool `json:"valid" example:"true"`
	// Kind is what the document would be filed as: iso8583, iso20022,
	// translation, or data. Empty when the document does not validate.
	Kind string `json:"kind,omitempty" example:"iso8583" enums:"iso8583,iso20022,translation,data"`
	// Name and Tag are what an upload would file the document under.
	Name   string      `json:"name,omitempty" example:"iso8583-v87-ascii"`
	Tag    string      `json:"tag,omitempty" example:"v3.1.2"`
	Issues []SpecIssue `json:"issues"`
}

// handleSpecValidate checks a spec document without storing it.
//
//	@Summary		Check a spec document without storing it
//	@Description	Runs the checks of the upload (YAML, the loader of its kind, the store references of a translation, name and version, a version that already names other content) and reports every finding, with the line it is about when the finding names one. Nothing is stored or changed. The answer is 200 whether the document is valid or not.
//	@Tags			specs
//	@Accept			application/yaml
//	@Produce		json
//	@Param			name	query		string	false	"Name to file under, as for the upload. Required for lookup data."
//	@Param			tag		query		string	false	"Version tag, as for the upload. Required for lookup data."
//	@Param			body	body		string	true	"The spec document, as YAML"
//	@Success		200		{object}	SpecValidation
//	@Failure		413		{string}	string	"larger than mixer.max_payload_size"
//	@Failure		503		{string}	string	"no spec store is configured"
//	@Router			/specs/validate [post]
func (s *Server) handleSpecValidate(w http.ResponseWriter, r *http.Request) {
	if s.specs == nil {
		http.Error(w, "no spec store is configured", http.StatusServiceUnavailable)
		return
	}
	limit := int64(s.cfg.Mixer.MaxPayloadSize)
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	content, err := io.ReadAll(r.Body)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, fmt.Sprintf("the artefact is larger than mixer.max_payload_size (%d bytes)", limit), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "read error: "+err.Error(), http.StatusBadRequest)
		return
	}
	name := strings.TrimSpace(r.URL.Query().Get("name"))
	tag := strings.TrimSpace(r.URL.Query().Get("tag"))
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(s.checkSpec(r, content, name, tag))
}

func (s *Server) checkSpec(r *http.Request, content []byte, nameOverride, tagOverride string) SpecValidation {
	res := SpecValidation{Issues: []SpecIssue{}}
	add := func(severity string, line int, format string, args ...any) {
		res.Issues = append(res.Issues, SpecIssue{Severity: severity, Line: line, Message: fmt.Sprintf(format, args...)})
	}
	done := func() SpecValidation {
		res.Valid = true
		for _, i := range res.Issues {
			if i.Severity == IssueError {
				res.Valid = false
				break
			}
		}
		sort.SliceStable(res.Issues, func(a, b int) bool {
			if res.Issues[a].Severity != res.Issues[b].Severity {
				return res.Issues[a].Severity == IssueError
			}
			return res.Issues[a].Line < res.Issues[b].Line
		})
		return res
	}

	var root yaml.Node
	if err := yaml.Unmarshal(content, &root); err != nil {
		add(IssueError, yamlLine(err), "yaml parse error: %v", err)
		return done()
	}
	at := indexSpecLines(&root)

	kind, err := s.validateArtefact(r, content, nameOverride, tagOverride)
	if err != nil {
		line := yamlLine(err)
		switch {
		case line > 0:
		case strings.Contains(err.Error(), "spec.version"):
			line = at.version
		default:
			line = at.spec
		}
		add(IssueError, line, "%v", err)
	} else {
		res.Kind = kind
	}

	header := manager.ParseHeader(content)
	res.Name = nameOverride
	if res.Name == "" {
		res.Name = header.Name
	}
	if res.Name == "" {
		if res.Kind != ArtefactData {
			add(IssueError, at.spec, "the spec declares no id (spec.id)")
		}
		return done()
	}

	declared := tagOverride
	if declared == "" {
		declared = header.Version
	}
	if declared != "" {
		res.Tag = manager.SemverTag(declared)
	}
	if res.Kind == "" || declared == "" {
		// The loader refused the document, and said why: the checks of its
		// name and version would say it again, or about a guess. Every kind
		// needs a version, so a document that passes declares one.
		return done()
	}
	if !semver.IsValid(res.Tag) {
		add(IssueError, at.version, "the version %q is not a semantic version, such as 1.2.0", declared)
		return done()
	}
	if stored, err := s.specs.Load(r.Context(), res.Name+":"+res.Tag); err == nil && !bytes.Equal(stored, content) {
		add(IssueError, at.version, "%s:%s already names other content: change the version", res.Name, res.Tag)
	}
	return done()
}

// specLines says on which line the header of a spec document starts.
type specLines struct{ spec, version int }

func indexSpecLines(root *yaml.Node) specLines {
	var at specLines
	if len(root.Content) == 0 {
		return at
	}
	k, spec := child(root.Content[0], "spec")
	if k == nil {
		return at
	}
	at.spec, at.version = k.Line, k.Line
	if vk, _ := child(spec, "version"); vk != nil {
		at.version = vk.Line
	}
	return at
}
