// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package forward

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/jaab-tech/fluxrig/pkg/manager"
)

// SpecImporter is what the holder runs a forwarded spec import against.
type SpecImporter interface {
	ImportContent(ctx context.Context, content []byte, name, tag string) (hash, finalName, finalTag string, err error)
}

// Specs wraps a spec store whose imports are control writes. When this Mixer
// does not hold the lease, an import is forwarded to the holder, so one
// writer allocates versions for the whole cluster. Reads stay local: the
// store they read is the shared one.
type Specs struct {
	manager.Manager
	fwd    *Forwarder
	holder Holder
}

// NewSpecs wraps local. holder nil means pass-through.
func NewSpecs(local manager.Manager, fwd *Forwarder, holder Holder) *Specs {
	return &Specs{Manager: local, fwd: fwd, holder: holder}
}

func (s *Specs) forwarding() bool {
	return s.fwd != nil && s.holder != nil && !s.holder.Held()
}

// ImportContent imports locally on the holder, and forwards elsewhere.
func (s *Specs) ImportContent(ctx context.Context, content []byte, name, tag string) (string, string, string, error) {
	if !s.forwarding() {
		return s.Manager.ImportContent(ctx, content, name, tag)
	}
	resp, err := s.fwd.Do(ctx, Request{Op: OpImportSpec, SpecContent: content, SpecName: name, SpecTag: tag})
	if err != nil {
		return "", "", "", err
	}
	if errResp := ErrorOf(resp.ErrorCode, resp.ErrorText); errResp != nil {
		return "", "", "", errResp
	}
	return resp.SpecHash, resp.SpecName, resp.SpecTag, nil
}

// ImportScenarioContent uploads a scenario on the holder, and forwards it from
// a Mixer that does not hold the lease, as ImportContent does for a spec.
func (s *Specs) ImportScenarioContent(ctx context.Context, content []byte, name, tag string) (string, string, string, error) {
	if !s.forwarding() {
		imp, ok := s.Manager.(manager.ScenarioContentImporter)
		if !ok {
			return "", "", "", fmt.Errorf("forward: this store holds no scenarios")
		}
		return imp.ImportScenarioContent(ctx, content, name, tag)
	}
	resp, err := s.fwd.Do(ctx, Request{Op: OpImportScenario, SpecContent: content, SpecName: name, SpecTag: tag})
	if err != nil {
		return "", "", "", err
	}
	if errResp := ErrorOf(resp.ErrorCode, resp.ErrorText); errResp != nil {
		return "", "", "", errResp
	}
	return resp.SpecHash, resp.SpecName, resp.SpecTag, nil
}

// SetRetired marks a version on the holder, and forwards it from a Mixer that
// does not hold the lease, as an import is.
func (s *Specs) SetRetired(ctx context.Context, kind manager.Kind, name, tag string, mark *manager.Retirement) error {
	if !s.forwarding() {
		r, ok := s.Manager.(manager.Retirer)
		if !ok {
			return fmt.Errorf("forward: this store does not retire versions")
		}
		return r.SetRetired(ctx, kind, name, tag, mark)
	}
	resp, err := s.fwd.Do(ctx, Request{Op: OpSetRetired, ArtifactKind: string(kind), SpecName: name, SpecTag: tag, Retirement: mark})
	if err != nil {
		return err
	}
	return ErrorOf(resp.ErrorCode, resp.ErrorText)
}

// ListScenarios lists the scenarios of the store on this Mixer. Reads stay local.
func (s *Specs) ListScenarios(ctx context.Context) ([]manager.ArtifactInfo, error) {
	l, ok := s.Manager.(manager.ScenarioLister)
	if !ok {
		return nil, fmt.Errorf("forward: this store holds no scenarios")
	}
	return l.ListScenarios(ctx)
}

// LoadScenario reads a scenario from the store on this Mixer. Reads stay local,
// as for specs: the shared store is the same for every Mixer of the cluster.
func (s *Specs) LoadScenario(ctx context.Context, name, tag string) ([]byte, error) {
	r, ok := s.Manager.(manager.ScenarioReader)
	if !ok {
		return nil, fmt.Errorf("forward: this store holds no scenarios")
	}
	return r.LoadScenario(ctx, name, tag)
}

// Import reads a file and imports it as ImportContent does. A document that
// declares no name takes the file name.
func (s *Specs) Import(ctx context.Context, filePath, name, tag string) (string, string, string, error) {
	content, err := os.ReadFile(filepath.Clean(filePath))
	if err != nil {
		return "", "", "", fmt.Errorf("forward: read %s: %w", filePath, err)
	}
	if name == "" && manager.ParseHeader(content).Name == "" {
		base := filepath.Base(filePath)
		name = strings.TrimSuffix(base, filepath.Ext(base))
	}
	return s.ImportContent(ctx, content, name, tag)
}

var (
	_ manager.Manager = (*Specs)(nil)
	_ manager.Retirer = (*Specs)(nil)
)
