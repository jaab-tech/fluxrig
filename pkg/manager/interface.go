// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package manager

import (
	"context"
	"errors"
	"time"
)

// ErrVersionExists reports an import whose name:tag already names other
// content. A version is immutable: change the content, change the tag.
var ErrVersionExists = errors.New("version already exists with different content")

// Manager handles the lifecycle of Specs and Scenarios
type Manager interface {
	// Import snapshots a local spec file into the CAS and assigns it a name:tag.
	// Returns hash, finalName, finalTag, error.
	Import(ctx context.Context, filePath, name, tag string) (hash string, finalName string, finalTag string, err error)

	// ImportContent stores a spec that is already in hand — one that arrived over
	// the bus rather than being read from disk. Same rules as Import: the
	// document's declared version becomes the tag, and a tag that already names
	// different content is refused.
	ImportContent(ctx context.Context, content []byte, name, tag string) (hash string, finalName string, finalTag string, err error)

	// ImportScenario snapshots a local scenario file into the CAS and assigns it a name:tag.
	// Returns hash, finalName, finalTag, error.
	ImportScenario(ctx context.Context, filePath, name, tag string) (hash string, finalName string, finalTag string, err error)

	// Load retrieves the content of a spec/scenario by URN (e.g. "visa:latest" or "sha256:...")
	Load(ctx context.Context, urn string) (content []byte, err error)

	// Export resolves a URN and writes its content to the given output path.
	Export(ctx context.Context, urn, outputPath string) error

	// List returns all known artifacts, of every kind. Callers that serve one
	// kind must filter: the spec listing showed scenarios as specs for as long
	// as both were in one index and nothing said which was which.
	List(ctx context.Context) ([]ArtifactInfo, error)

	// History returns every version of one artifact, newest version first.
	// Ordering is by semver, not by import time: a patch to an old branch is
	// imported after a newer release and is not newer than it.
	History(ctx context.Context, kind Kind, name string) ([]ArtifactInfo, error)
}

// ScenarioContentImporter is implemented by a store that files scenarios in the
// content store. A store that does not implement it (the shared spec store of a
// cluster, which keeps scenarios in the registry) refuses a scenario upload.
type ScenarioContentImporter interface {
	// ImportScenarioContent stores a scenario that arrived as bytes. The name
	// and tag come from the document, or from the arguments when they are set.
	ImportScenarioContent(ctx context.Context, content []byte, name, tag string) (hash string, finalName string, finalTag string, err error)
}

// ErrNotFound reports a name or tag the store does not hold.
var ErrNotFound = errors.New("artifact not found")

// ScenarioReader is implemented by a store that reads a scenario of the content
// store by name and tag, with "latest" for the highest version. Specs are read
// through Load; this reads scenarios only, so a spec and a scenario of one name
// are never confused.
type ScenarioReader interface {
	LoadScenario(ctx context.Context, name, tag string) ([]byte, error)
}

// ScenarioLister is implemented by a store that lists every version of every
// scenario it holds. List answers for specs in the shared store of a cluster and
// for every kind in a local one; this answers for scenarios in both.
type ScenarioLister interface {
	ListScenarios(ctx context.Context) ([]ArtifactInfo, error)
}

// Kind is what an artifact is. The store holds specs and scenarios in one index
// and they are not interchangeable.
type Kind string

const (
	KindSpec     Kind = "spec"
	KindScenario Kind = "scenario"
)

// ArtifactInfo is one version of one artifact, with what the store knows about
// it. The attributes are what the store recorded, not what can be inferred: an
// artifact imported before the store recorded a date has none, and saying so is
// more use than a file timestamp presented as an import date.
type ArtifactInfo struct {
	Kind Kind   `json:"kind"`
	Name string `json:"name"`
	Tag  string `json:"tag"`
	Hash string `json:"hash"`

	// ImportedAt is zero for anything imported before the store kept dates.
	ImportedAt time.Time `json:"imported_at,omitzero"`
	// Size of the stored document in bytes; zero when unrecorded.
	Size int64 `json:"size,omitempty"`
	// Title is the human name the document declares, which is not the reference
	// it is filed under: "ISO 8583:1987 (ASCII)" is filed as iso8583-v87-ascii.
	Title string `json:"title,omitempty"`
	// Protocol is what a spec speaks. Empty for a scenario.
	Protocol string `json:"protocol,omitempty"`
	// Latest reports whether this version is the one `latest` resolves to.
	Latest bool `json:"latest,omitempty"`
	// Retired is set on a version an operator withdrew. Its bytes stay in the
	// store, so what ran can still be read, but it is not activated again.
	Retired *Retirement `json:"retired,omitempty"`
}

// Retirement records who withdrew a version, when, and why.
type Retirement struct {
	At     time.Time `json:"at"`
	By     string    `json:"by,omitempty"`
	Reason string    `json:"reason,omitempty"`
}

// Retirer is implemented by a store that marks versions retired. The mark does
// not touch the bytes or what "latest" resolves to: it says the version must
// not be activated again. A nil mark restores the version.
type Retirer interface {
	SetRetired(ctx context.Context, kind Kind, name, tag string, mark *Retirement) error
}
