// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package calm

import "time"

const (
	// CCCControlURL is the requirement of a control of the FINOS Common Cloud
	// Controls, as the config of a control detail follows it.
	CCCControlURL = DefinitionBase + "ccc-control.json"
	// EvaluationSchema is the CALM standard of a control evaluation.
	EvaluationSchema = "https://calm.finos.org/standards/control-evaluation/1.0/control-evaluation.decorator.standard.json"

	evaluationType     = "control-evaluation"
	targetArchitecture = "architecture"
)

// The results a control evaluation can have. The standard has no partial one:
// a control that is met in part is StatusNotMet, with a finding for each check
// that failed.
const (
	StatusMet           = "met"
	StatusNotMet        = "not-met"
	StatusNotApplicable = "not-applicable"
)

// Control is a control of a node, under a key of Node.Controls.
type Control struct {
	Description  string          `json:"description"`
	Requirements []ControlDetail `json:"requirements"`
}

// ControlDetail says how the node meets one requirement: Config follows the
// document at RequirementURL.
type ControlDetail struct {
	RequirementURL string        `json:"requirement-url"`
	Config         ControlConfig `json:"config"`
}

// ControlConfig is the config of a control of the FINOS Common Cloud Controls.
type ControlConfig struct {
	ControlID string `json:"control-id"`
	Name      string `json:"name"`
	// Description says what fluxrig does for the control.
	Description string `json:"description"`
	// URL is the page of the control, at the version of the catalog.
	URL string `json:"url"`
	// Responsibility is "fluxrig", or "operator" for a control that is met
	// outside the Mixer, which the Mixer does not evaluate.
	Responsibility string `json:"responsibility"`
}

// Evaluation is the result of the evaluation of one control: a CALM decorator
// that follows EvaluationSchema.
type Evaluation struct {
	Schema     string         `json:"$schema"`
	UniqueID   string         `json:"unique-id"`
	Type       string         `json:"type"`
	TargetType []string       `json:"target-type"`
	Target     []string       `json:"target"`
	AppliesTo  []string       `json:"applies-to"`
	Data       EvaluationData `json:"data"`
}

// EvaluationData is what an evaluation found.
type EvaluationData struct {
	Control     EvaluatedControl `json:"control"`
	Status      string           `json:"status" enums:"met,not-met,not-applicable"`
	EvaluatedAt time.Time        `json:"evaluated-at"`
	// Findings says why a control is not met, one for each check that failed.
	Findings []Finding `json:"findings,omitempty"`
	// Passed names the checks that passed. The standard leaves room for it, and
	// without it a control met in part reads as one that nothing covers.
	Passed []Finding        `json:"passed,omitempty"`
	Engine EvaluationEngine `json:"engine"`
}

// EvaluatedControl names the control in the architecture and in its catalog.
type EvaluatedControl struct {
	UniqueID       string `json:"unique-id"`
	ControlID      string `json:"control-id"`
	RequirementURL string `json:"requirement-url"`
	AttachedTo     string `json:"attached-to"`
}

// Finding is one check of an evaluation.
type Finding struct {
	Subject     string `json:"subject"`
	Check       string `json:"check"`
	Description string `json:"description"`
	Cause       string `json:"cause,omitempty"`
}

// EvaluationEngine is what evaluated the control.
type EvaluationEngine struct {
	Name    string `json:"name"`
	Version string `json:"version,omitempty"`
}

// WithMixerControls puts controls on the node of the Mixer.
func WithMixerControls(controls map[string]Control) Option {
	return func(g *generator) { g.mixerControls = controls }
}

// MixerID is the unique-id of the node of the Mixer. It is empty for a document
// without one.
func (a *Architecture) MixerID() string {
	for _, n := range a.Nodes {
		if inner, ok := n.Metadata[MetadataKey].(map[string]any); ok && inner["kind"] == KindMixer {
			return n.UniqueID
		}
	}
	return ""
}

// NewEvaluation is an evaluation of one control of a node of the architecture
// at target.
func NewEvaluation(target, node, key, controlID string, at time.Time) Evaluation {
	at = at.UTC().Truncate(time.Second)
	return Evaluation{
		Schema:     EvaluationSchema,
		UniqueID:   "eval-" + at.Format("20060102T150405Z") + "-" + key,
		Type:       evaluationType,
		TargetType: []string{targetArchitecture},
		Target:     []string{target},
		AppliesTo:  []string{node},
		Data: EvaluationData{
			Control:     EvaluatedControl{UniqueID: key, ControlID: controlID, RequirementURL: CCCControlURL, AttachedTo: node},
			EvaluatedAt: at,
		},
	}
}
