// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/manager"
	"github.com/jaab-tech/fluxrig/pkg/registry"
)

// LogStats counts the logs of a window, in total, by severity and by entity.
type LogStats struct {
	// Since and Until are the window counted. Until is absent when the window
	// runs to now.
	Since time.Time  `json:"since" example:"2026-12-15T09:00:00Z"`
	Until *time.Time `json:"until,omitempty" example:"2026-12-15T10:00:00Z"`
	// Total is the number of logs in the window.
	Total int64 `json:"total" example:"130"`
	// BySeverity counts the logs at each severity, in upper case.
	BySeverity map[string]int64 `json:"by_severity"`
	// Entities counts the logs of each entity, the most first.
	Entities []EntityLogCount `json:"entities"`
}

// EntityLogCount is the count of logs of one entity.
type EntityLogCount struct {
	EntityName string           `json:"entity_name" example:"sim-node-01"`
	Total      int64            `json:"total" example:"64"`
	BySeverity map[string]int64 `json:"by_severity"`
}

// queryTime reads a time parameter: an RFC 3339 time, or a duration back
// from now. An absent parameter is the zero time.
func queryTime(q url.Values, k string, now time.Time) (time.Time, error) {
	v := q.Get(k)
	if v == "" {
		return time.Time{}, nil
	}
	if t, err := time.Parse(time.RFC3339, v); err == nil {
		return t, nil
	}
	if d, err := time.ParseDuration(v); err == nil {
		return now.Add(-d), nil
	}
	return time.Time{}, fmt.Errorf("%s: %q is not an RFC 3339 time or a duration", k, v)
}

// handleLogStats counts the logs of a window by severity and by entity.
//
//	@Summary		Count the logs of a window
//	@Description	Counts the logs that the Mixer holds for a window, in total, by severity and by entity. The window is the same as for GET /telemetry/logs, and the default is the last 24 hours.
//	@Tags			telemetry
//	@Produce		json
//	@Param			since		query		string	false	"Start of the window: an RFC 3339 time or a duration back from now, for example 1h"
//	@Param			until		query		string	false	"End of the window, as since. The default is now"
//	@Param			entity		query		[]string	false	"Count the logs of these entities only. Repeat it for several" collectionFormat(multi)
//	@Param			min_level	query		string		false	"Count this level and every level above it: TRACE, DEBUG, INFO, WARN or ERROR"
//	@Param			level		query		[]string	false	"Count these levels only. Repeat it for several" collectionFormat(multi)
//	@Param			q			query		string		false	"Count the lines with this text in the body or the attributes, ignoring case"
//	@Param			attr		query		[]string	false	"key=value: count the lines whose attribute key contains value, ignoring case. Repeat it for several" collectionFormat(multi)
//	@Param			message_id	query		string		false	"Count the lines of this message (the flux_id attribute)"
//	@Param			trace_id	query		string		false	"Count the lines of this trace"
//	@Success		200			{object}	LogStats
//	@Failure		400			{string}	string	"a parameter is not valid"
//	@Failure		501			{string}	string	"the telemetry goes to an OpenTelemetry collector"
//	@Failure		503			{string}	string	"the store does not answer: retry"
//	@Router			/telemetry/logs/stats [get]
func (s *Server) handleLogStats(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	now := time.Now()
	since, err := queryTime(q, "since", now)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	until, err := queryTime(q, "until", now)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if since.IsZero() {
		// The default of the log query, said in the answer.
		since = now.Add(-registry.DefaultLogWindow)
	}

	lq, err := logFilterQuery(q)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	lq.Since, lq.Until = since, until
	counts, err := s.reg.LogStats(r.Context(), lq)
	switch {
	case errors.Is(err, registry.ErrTelemetryElsewhere):
		http.Error(w, err.Error(), http.StatusNotImplemented)
		return
	case errors.Is(err, registry.ErrUnknownLevel), errors.Is(err, registry.ErrBadLogQuery):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	case err != nil:
		s.writeError(w, err, err.Error(), errorStatus(err, http.StatusInternalServerError))
		return
	}

	out := LogStats{Since: since.UTC(), BySeverity: map[string]int64{}, Entities: []EntityLogCount{}}
	if !until.IsZero() {
		u := until.UTC()
		out.Until = &u
	}
	byEntity := map[string]*EntityLogCount{}
	for _, c := range counts {
		e, ok := byEntity[c.EntityName]
		if !ok {
			e = &EntityLogCount{EntityName: c.EntityName, BySeverity: map[string]int64{}}
			byEntity[c.EntityName] = e
		}
		e.BySeverity[c.Severity] += c.Count
		e.Total += c.Count
		out.BySeverity[c.Severity] += c.Count
		out.Total += c.Count
	}
	for _, e := range byEntity {
		out.Entities = append(out.Entities, *e)
	}
	sort.Slice(out.Entities, func(i, j int) bool {
		if out.Entities[i].Total != out.Entities[j].Total {
			return out.Entities[i].Total > out.Entities[j].Total
		}
		return out.Entities[i].EntityName < out.Entities[j].EntityName
	})

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(out)
}

// StoreStats totals what the Mixer's stores hold, by kind.
type StoreStats struct {
	Kinds []StoreKindStats `json:"kinds"`
}

// StoreKindStats totals one kind of stored object.
type StoreKindStats struct {
	// Kind is spec, scenario or wasm.
	Kind string `json:"kind" example:"spec"`
	// Names is the number of distinct names. A Wasm module has no name, so
	// for wasm it is the number of modules.
	Names int `json:"names" example:"3"`
	// Versions is the number of stored objects.
	Versions int `json:"versions" example:"5"`
	// Bytes is the size of the stored objects. An object stored before the
	// store kept sizes counts as zero.
	Bytes int64 `json:"bytes" example:"98304"`
	// Error says why this kind could not be read. The other kinds are still
	// counted.
	Error string `json:"error,omitempty"`
}

func totalArtifacts(kind manager.Kind, items []manager.ArtifactInfo) StoreKindStats {
	st := StoreKindStats{Kind: string(kind)}
	names := map[string]bool{}
	for _, it := range items {
		if it.Kind != kind {
			continue
		}
		names[it.Name] = true
		st.Versions++
		st.Bytes += it.Size
	}
	st.Names = len(names)
	return st
}

// handleStoreStats totals the specs, the scenarios and the Wasm modules that
// the Mixer holds.
//
//	@Summary		Total what the stores hold
//	@Description	For specs, scenarios and Wasm modules: the number of names, of stored versions, and their size in bytes. A kind that cannot be read carries an error, and the other kinds are still counted.
//	@Tags			store
//	@Produce		json
//	@Success		200	{object}	StoreStats
//	@Router			/store/stats [get]
func (s *Server) handleStoreStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	specs := StoreKindStats{Kind: string(manager.KindSpec)}
	scenarios := StoreKindStats{Kind: string(manager.KindScenario)}
	switch {
	case s.specs == nil:
		specs.Error = "no content store is configured"
		scenarios.Error = specs.Error
	default:
		if items, err := s.specs.List(ctx); err != nil {
			specs.Error = err.Error()
		} else {
			specs = totalArtifacts(manager.KindSpec, items)
		}
		// List holds the scenarios of a local store but not of the shared
		// store of a cluster. ListScenarios answers for both.
		if lister, ok := s.specs.(manager.ScenarioLister); !ok {
			scenarios.Error = "this store holds no scenarios in the content store"
		} else if items, err := lister.ListScenarios(ctx); err != nil {
			scenarios.Error = err.Error()
		} else {
			scenarios = totalArtifacts(manager.KindScenario, items)
		}
	}

	wasm := StoreKindStats{Kind: "wasm"}
	if s.wasmCatalog == nil {
		wasm.Error = "the Wasm catalog is not initialized"
	} else if mods, err := s.wasmCatalog.List(ctx); err != nil {
		wasm.Error = err.Error()
	} else {
		for _, m := range mods {
			wasm.Names++
			wasm.Versions++
			wasm.Bytes += int64(m.SizeBytes)
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(StoreStats{Kinds: []StoreKindStats{specs, scenarios, wasm}})
}

// logFilterQuery reads the log filters that GET /telemetry/logs and its
// counts share. One entity is EntityName; several are Entities.
func logFilterQuery(q url.Values) (registry.LogQuery, error) {
	lq := registry.LogQuery{
		MinLevel:  q.Get("min_level"),
		Levels:    q["level"],
		Text:      q.Get("q"),
		MessageID: q.Get("message_id"),
		TraceID:   q.Get("trace_id"),
	}
	switch names := q["entity"]; len(names) {
	case 0:
	case 1:
		lq.EntityName = names[0]
	default:
		lq.Entities = names
	}
	for _, a := range q["attr"] {
		key, value, ok := strings.Cut(a, "=")
		if !ok || strings.TrimSpace(key) == "" {
			return lq, fmt.Errorf("%w: attr %q: use key=value", registry.ErrBadLogQuery, a)
		}
		lq.Attrs = append(lq.Attrs, registry.AttrMatch{Key: strings.TrimSpace(key), Value: value})
	}
	return lq, nil
}
