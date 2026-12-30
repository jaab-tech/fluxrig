// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/tapstore"
)

// TapStore is the store of the kept tap records.
type TapStore interface {
	Query(ctx context.Context, q tapstore.Query, now time.Time) ([]tapstore.Row, int64, error)
	Usage(ctx context.Context, now time.Time) ([]tapstore.Usage, error)
	Histogram(ctx context.Context, q tapstore.Query, width time.Duration, now time.Time) ([]tapstore.Bucket, error)
	Purge(ctx context.Context, p tapstore.Purge) (int64, error)
}

// SetTapStore attaches the store of the kept tap records. Without it, the
// routes of the stored records answer 501.
func (s *Server) SetTapStore(store TapStore) { s.tapStore = store }

// TapRecordsResponse is a page of stored tap records.
type TapRecordsResponse struct {
	// Total is how many records match, before limit and offset.
	Total int64 `json:"total" example:"1250"`
	// Records are the records as the Rack published them, newest first unless
	// the request asks for the oldest first.
	Records []json.RawMessage `json:"records" swaggertype:"array,object"`
}

// TapStoragePort is what the store holds for one port of one gear.
type TapStoragePort struct {
	Rack  string `json:"rack" example:"rack-switch"`
	Gear  string `json:"gear" example:"encode-request"`
	Port  string `json:"port" example:"out"`
	Files int    `json:"files" example:"12"`
	Bytes int64  `json:"bytes" example:"482113"`
	// Rows counts the records that have not expired.
	Rows   int64      `json:"rows" example:"1250"`
	Oldest *time.Time `json:"oldest,omitempty"`
	Newest *time.Time `json:"newest,omitempty"`
}

// TapStorageResponse is what the store of the kept tap records holds.
type TapStorageResponse struct {
	MaxKeep string           `json:"max_keep" example:"24h"`
	MaxRows int64            `json:"max_rows" example:"1000000"`
	Ports   []TapStoragePort `json:"ports"`
}

// TapPurgeResponse is the answer to a purge.
type TapPurgeResponse struct {
	// Rows is how many records the purge removed, expired ones included.
	Rows int64 `json:"rows" example:"1250"`
}

func (s *Server) tapStoreOff(w http.ResponseWriter) bool {
	if s.tapStore == nil {
		http.Error(w, "this Mixer does not store tap records: tap.store.enabled is off", http.StatusNotImplemented)
		return true
	}
	return false
}

func parseTime(q url.Values, name string) (time.Time, error) {
	v := q.Get(name)
	if v == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s must be an RFC 3339 time, got %q", name, v)
	}
	return t, nil
}

func parseCount(q url.Values, name string) (int, error) {
	v := q.Get(name)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s must be a whole number that is not negative, got %q", name, v)
	}
	return n, nil
}

// tapQuery reads a search of the stored records from the query string.
func (s *Server) tapQuery(r *http.Request) (tapstore.Query, error) {
	q := r.URL.Query()
	tq := tapstore.Query{
		Rack: q.Get("rack"), Gear: q.Get("gear"), Port: q.Get("port"), MsgID: q.Get("message_id"), RequestID: q.Get("request_id"),
		Message: q.Get("message"), Dir: q.Get("direction"),
	}
	if err := tapScope(tq.Rack, tq.Gear, tq.Port); err != nil {
		return tq, err
	}
	if tq.Dir != "" && tq.Dir != "in" && tq.Dir != "out" {
		return tq, fmt.Errorf("direction must be in or out, got %q", tq.Dir)
	}
	switch q.Get("order") {
	case "", "newest":
	case "oldest":
		tq.Oldest = true
	default:
		return tq, fmt.Errorf("order must be newest or oldest, got %q", q.Get("order"))
	}
	var err error
	if tq.From, err = parseTime(q, "from"); err != nil {
		return tq, err
	}
	if tq.To, err = parseTime(q, "to"); err != nil {
		return tq, err
	}
	if tq.Limit, err = parseCount(q, "limit"); err != nil {
		return tq, err
	}
	if tq.Offset, err = parseCount(q, "offset"); err != nil {
		return tq, err
	}
	maxPage := s.cfg.Tap.Store.MaxPage
	if tq.Limit == 0 {
		tq.Limit = min(100, maxPage)
	}
	if tq.Limit > maxPage {
		return tq, fmt.Errorf("limit must be at most tap.store.max_page, %d", maxPage)
	}
	scope, ok := SessionScope(r.Context())
	tq.MaskedOnly = ok && scope == ScopeRead
	return tq, nil
}

// handleTapRecords godoc
// @Summary Read the stored tap records
// @Description Returns the records of the taps opened with a keep, as this Mixer stores them, newest first. Expired records are not returned. A read session gets the masked records only. A read that returns clear records is recorded in the audit trail.
// @Tags taps
// @Produce json
// @Param rack query string false "Rack name"
// @Param gear query string false "Gear name. Needs rack"
// @Param port query string false "Port name. Needs gear"
// @Param from query string false "RFC 3339 time the tap saw the record, inclusive"
// @Param to query string false "RFC 3339 time the tap saw the record, exclusive"
// @Param message_id query string false "fluxID of the message"
// @Param request_id query string false "fluxID of the request a reply pairs with"
// @Param message query string false "Message type, such as an MTI"
// @Param direction query string false "in or out"
// @Param order query string false "newest (default) or oldest"
// @Param limit query int false "Records in the page (default 100, at most tap.store.max_page)"
// @Param offset query int false "Records to skip"
// @Success 200 {object} TapRecordsResponse
// @Failure 400 {string} string "A filter that cannot be read"
// @Failure 501 {string} string "tap.store.enabled is off"
// @Router /taps/records [get]
func (s *Server) handleTapRecords(w http.ResponseWriter, r *http.Request) {
	if s.tapStoreOff(w) {
		return
	}
	tq, err := s.tapQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	rows, total, err := s.tapStore.Query(r.Context(), tq, time.Now())
	if err != nil {
		s.writeError(w, err, "cannot read the stored tap records", http.StatusInternalServerError)
		return
	}
	resp := TapRecordsResponse{Total: total, Records: make([]json.RawMessage, 0, len(rows))}
	clear := 0
	for _, row := range rows {
		resp.Records = append(resp.Records, json.RawMessage(row.Record))
		if row.Clear {
			clear++
		}
	}
	if clear > 0 {
		s.emit(r.Context(), record.Event{Action: "tap.records.read", Object: tapObject(tq.Rack, tq.Gear, tq.Port),
			Attrs: map[string]string{"query": r.URL.RawQuery, "clear_records": strconv.Itoa(clear)}})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// TapHistogramBucket is how many stored records the taps saw in one interval.
type TapHistogramBucket struct {
	At    time.Time `json:"at" example:"2026-12-20T16:42:00Z"`
	Count int64     `json:"count" example:"118"`
}

// TapHistogramResponse counts the stored records by interval, oldest first.
// An interval with no record is absent.
type TapHistogramResponse struct {
	Interval string               `json:"interval" example:"1m0s"`
	Total    int64                `json:"total" example:"1250"`
	Buckets  []TapHistogramBucket `json:"buckets"`
}

// maxHistogramBuckets bounds the intervals one histogram may span.
const maxHistogramBuckets = 10000

// handleTapHistogram godoc
// @Summary Count the stored tap records by interval
// @Description Counts the stored records that a records query with the same filters would return, by interval, oldest first, so a client can draw what is stored before it reads it. The intervals start on multiples of their width. A read session counts the masked records only.
// @Tags taps
// @Produce json
// @Param rack query string false "Rack name"
// @Param gear query string false "Gear name. Needs rack"
// @Param port query string false "Port name. Needs gear"
// @Param from query string false "RFC 3339 time the tap saw the record, inclusive"
// @Param to query string false "RFC 3339 time the tap saw the record, exclusive"
// @Param message query string false "Message type, such as an MTI"
// @Param direction query string false "in or out"
// @Param interval query string false "Width of an interval, a second or longer (default 1m)"
// @Success 200 {object} TapHistogramResponse
// @Failure 400 {string} string "A filter that cannot be read, or too many intervals"
// @Failure 501 {string} string "tap.store.enabled is off"
// @Router /taps/records/histogram [get]
func (s *Server) handleTapHistogram(w http.ResponseWriter, r *http.Request) {
	if s.tapStoreOff(w) {
		return
	}
	tq, err := s.tapQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	width := time.Minute
	if v := r.URL.Query().Get("interval"); v != "" {
		d, errParse := time.ParseDuration(v)
		if errParse != nil || d < time.Second || d%time.Second != 0 {
			http.Error(w, fmt.Sprintf("interval must be a whole number of seconds, a second or longer, got %q", v), http.StatusBadRequest)
			return
		}
		width = d
	}
	now := time.Now()
	if !tq.From.IsZero() {
		to := tq.To
		if to.IsZero() {
			to = now
		}
		if to.Sub(tq.From)/width > maxHistogramBuckets {
			http.Error(w, fmt.Sprintf("the range spans more than %d intervals: give a wider interval", maxHistogramBuckets), http.StatusBadRequest)
			return
		}
	}
	buckets, err := s.tapStore.Histogram(r.Context(), tq, width, now)
	if err != nil {
		s.writeError(w, err, "cannot count the stored tap records", http.StatusInternalServerError)
		return
	}
	resp := TapHistogramResponse{Interval: width.String(), Buckets: make([]TapHistogramBucket, 0, len(buckets))}
	for _, b := range buckets {
		resp.Buckets = append(resp.Buckets, TapHistogramBucket{At: b.At, Count: b.Count})
		resp.Total += b.Count
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// handleTapStorage godoc
// @Summary Count the stored tap records
// @Description Returns what this Mixer stores of the taps opened with a keep, by port: the files, their size, and the records that have not expired with the oldest and the newest.
// @Tags taps
// @Produce json
// @Success 200 {object} TapStorageResponse
// @Failure 501 {string} string "tap.store.enabled is off"
// @Router /taps/storage [get]
func (s *Server) handleTapStorage(w http.ResponseWriter, r *http.Request) {
	if s.tapStoreOff(w) {
		return
	}
	usage, err := s.tapStore.Usage(r.Context(), time.Now())
	if err != nil {
		s.writeError(w, err, "cannot count the stored tap records", http.StatusInternalServerError)
		return
	}
	resp := TapStorageResponse{MaxKeep: s.cfg.Tap.Store.MaxKeep, MaxRows: s.cfg.Tap.Store.MaxRows, Ports: make([]TapStoragePort, 0, len(usage))}
	for _, u := range usage {
		p := TapStoragePort{Rack: u.Rack, Gear: u.Gear, Port: u.Port, Files: u.Files, Bytes: u.Bytes, Rows: u.Rows}
		if u.Rows > 0 {
			oldest, newest := u.Oldest, u.Newest
			p.Oldest, p.Newest = &oldest, &newest
		}
		resp.Ports = append(resp.Ports, p)
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// handleTapPurge godoc
// @Summary Remove stored tap records
// @Description Removes the stored records of a Rack, of a gear, of a port, or seen before a time. A request with no filter must say all=true. A file that holds records on both sides of before is written again with the later ones. The Mixer that writes the store does the purge: a Mixer without the lease forwards it. The audit trail records the purge, with its filters and the records it removed.
// @Tags taps
// @Produce json
// @Param rack query string false "Rack name"
// @Param gear query string false "Gear name. Needs rack"
// @Param port query string false "Port name. Needs gear"
// @Param before query string false "RFC 3339 time: remove the records seen before it"
// @Param all query bool false "Remove every stored record. Needed when no other filter is given"
// @Success 200 {object} TapPurgeResponse
// @Failure 400 {string} string "A filter that cannot be read, or no filter without all=true"
// @Failure 501 {string} string "tap.store.enabled is off"
// @Failure 503 {string} string "No Mixer writes the store now: retry after Retry-After"
// @Router /taps/records [delete]
func (s *Server) handleTapPurge(w http.ResponseWriter, r *http.Request) {
	if s.tapStoreOff(w) {
		return
	}
	q := r.URL.Query()
	p := tapstore.Purge{Rack: q.Get("rack"), Gear: q.Get("gear"), Port: q.Get("port")}
	if err := tapScope(p.Rack, p.Gear, p.Port); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	before, err := parseTime(q, "before")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p.Before = before
	if p.Rack == "" && p.Before.IsZero() && q.Get("all") != "true" {
		http.Error(w, "a purge with no rack and no before removes every stored record: say all=true", http.StatusBadRequest)
		return
	}
	rows, err := s.tapStore.Purge(r.Context(), p)
	if err != nil {
		s.writeError(w, err, "the purge did not finish: "+err.Error(), errorStatus(err, http.StatusInternalServerError))
		if rows == 0 {
			return
		}
	}
	attrs := map[string]string{"rows": strconv.FormatInt(rows, 10)}
	if p.Rack != "" {
		attrs["rack"] = p.Rack
	}
	if p.Gear != "" {
		attrs["gear"] = p.Gear
	}
	if p.Port != "" {
		attrs["port"] = p.Port
	}
	if !p.Before.IsZero() {
		attrs["before"] = p.Before.UTC().Format(time.RFC3339Nano)
	}
	s.emit(r.Context(), record.Event{Action: "tap.records.purge", Object: tapObject(p.Rack, p.Gear, p.Port), Attrs: attrs})
	if err != nil {
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(TapPurgeResponse{Rows: rows})
}

// tapObject names what a read or a purge of the stored records covers.
func tapObject(rack, gear, port string) string {
	switch {
	case rack == "":
		return "*"
	case gear == "":
		return rack
	case port == "":
		return rack + "/" + gear
	}
	return rack + "/" + gear + "/" + port
}

// tapScope refuses a gear without its Rack and a port without its gear: a
// gear is named within a Rack, and a port within a gear.
func tapScope(rack, gear, port string) error {
	switch {
	case gear != "" && rack == "":
		return errors.New("a gear is named within a Rack: give rack too")
	case port != "" && gear == "":
		return errors.New("a port is named within a gear: give gear too")
	}
	return nil
}

// checkScenarioTaps refuses a scenario whose taps this Mixer cannot store as
// the scenario says.
func (s *Server) checkScenarioTaps(sc *registry.Scenario) error {
	if s.cfg == nil {
		return nil
	}
	ts := s.cfg.Tap.Store
	return sc.CheckTaps(registry.TapLimits{Enabled: ts.Enabled, MaxKeep: ts.KeepLimit(), KeepClear: ts.KeepClear})
}
