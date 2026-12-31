// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/record"
)

// auditRead records an attempt to read the trail before the read runs, and
// returns a function that records its result. Reads of the trail are access to
// the record, so they carry the same obligation as the control plane's changes
// (CCC.Core.CN04): the attempt names its actor, time and filter.
func (s *Server) auditRead(ctx context.Context, action string, filter record.Filter, limit int) (func(error), error) {
	attrs := map[string]string{}
	if limit > 0 {
		attrs["limit"] = strconv.Itoa(limit)
	}
	if !filter.From.IsZero() {
		attrs["from"] = filter.From.Format(time.RFC3339)
	}
	if !filter.To.IsZero() {
		attrs["to"] = filter.To.Format(time.RFC3339)
	}
	if filter.SubjectPrefix != "" {
		attrs["subject"] = filter.SubjectPrefix
	}
	if len(filter.Attrs) > 0 {
		// The names of the attribute filters, not their values: a value may
		// be the very personal data the trail is protecting.
		keys := make([]string, 0, len(filter.Attrs))
		for k := range filter.Attrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		attrs["attr_keys"] = strings.Join(keys, ",")
	}
	return s.auditAttempt(ctx, action, "audit-trail", attrs)
}

// auditAttempt writes the start of an action on the trail and returns a
// function that writes its result. An attempt that cannot be recorded is
// refused, so an action the trail cannot account for does not happen. With no
// emitter (control-plane records off) there is no stream to write to, and the
// action runs unlogged; config refuses that combination when the trail is on.
func (s *Server) auditAttempt(ctx context.Context, action, object string, attrs map[string]string) (func(error), error) {
	return s.auditAttemptOf(ctx, "access", action, object, attrs)
}

// auditAttemptOf is auditAttempt for a record of type typ.
func (s *Server) auditAttemptOf(ctx context.Context, typ, action, object string, attrs map[string]string) (func(error), error) {
	if s.records == nil {
		return func(error) {}, nil
	}
	ev := record.Event{
		Type: typ, Action: action, Actor: actorOf(ctx),
		Object: object, Outcome: "requested", Attrs: attrs,
	}
	if err := s.records.Emit(ctx, ev); err != nil {
		return nil, fmt.Errorf("the attempt could not be recorded, so it was not run: %w", err)
	}
	// The result is written even when the client has gone away: the action
	// happened, so its outcome belongs in the trail.
	resultCtx := context.WithoutCancel(ctx)
	return func(resultErr error) {
		done := ev
		done.Outcome = "ok"
		if resultErr != nil {
			done.Outcome = "failed"
			done.Reason = resultErr.Error()
		}
		if err := s.records.Emit(resultCtx, done); err != nil {
			slog.Warn("record: the action result was not written", "action", action, "error", err)
		}
	}, nil
}

// statusRecorder remembers the status a handler wrote, so a wrapper can decide
// whether the action succeeded before it records it.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

// RecordsResponse is the answer to a record query.
type RecordsResponse struct {
	// Entries are the matching records, oldest first.
	Entries []RecordEntry `json:"entries"`
	// Seals is how many seals the answer was built from, so a caller can tell
	// an empty range from an empty chain.
	Seals int `json:"seals"`
	// MissingRanges and MissingSequences report records retention removed
	// before the sealer could read them. The response never hides these gaps.
	MissingRanges    int    `json:"missing_ranges"`
	MissingSequences uint64 `json:"missing_sequences"`
	// Truncated reports that the request hit its limit and matching entries
	// were left out: the later ones, or the earlier ones with latest=true.
	Truncated bool `json:"truncated"`
}

// RecordEntry is one audit record as the trail holds it.
type RecordEntry struct {
	Subject   string          `json:"subject"`
	Seq       uint64          `json:"seq"`
	Time      time.Time       `json:"time"`
	Record    json.RawMessage `json:"record,omitempty"`
	RecordRaw string          `json:"record_raw,omitempty"`
}

// RecordsVerifyResponse is the answer to a chain verification.
type RecordsVerifyResponse struct {
	Seals            int      `json:"seals"`
	Entries          int      `json:"entries"`
	Signers          []string `json:"signers"`
	MissingRanges    int      `json:"missing_ranges"`
	MissingSequences uint64   `json:"missing_sequences"`
	FirstSeq         uint64   `json:"first_seq,omitempty"`
	LastSeq          uint64   `json:"last_seq,omitempty"`
	// SinkHeadIndex is the newest seal the sink holds, when the sink was read
	// and matches the trail. Zero means no sink was read.
	SinkHeadIndex uint64 `json:"sink_head_index,omitempty"`
}

// handleRecords answers a search over the sealed chain: a time range, a
// subject prefix and attribute filters. It reads seals, never the raw stream,
// so what it answers is what the chain proves.
//
//	@Summary		Search the audit trail
//	@Description	Returns the sealed records that match a time range and attribute filters. The chain is verified before answering, so a trail that was altered answers 409 instead of entries.
//	@Tags			records
//	@Produce		json
//	@Param			from	query		string	false	"RFC 3339 start, inclusive"
//	@Param			to		query		string	false	"RFC 3339 end, inclusive"
//	@Param			subject	query		string	false	"Subject prefix"
//	@Param			attr	query		[]string	false	"key=value, repeatable"
//	@Param			limit	query		int		false	"Maximum entries"
//	@Param			latest	query		bool	false	"When the limit is reached, keep the latest matching entries and not the first"
//	@Success		200		{object}	RecordsResponse
//	@Failure		409		{string}	string	"the chain does not verify"
//	@Failure		501		{string}	string	"the audit trail is off"
//	@Router			/records [get]
func (s *Server) handleRecords(w http.ResponseWriter, r *http.Request) {
	if s.trail == nil {
		http.Error(w, "the audit trail is off", http.StatusNotImplemented)
		return
	}
	q := r.URL.Query()
	filter, err := parseRecordFilter(q)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.recordMetrics != nil {
		s.recordMetrics.QueryAttempt()
	}
	limit, err := s.recordLimit(q.Get("limit"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	byteLimit := s.cfg.Record.QueryMaxBytes
	if byteLimit <= 0 {
		byteLimit = 64 * 1024 * 1024
	}

	// A reader of what just happened wants the end of a long answer, not its start.
	latest := false
	if v := q.Get("latest"); v != "" {
		if latest, err = strconv.ParseBool(v); err != nil {
			http.Error(w, "latest must be true or false", http.StatusBadRequest)
			return
		}
	}

	finish, err := s.auditRead(r.Context(), "record.query", filter, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	resp := RecordsResponse{Entries: make([]RecordEntry, 0, limit)}
	var resultBytes int
	summary, walkErr := s.walkRecordChain(r, func(seal record.Seal) error {
		resp.MissingRanges += len(seal.Missing)
		for _, gap := range seal.Missing {
			resp.MissingSequences += gap.To - gap.From + 1
		}
		for _, e := range seal.Entries {
			if !filter.Match(e) {
				continue
			}
			if !latest && (len(resp.Entries) >= limit || resultBytes+len(e.Data) > byteLimit) {
				resp.Truncated = true
				continue
			}
			if latest && len(e.Data) > byteLimit {
				resp.Truncated = true
				continue
			}
			resultBytes += len(e.Data)
			out := RecordEntry{Subject: e.Subject, Seq: e.Seq, Time: e.Time}
			if json.Valid(e.Data) {
				out.Record = json.RawMessage(e.Data)
			} else {
				out.RecordRaw = string(e.Data)
			}
			resp.Entries = append(resp.Entries, out)
			// The oldest of those kept makes room for this one. Reached only
			// with latest: otherwise nothing is appended past the limits.
			for len(resp.Entries) > limit || resultBytes > byteLimit {
				resultBytes -= len(resp.Entries[0].Record) + len(resp.Entries[0].RecordRaw)
				resp.Entries = resp.Entries[1:]
				resp.Truncated = true
			}
		}
		return nil
	})
	finish(walkErr)
	if walkErr != nil {
		if s.recordMetrics != nil && errors.Is(walkErr, record.ErrInvalidChain) {
			s.recordMetrics.VerifyFailed()
		}
		status := http.StatusServiceUnavailable
		if errors.Is(walkErr, record.ErrInvalidChain) {
			status = http.StatusConflict
		}
		http.Error(w, walkErr.Error(), status)
		return
	}
	resp.Seals = summary.Seals
	if summary.Seals == 0 {
		resp.Entries = []RecordEntry{}
	}
	if s.recordMetrics != nil {
		s.recordMetrics.Query(len(resp.Entries))
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

// parseRecordFilter parses the common CP05/CP06 filters.
func parseRecordFilter(q url.Values) (record.Filter, error) {
	filter := record.Filter{SubjectPrefix: q.Get("subject")}
	if v := q.Get("from"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err != nil {
			return record.Filter{}, fmt.Errorf("from is not RFC 3339")
		} else {
			filter.From = t
		}
	}
	if v := q.Get("to"); v != "" {
		if t, err := time.Parse(time.RFC3339, v); err != nil {
			return record.Filter{}, fmt.Errorf("to is not RFC 3339")
		} else {
			filter.To = t
		}
	}
	attrs, err := record.AttrsFlag(q["attr"])
	if err != nil {
		return record.Filter{}, err
	}
	filter.Attrs = attrs
	return filter, nil
}

func (s *Server) recordLimit(raw string) (int, error) {
	limit := s.cfg.Record.QueryMaxEntries
	if limit <= 0 {
		limit = 10000
	}
	if raw != "" {
		requested, err := strconv.Atoi(raw)
		if err != nil || requested <= 0 {
			return 0, fmt.Errorf("limit must be a positive integer")
		}
		if requested > limit {
			return 0, fmt.Errorf("limit %d exceeds record.query_max_entries (%d)", requested, limit)
		}
		limit = requested
	}
	return limit, nil
}

// walkRecordChain reads one seal at a time, verifies it against the configured
// issuer set, and calls visit only after the seal passes. It keeps no seal
// history in memory.
func (s *Server) walkRecordChain(r *http.Request, visit func(record.Seal) error) (record.VerificationSummary, error) {
	v := record.NewChainVerifier(s.trailSigners)
	seen := false
	err := s.trail.WalkSeals(r.Context(), func(seal record.Seal) error {
		seen = true
		if err := v.Add(seal); err != nil {
			return err
		}
		if visit != nil {
			return visit(seal)
		}
		return nil
	})
	if err != nil {
		return record.VerificationSummary{}, err
	}
	if !seen {
		return record.VerificationSummary{}, nil
	}
	return v.Finish()
}

// handleRecordsVerify replays the chain and reports what it covers.
//
//	@Summary		Verify the audit chain
//	@Description	Replays the sealed chain: index order, hash links, entry digests and signatures. Answers 200 with what it covers, or 409 naming the seal that does not verify.
//	@Tags			records
//	@Produce		json
//	@Success		200		{object}	RecordsVerifyResponse
//	@Failure		409		{string}	string	"the chain does not verify"
//	@Failure		501		{string}	string	"the audit trail is off"
//	@Router			/records/verify [post]
func (s *Server) handleRecordsVerify(w http.ResponseWriter, r *http.Request) {
	if s.trail == nil {
		http.Error(w, "the audit trail is off", http.StatusNotImplemented)
		return
	}
	if s.recordMetrics != nil {
		s.recordMetrics.VerifyAttempt()
	}
	finish, err := s.auditRead(r.Context(), "record.verify", record.Filter{}, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	resp, err := s.verifyTrail(r)
	finish(readResult(err))
	if err != nil {
		http.Error(w, err.Error(), verifyStatus(err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

var (
	// errNoSeals is a trail that has nothing to verify yet.
	errNoSeals = errors.New("the chain has no seals yet")
	// errSinkMismatch is a trail that does not hold what its sink holds.
	errSinkMismatch = errors.New("the sink does not match the trail")
)

// readResult is what the trail records as the result of a verification: a trail
// with nothing sealed yet was read, and did not fail.
func readResult(err error) error {
	if errors.Is(err, errNoSeals) {
		return nil
	}
	return err
}

func verifyStatus(err error) int {
	switch {
	case errors.Is(err, record.ErrInvalidChain), errors.Is(err, errSinkMismatch):
		return http.StatusConflict
	case errors.Is(err, errNoSeals):
		return http.StatusNotFound
	default:
		return http.StatusServiceUnavailable
	}
}

// verifyTrail replays the chain and compares it with the newest seal of an
// object sink. It counts a trail that does not verify.
func (s *Server) verifyTrail(r *http.Request) (RecordsVerifyResponse, error) {
	resp, err := s.replayTrail(r)
	if s.recordMetrics != nil && err != nil && verifyStatus(err) == http.StatusConflict {
		s.recordMetrics.VerifyFailed()
	}
	return resp, err
}

func (s *Server) replayTrail(r *http.Request) (RecordsVerifyResponse, error) {
	hashes := map[uint64]string{}
	var lastIndex uint64
	summary, err := s.walkRecordChain(r, func(seal record.Seal) error {
		hashes[seal.Index] = seal.Hash
		lastIndex = seal.Index
		return nil
	})
	if err != nil {
		return RecordsVerifyResponse{}, err
	}
	var head record.Seal
	found := false
	if s.sink != nil {
		if head, found, err = s.sink.Head(r.Context()); err != nil {
			return RecordsVerifyResponse{}, err
		}
	}
	if summary.Seals == 0 {
		// An empty trail next to a sink that holds seals is a lost or cut
		// trail, not a new one.
		if found {
			return RecordsVerifyResponse{}, sinkMismatch{fmt.Errorf("%w: it holds seal %d and the trail has no seals", record.ErrSinkAhead, head.Index)}
		}
		return RecordsVerifyResponse{}, errNoSeals
	}
	resp := RecordsVerifyResponse{
		Seals: summary.Seals, Entries: summary.Entries, Signers: summary.Signers,
		FirstSeq: summary.FirstSeq, LastSeq: summary.LastSeq,
		MissingRanges: summary.MissingRanges, MissingSequences: summary.MissingSequences,
	}
	// The trail is checked against the copy the sink keeps. A cut tail or a
	// rewritten seal shows here even when the local chain still verifies on
	// its own (CCC.Core.CN09).
	if found {
		if err := record.CheckSinkHead(hashes, lastIndex, head, s.trailSigners); err != nil {
			return RecordsVerifyResponse{}, sinkMismatch{err}
		}
		resp.SinkHeadIndex = head.Index
	}
	return resp, nil
}

// sinkMismatch marks an error as errSinkMismatch and keeps its own text, which
// names the seal.
type sinkMismatch struct{ error }

func (sinkMismatch) Is(target error) bool { return target == errSinkMismatch }
func (e sinkMismatch) Unwrap() error      { return e.error }

// handleRecordsExport streams the matching records as JSON Lines, which is the
// manual export: one record per line, ready for a spreadsheet, a lake or a
// signature a third party checks.
//
//	@Summary		Export the audit trail
//	@Description	Streams the matching sealed records as JSON Lines. The chain is verified first, so an export of an altered trail answers 409.
//	@Tags			records
//	@Produce		application/x-ndjson
//	@Param			from	query		string	false	"RFC 3339 start, inclusive"
//	@Param			to		query		string	false	"RFC 3339 end, inclusive"
//	@Param			subject	query		string	false	"Subject prefix"
//	@Param			attr	query		[]string	false	"key=value, repeatable"
//	@Success		200		{string}	string	"JSON Lines"
//	@Failure		409		{string}	string	"the chain does not verify"
//	@Failure		501		{string}	string	"the audit trail is off"
//	@Router			/records/export [get]
func (s *Server) handleRecordsExport(w http.ResponseWriter, r *http.Request) {
	if s.trail == nil {
		http.Error(w, "the audit trail is off", http.StatusNotImplemented)
		return
	}
	filter, err := parseRecordFilter(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	limit, err := s.recordLimit(r.URL.Query().Get("limit"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if s.recordMetrics != nil {
		s.recordMetrics.ExportAttempt()
	}
	byteLimit := s.cfg.Record.QueryMaxBytes
	if byteLimit <= 0 {
		byteLimit = 64 * 1024 * 1024
	}
	finish, err := s.auditRead(r.Context(), "record.export", filter, limit)
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	lines := make([]map[string]any, 0, min(limit, 1024))
	tooMany := false
	var resultBytes int
	summary, err := s.walkRecordChain(r, func(seal record.Seal) error {
		for _, entry := range seal.Entries {
			if !filter.Match(entry) {
				continue
			}
			if len(lines) >= limit || resultBytes+len(entry.Data) > byteLimit {
				tooMany = true
				continue
			}
			resultBytes += len(entry.Data)
			lines = append(lines, exportLine(entry))
		}
		return nil
	})
	finish(err)
	if err != nil {
		if s.recordMetrics != nil && errors.Is(err, record.ErrInvalidChain) {
			s.recordMetrics.VerifyFailed()
		}
		status := http.StatusServiceUnavailable
		if errors.Is(err, record.ErrInvalidChain) {
			status = http.StatusConflict
		}
		http.Error(w, err.Error(), status)
		return
	}
	if tooMany {
		http.Error(w, fmt.Sprintf("export exceeds record.query_max_entries (%d) or record.query_max_bytes (%d); add a time range or filters", limit, byteLimit), http.StatusRequestEntityTooLarge)
		return
	}
	_ = summary // an empty chain is a valid empty export
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("Content-Disposition", `attachment; filename="fluxrig-records.ndjson"`)
	enc := json.NewEncoder(w)
	for _, line := range lines {
		if err := enc.Encode(line); err != nil {
			return
		}
	}
	if s.recordMetrics != nil {
		s.recordMetrics.Export()
	}
}

// exportLine is one JSON Lines record: the stream facts beside the payload, so
// a reader can quote the position in the chain of each line.
func exportLine(e record.Entry) map[string]any {
	line := map[string]any{
		"subject": e.Subject,
		"seq":     e.Seq,
		"time":    e.Time,
	}
	var payload any
	if err := json.Unmarshal(e.Data, &payload); err == nil {
		line["record"] = payload
	} else {
		line["record_raw"] = string(e.Data)
	}
	return line
}

// handleRecordsWrite appends one record to the raw stream, so a producer such as
// an integration test run leaves its evidence on the trail. The body is the
// record: one JSON object, as the trail stores it. The subject names the stream
// subject it is written to and must fall under record.subjects. The write is
// logged before it runs and refused when that log cannot be written, so the
// trail records who wrote what (CCC.Core.CN04).
//
//	@Summary		Write one record to the audit trail
//	@Description	Appends one JSON object to the raw stream under the given subject. The sealer seals it on its next tick.
//	@Tags			records
//	@Accept			json
//	@Produce		json
//	@Param			subject	query		string	true	"stream subject, under record.subjects, e.g. flux.record.test.run42"
//	@Param			record	body		object	true	"one JSON object"
//	@Success		201		{object}	RecordWriteResponse
//	@Failure		400		{string}	string	"the subject is not under record.subjects, or the body is not one JSON object"
//	@Failure		413		{string}	string	"the body is larger than record.seal_max_bytes"
//	@Failure		501		{string}	string	"the audit trail is off"
//	@Failure		503		{string}	string	"the write was not recorded or not published"
//	@Security		BearerAuth
//	@Router			/records [post]
func (s *Server) handleRecordsWrite(w http.ResponseWriter, r *http.Request) {
	if s.trail == nil || s.records == nil || s.records.Pub == nil {
		http.Error(w, "the audit trail is off", http.StatusNotImplemented)
		return
	}
	subject := r.URL.Query().Get("subject")
	if !s.subjectUnderTrail(subject) {
		http.Error(w, "subject must name one subject under record.subjects, without wildcards", http.StatusBadRequest)
		return
	}
	limit := s.cfg.Record.SealMaxBytes
	if limit <= 0 {
		limit = 1 << 20
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(limit)))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			http.Error(w, "the record is larger than record.seal_max_bytes", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !record.Recordable(body) {
		http.Error(w, "the body must be one JSON object", http.StatusBadRequest)
		return
	}
	finish, err := s.auditAttempt(r.Context(), "record.write", subject, map[string]string{"bytes": strconv.Itoa(len(body))})
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	pubErr := s.records.Pub.PublishRawBytes(r.Context(), subject, body)
	finish(pubErr)
	if pubErr != nil {
		http.Error(w, "the record was not published", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(RecordWriteResponse{Subject: subject, Bytes: len(body)})
}

// RecordWriteResponse is the answer to a record write: the subject it went to
// and its size. The sealed seq is known only once the sealer runs.
type RecordWriteResponse struct {
	Subject string `json:"subject"`
	Bytes   int    `json:"bytes"`
}

// subjectUnderTrail reports whether subject is one concrete subject that the
// raw stream captures. A wildcard would publish nowhere useful, and a subject
// outside record.subjects would be lost. Only the ">" suffix form is handled,
// the same form the config accepts.
func (s *Server) subjectUnderTrail(subject string) bool {
	if subject == "" || strings.ContainsAny(subject, " *>") || strings.HasPrefix(subject, ".") || strings.HasSuffix(subject, ".") {
		return false
	}
	for _, pattern := range s.cfg.Record.Subjects {
		if prefix, ok := strings.CutSuffix(pattern, ">"); ok && strings.HasPrefix(subject, prefix) && len(subject) > len(prefix) {
			return true
		}
	}
	return false
}
