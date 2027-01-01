// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/google/uuid"

	"github.com/jaab-tech/fluxrig/pkg/registry"
	"github.com/jaab-tech/fluxrig/pkg/utils"
)

// Store manages the Mixer's local DuckDB: telemetry, and the topology rows
// derived from the active scenario. The registry of Racks, Mixers and Snakes
// lives in the JetStream key-value registry (package kvstore).
type Store struct {
	db        *sql.DB
	dataDir   string       // Directory containing the DB file and telemetry
	isMemory  bool         // true for an ephemeral :memory: store (nothing to lock across processes)
	log       *slog.Logger // Logger for store operations
	migrateMu sync.Mutex   // guards Migrate's version-check-then-apply sequence
	// filesMu keeps a compaction from removing telemetry files that a query
	// is reading: a query holds it for reading, CompactTelemetry for writing
	// while it swaps the files of an hour for one.
	filesMu   sync.RWMutex
	compactMu sync.Mutex // one CompactTelemetry at a time
	// beforeQuery runs before a telemetry query, with the kind ("logs" or
	// "metrics") and the time range. A shared telemetry store uses it to
	// fetch the files of that range; an error ends the query. It runs before
	// the query takes filesMu, so it may take filesMu itself (FilesLocker).
	beforeQuery func(ctx context.Context, kind string, since, until time.Time) error
}

// SetBeforeQuery sets what runs before each telemetry query.
func (s *Store) SetBeforeQuery(fn func(ctx context.Context, kind string, since, until time.Time) error) {
	s.beforeQuery = fn
}

// FilesLocker is the lock that keeps a query from reading the telemetry files
// while they change: a holder of it swaps files, and no query reads until it
// unlocks. The cache of a shared telemetry store takes it to put fetched files
// in place and remove the ones the store replaced.
func (s *Store) FilesLocker() sync.Locker { return &s.filesMu }

// fetchBefore runs beforeQuery, if any, for kind and the window.
func (s *Store) fetchBefore(ctx context.Context, kind string, since, until time.Time) error {
	if s.beforeQuery == nil {
		return nil
	}
	return s.beforeQuery(ctx, kind, since, until)
}

// TelemetryDir is where the Parquet files of the telemetry are.
func (s *Store) TelemetryDir() string { return filepath.Join(s.dataDir, "telemetry") }

// telemetryTables maps each telemetry table to the kind its files carry.
var telemetryTables = map[string]string{"telemetry_logs": "logs", "telemetry_spans": "spans", "telemetry_metrics": "metrics"}

// FlushTelemetryBatch writes the rows of each telemetry table to a Parquet
// file named after name, under the hour of at, and empties the tables. It
// returns the files it wrote, by kind. The same name and hour give the same
// path, so writing a batch again replaces its files.
func (s *Store) FlushTelemetryBatch(ctx context.Context, name string, at time.Time) (map[string]string, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()
	files := map[string]string{}
	for table, kind := range telemetryTables {
		var count int
		// table is a key of telemetryTables, never external input.
		if err = tx.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM %s", table)).Scan(&count); err != nil {
			return nil, err
		}
		if count == 0 {
			continue
		}
		dir := filepath.Join(s.dataDir, "telemetry", kind, at.UTC().Format("2006/01/02/15"))
		if err = os.MkdirAll(dir, 0750); err != nil {
			return nil, err
		}
		path := filepath.Join(dir, fmt.Sprintf("%s_%s.parquet", kind, name))
		if _, err = tx.ExecContext(ctx, fmt.Sprintf("COPY (SELECT * FROM %s) TO ? (FORMAT 'parquet', COMPRESSION 'zstd')", table), path); err != nil {
			return nil, err
		}
		if _, err = tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", table)); err != nil {
			return nil, err
		}
		files[kind] = path
	}
	return files, tx.Commit()
}

// ClearTelemetry empties the telemetry tables: a batch this Mixer will not
// commit, because another Mixer took the lease and commits it.
func (s *Store) ClearTelemetry(ctx context.Context) error {
	for table := range telemetryTables {
		if _, err := s.db.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", table)); err != nil {
			return err
		}
	}
	return nil
}

// TelemetryRows is the content of the telemetry tables, for an exporter.
type TelemetryRows struct {
	Logs    []LogRow
	Metrics []MetricRow
	Spans   []SpanRow
}

// LogRow is one row of telemetry_logs.
type LogRow struct {
	Timestamp                          time.Time
	EntityID                           string
	EntityType, EntityName             string
	TraceID, SpanID, Severity          string
	SourceFile, SourceFunc, Body, Attr string
	SourceLine                         int
}

// MetricRow is one row of telemetry_metrics.
type MetricRow struct {
	Timestamp                     time.Time
	EntityID, EntityName          string
	Name, Description, Type, Unit string
	Value                         float64
	Attr                          string
}

// SpanRow is one row of telemetry_spans.
type SpanRow struct {
	Start, End                                time.Time
	EntityID, EntityName                      string
	TraceID, SpanID, ParentSpanID, Name, Kind string
	StatusCode, StatusMessage, Attr           string
}

// ExportTelemetry hands the rows of the telemetry tables to export, and
// empties the tables only when export succeeds. A failed export leaves them
// for the next try.
func (s *Store) ExportTelemetry(ctx context.Context, export func(TelemetryRows) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var rows TelemetryRows
	str := func(v sql.NullString) string { return v.String }
	q, err := tx.QueryContext(ctx, `SELECT timestamp, CAST(entity_id AS TEXT), entity_type, entity_name, trace_id, span_id,
		severity, source_file, source_line, source_func, body, attributes FROM telemetry_logs`)
	if err != nil {
		return err
	}
	for q.Next() {
		var r LogRow
		var id, et, en, tr, sp, sev, sf, fn, body, attr sql.NullString
		var line sql.NullInt64
		if err = q.Scan(&r.Timestamp, &id, &et, &en, &tr, &sp, &sev, &sf, &line, &fn, &body, &attr); err != nil {
			_ = q.Close()
			return err
		}
		r.EntityID, r.EntityType, r.EntityName, r.TraceID, r.SpanID = str(id), str(et), str(en), str(tr), str(sp)
		r.Severity, r.SourceFile, r.SourceFunc, r.Body, r.Attr, r.SourceLine = str(sev), str(sf), str(fn), str(body), str(attr), int(line.Int64)
		rows.Logs = append(rows.Logs, r)
	}
	_ = q.Close()
	if q, err = tx.QueryContext(ctx, `SELECT timestamp, CAST(entity_id AS TEXT), entity_name, name, description, type, value, unit, attributes FROM telemetry_metrics`); err != nil {
		return err
	}
	for q.Next() {
		var r MetricRow
		var id, en, n, d, ty, u, attr sql.NullString
		var v sql.NullFloat64
		if err = q.Scan(&r.Timestamp, &id, &en, &n, &d, &ty, &v, &u, &attr); err != nil {
			_ = q.Close()
			return err
		}
		r.EntityID, r.EntityName, r.Name, r.Description, r.Type, r.Unit, r.Attr, r.Value = str(id), str(en), str(n), str(d), str(ty), str(u), str(attr), v.Float64
		rows.Metrics = append(rows.Metrics, r)
	}
	_ = q.Close()
	if q, err = tx.QueryContext(ctx, `SELECT start_time, end_time, CAST(entity_id AS TEXT), entity_name, trace_id, span_id, parent_span_id,
		name, kind, status_code, status_message, attributes FROM telemetry_spans`); err != nil {
		return err
	}
	for q.Next() {
		var r SpanRow
		var id, en, tr, sp, par, n, k, sc, sm, attr sql.NullString
		if err = q.Scan(&r.Start, &r.End, &id, &en, &tr, &sp, &par, &n, &k, &sc, &sm, &attr); err != nil {
			_ = q.Close()
			return err
		}
		r.EntityID, r.EntityName, r.TraceID, r.SpanID, r.ParentSpanID = str(id), str(en), str(tr), str(sp), str(par)
		r.Name, r.Kind, r.StatusCode, r.StatusMessage, r.Attr = str(n), str(k), str(sc), str(sm), str(attr)
		rows.Spans = append(rows.Spans, r)
	}
	_ = q.Close()
	if len(rows.Logs)+len(rows.Metrics)+len(rows.Spans) == 0 {
		return nil
	}
	if err = export(rows); err != nil {
		return err
	}
	for table := range telemetryTables {
		if _, err = tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", table)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// NewStore opens a DuckDB database file.
func NewStore(log *slog.Logger, path string) (*Store, error) {
	dsn := path
	if dsn == "" {
		dsn = ":memory:"
	}
	// Telemetry times are stored as TIMESTAMP, without a zone, and to_timestamp
	// turns them into the session's zone first. In UTC they are UTC whatever
	// the zone of the host, which is what every query and export compares
	// them to.
	sep := "?"
	if strings.Contains(dsn, "?") {
		sep = "&"
	}
	db, err := sql.Open("duckdb", dsn+sep+"TimeZone=UTC")
	if err != nil {
		return nil, fmt.Errorf("failed to open duckdb: %w", err)
	}
	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping duckdb: %w", err)
	}
	dataDir := "data"
	if path != "" && path != ":memory:" {
		dataDir = filepath.Dir(path)
	}
	return &Store{db: db, dataDir: dataDir, isMemory: strings.HasPrefix(dsn, ":memory:"), log: log.With("component", "STORE")}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

func (s *Store) DB() *sql.DB {
	return s.db
}

// mapError translates database errors to registry package errors.
func (s *Store) mapError(err error) error {
	if err == nil {
		return nil
	}
	if err == sql.ErrNoRows {
		return registry.ErrNotFound
	}
	msg := err.Error()
	if strings.Contains(msg, "Constraint Error") || strings.Contains(msg, "unique constraint") {
		return registry.ErrNameConflict
	}
	return err
}

// Telemetry Queries (registry.Registry)

func (s *Store) QueryLogs(ctx context.Context, q registry.LogQuery) ([]registry.LogEntry, error) {
	internalLogs, err := s.QueryLogsFiltered(ctx, logQueryFrom(q))
	if err != nil {
		return nil, err
	}
	entries := make([]registry.LogEntry, len(internalLogs))
	for i, l := range internalLogs {
		entries[i] = registry.LogEntry{
			Timestamp:  l.Timestamp,
			EntityName: l.EntityName,
			Severity:   l.Severity,
			Body:       l.Body,
			Attributes: l.Attributes,
		}
	}
	return entries, nil
}

// LogStats counts the logs of q's window by entity and severity
// (registry.Registry).
func (s *Store) LogStats(ctx context.Context, q registry.LogQuery) ([]registry.LogCount, error) {
	q.Limit, q.Order, q.Offset = 0, "", 0
	return s.CountLogs(ctx, logQueryFrom(q))
}

func (s *Store) QueryMetrics(ctx context.Context, q registry.MetricQuery) ([]registry.MetricEntry, error) {
	internalMetrics, err := s.QueryMetricsFiltered(ctx, MetricQuery{
		Limit:  q.Limit,
		Entity: q.EntityName,
		Name:   q.Name,
		Names:  q.Names,
		Since:  q.Since,
		Until:  q.Until,
	})
	if err != nil {
		return nil, err
	}
	entries := make([]registry.MetricEntry, len(internalMetrics))
	for i, m := range internalMetrics {
		entries[i] = registry.MetricEntry{
			Timestamp:  m.Timestamp,
			EntityName: m.EntityName,
			Name:       m.Name,
			Type:       m.Type,
			Value:      m.Value,
			Attributes: m.Attributes,
		}
	}
	return entries, nil
}

// Mixed Registry Operations (Legacy/Internal)

func (s *Store) GetEntityIDByName(ctx context.Context, name string) (uuid.UUID, error) {
	var eid uuid.UUID
	err := s.db.QueryRowContext(ctx, "SELECT entity_id FROM registry WHERE name = ?", name).Scan(&eid)
	return eid, s.mapError(err)
}

func (s *Store) RegisterScenario(ctx context.Context, eid uuid.UUID, name, version string, gearCount, wireCount int, mixerID uuid.UUID) error {
	s.log.Info("Registering Scenario", "eid", eid, "name", name, "gears", gearCount, "wires", wireCount, "mixer_id", mixerID)
	now := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, errDel := tx.ExecContext(ctx, "DELETE FROM registry WHERE name = ? AND type_id = 10", name); errDel != nil {
		return errDel
	}
	attrs, _ := json.Marshal(map[string]any{"gear_count": gearCount, "wire_count": wireCount})
	_, errReg := tx.ExecContext(ctx, `
		INSERT INTO registry (entity_id, type_id, mixer_id, name, status, version, first_seen, last_seen, stats, attributes)
		VALUES (?, 10, ?, ?, 'active', ?, ?, ?, ?, ?)
	`, eid, mixerID, name, version, now, now, "{}", string(attrs))
	if errReg != nil {
		return s.mapError(errReg)
	}
	return tx.Commit()
}

func (s *Store) RegisterGear(ctx context.Context, eid uuid.UUID, name, gearType, mode, bind, connect string, scenarioID uuid.UUID, machineID uuid.UUID, ports map[string]uuid.UUID, mixerID uuid.UUID) error {
	s.log.Info("Registering Gear", "eid", eid, "name", name, "type", gearType, "scenario_id", scenarioID, "machine_id", machineID)
	now := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, errDel := tx.ExecContext(ctx, "DELETE FROM registry WHERE name = ? AND type_id = 5", name); errDel != nil {
		return errDel
	}
	pMap := make(map[string]string)
	for k, v := range ports {
		pMap[k] = v.String()
	}
	attrs, _ := json.Marshal(map[string]any{
		"gear_type": gearType, "mode": mode, "bind": bind, "connect": connect, "scenario_id": scenarioID.String(), "ports": pMap,
	})
	_, errReg := tx.ExecContext(ctx, `
		INSERT INTO registry (entity_id, type_id, machine_id, mixer_id, name, status, version, first_seen, last_seen, stats, attributes)
		VALUES (?, 5, ?, ?, ?, 'active', '', ?, ?, ?, ?)
	`, eid, machineID, mixerID, name, now, now, "{}", string(attrs))
	if errReg != nil {
		return s.mapError(errReg)
	}
	return tx.Commit()
}

func (s *Store) RegisterWire(ctx context.Context, eid uuid.UUID, fromName, toName string, fromID, toID uuid.UUID, scenarioID uuid.UUID, machineID uuid.UUID, mixerID uuid.UUID) error {
	s.log.Info("Registering Wire", "eid", eid, "from", fromName, "to", toName, "scenario_id", scenarioID, "machine_id", machineID)
	now := time.Now()
	name := fmt.Sprintf("%s->%s", fromName, toName)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, errDel := tx.ExecContext(ctx, "DELETE FROM registry WHERE name = ? AND type_id = 8", name); errDel != nil {
		return errDel
	}
	attrs, _ := json.Marshal(map[string]any{"from": fromID.String(), "to": toID.String(), "scenario_id": scenarioID.String()})
	_, errReg := tx.ExecContext(ctx, `
		INSERT INTO registry (entity_id, type_id, machine_id, mixer_id, name, status, version, first_seen, last_seen, stats, attributes)
		VALUES (?, 8, ?, ?, ?, 'active', '', ?, ?, ?, ?)
	`, eid, machineID, mixerID, name, now, now, "{}", string(attrs))
	if errReg != nil {
		return s.mapError(errReg)
	}
	return tx.Commit()
}

func (s *Store) RegisterPort(ctx context.Context, eid uuid.UUID, name string, portType uint16, gearID uuid.UUID, scenarioID uuid.UUID, machineID uuid.UUID, mixerID uuid.UUID) error {
	s.log.Info("Registering Port", "eid", eid, "name", name, "type", portType, "gear_id", gearID, "scenario_id", scenarioID)
	now := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	_, _ = tx.ExecContext(ctx, "DELETE FROM registry WHERE name = ? AND type_id = ?", name, portType)
	attrs, _ := json.Marshal(map[string]any{"gear": gearID.String()})
	_, errReg := tx.ExecContext(ctx, `
		INSERT INTO registry (entity_id, type_id, machine_id, mixer_id, name, status, version, first_seen, last_seen, stats, attributes)
		VALUES (?, ?, ?, ?, ?, 'active', '', ?, ?, ?, ?)
	`, eid, portType, machineID, mixerID, name, now, now, "{}", string(attrs))
	if errReg != nil {
		return s.mapError(errReg)
	}
	return tx.Commit()
}

func (s *Store) ClearScenarioEntities(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM registry WHERE type_id IN (5, 6, 7, 8, 10)")
	return s.mapError(err)
}

// Telemetry Logic (Internal)

// flushed are the files a flush wrote, whose rows its transaction deletes from
// the tables.
type flushed []string

func (f *flushed) add(root, path string) error {
	if err := utils.MkdirAllSynced(root, filepath.Dir(path), 0o750); err != nil {
		return err
	}
	*f = append(*f, path)
	return nil
}

// sync forces the files to the disk. The commit does that to the deletion, so
// without it a power cut could leave neither the rows nor the files.
func (f *flushed) sync() error {
	if err := utils.SyncPaths(*f...); err != nil {
		return err
	}
	dirs := make([]string, len(*f))
	for i, path := range *f {
		dirs[i] = filepath.Dir(path)
	}
	return utils.SyncPaths(dirs...)
}

// end removes the files of a flush that failed: their rows are still in the
// tables, and the next flush writes them again.
func (f *flushed) end(err error) {
	if err == nil {
		return
	}
	for _, path := range *f {
		_ = os.Remove(path)
	}
}

func (s *Store) FlushTelemetry(ctx context.Context, dataDir string) (err error) {
	tables := map[string]string{"telemetry_logs": "logs", "telemetry_spans": "spans", "telemetry_metrics": "metrics"}
	ts := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var written flushed
	defer func() { written.end(err) }()
	for table, dirName := range tables {
		dir := filepath.Join(dataDir, "telemetry", dirName, ts.Format("2006/01/02/15"))
		path := filepath.Join(dir, fmt.Sprintf("%s_%d.parquet", dirName, ts.UnixNano()))
		var count int
		// table is a key of the tables map above, never external input: an
		// identifier position, which a placeholder cannot fill in DuckDB or
		// any SQL dialect. The file path is a value, and is bound as one.
		_ = tx.QueryRowContext(ctx, fmt.Sprintf("SELECT count(*) FROM %s", table)).Scan(&count)
		if count == 0 {
			continue
		}
		if err = written.add(dataDir, path); err != nil {
			return err
		}
		if _, errExport := tx.ExecContext(ctx, fmt.Sprintf("COPY (SELECT * FROM %s) TO ? (FORMAT 'parquet', COMPRESSION 'zstd')", table), path); errExport != nil {
			return errExport
		}
		if _, errTrunc := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s", table)); errTrunc != nil {
			return errTrunc
		}
	}
	if err = written.sync(); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) FlushArchiverBuffer(ctx context.Context, dataDir string) (err error) {
	ts := time.Now().UTC()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var written flushed
	defer func() { written.end(err) }()
	rows, err := tx.QueryContext(ctx, "SELECT DISTINCT wire_id FROM archiver_buffer")
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	// Scanned as uuid.UUID, not string: this driver returns a UUID column's
	// raw 16 bytes for a *string destination, not its canonical hyphenated
	// form. Formatted straight into the old query text, those raw bytes
	// produced a WHERE clause that could never match the row it came from,
	// so a wire's archived messages were never actually being flushed by id.
	var wireIDs []uuid.UUID
	for rows.Next() {
		var wid uuid.UUID
		if errScan := rows.Scan(&wid); errScan == nil {
			wireIDs = append(wireIDs, wid)
		}
	}
	if errRows := rows.Err(); errRows != nil {
		return errRows
	}
	for _, wid := range wireIDs {
		dir := filepath.Join(dataDir, "messages", wid.String(), ts.Format("2006/01/02/15"))
		path := filepath.Join(dir, fmt.Sprintf("messages_%s_%d.parquet", wid, ts.UnixNano()))
		if err = written.add(dataDir, path); err != nil {
			return err
		}
		// wire_id and the file path are both values, bound as parameters
		// rather than formatted into the query text. Named, not positional:
		// a COPY with two "?" placeholders spanning the subquery and the TO
		// clause binds them out of their textual order in this driver;
		// $name avoids that ambiguity entirely.
		if _, errExport := tx.ExecContext(ctx,
			"COPY (SELECT ts, flux_id, trace_id, subject, payload, meta FROM archiver_buffer WHERE wire_id = $wire_id) TO $path (FORMAT 'parquet', COMPRESSION 'zstd')",
			sql.Named("wire_id", wid), sql.Named("path", path)); errExport != nil {
			return errExport
		}
	}
	_, errTrunc := tx.ExecContext(ctx, "DELETE FROM archiver_buffer")
	if errTrunc != nil {
		return errTrunc
	}
	if err = written.sync(); err != nil {
		return err
	}
	return tx.Commit()
}

// severityRank orders the stored severities, so a minimum level keeps that
// level and every level above it. A severity it does not know ranks with INFO.
const severityRank = `CASE upper(severity)
	WHEN 'TRACE' THEN 1 WHEN 'DEBUG' THEN 5 WHEN 'INFO' THEN 9
	WHEN 'WARN' THEN 13 WHEN 'WARNING' THEN 13 WHEN 'ERROR' THEN 17 WHEN 'FATAL' THEN 21
	ELSE 9 END`

// levelRank is the rank of a level name, as severityRank ranks it, and false
// for a name it does not know.
func levelRank(level string) (int, bool) {
	r, ok := map[string]int{"TRACE": 1, "DEBUG": 5, "INFO": 9, "WARN": 13, "WARNING": 13, "ERROR": 17, "FATAL": 21}[strings.ToUpper(level)]
	return r, ok
}

// logSelect returns the query over the logs of q's window, with its
// arguments: the rows of the table and of the flushed Parquet files, filtered
// by time, entity and minimum level. cols are the columns it selects.
func (s *Store) logSelect(ctx context.Context, q *LogQuery, cols string) (string, []any, error) {
	if q.Since.IsZero() {
		q.Since = time.Now().Add(-registry.DefaultLogWindow)
	}
	var minRank int
	if q.MinLevel != "" {
		r, ok := levelRank(q.MinLevel)
		if !ok {
			return "", nil, fmt.Errorf("%w: %q", registry.ErrUnknownLevel, q.MinLevel)
		}
		minRank = r
	}

	var query string
	if files := s.telemetryFiles("logs", q.Since); files != "" {
		query = `
			SELECT ` + cols + ` FROM (
				SELECT timestamp, entity_name, severity, body, attributes, trace_id FROM telemetry_logs
				UNION ALL
				SELECT timestamp, entity_name, severity, body, attributes, trace_id FROM read_parquet(` + files + `, union_by_name = true)
			) WHERE timestamp >= ?`
	} else {
		query = "SELECT " + cols + " FROM telemetry_logs WHERE timestamp >= ? "
	}

	args := []any{q.Since}
	if !q.Until.IsZero() {
		query += " AND timestamp <= ? "
		args = append(args, q.Until)
	}
	if q.Entity != "" {
		query += " AND entity_name = ?"
		args = append(args, q.Entity)
	}
	if minRank > 0 {
		query += " AND " + severityRank + " >= ?"
		args = append(args, minRank)
	}
	extra, extraArgs, err := logFilters(q)
	if err != nil {
		return "", nil, err
	}
	return query + extra, append(args, extraArgs...), nil
}

// clockAhead is how far ahead of the Mixer's clock a record's timestamp may
// be and still be found: the hour folders before the window are read back to
// that distance.
const clockAhead = time.Hour

// telemetryFiles lists, as a DuckDB list literal, the Parquet files of kind
// that can hold a record at or after since, or returns "" if there are none.
//
// The files are in hour folders, telemetry/<kind>/YYYY/MM/DD/HH, by the hour
// the Mixer wrote them. A file holds records that reached the Mixer before it
// was written, so a folder before the hour of since holds a record of the
// window only if that record's clock ran ahead of the Mixer's: those folders
// are read back to clockAhead. A folder after since can hold an older record
// that arrived late, so every later folder is read. A file outside the hour
// folders is always read.
func (s *Store) telemetryFiles(kind string, since time.Time) string {
	root := filepath.Join(s.dataDir, "telemetry", kind)
	from := since.UTC().Truncate(time.Hour).Add(-clockAhead)
	var files []string
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if !d.IsDir() {
			if filepath.Ext(path) == ".parquet" {
				files = append(files, path)
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		hour, errHour := time.Parse("2006/01/02/15", filepath.ToSlash(rel))
		if errHour != nil {
			return nil
		}
		if hour.Before(from) {
			return filepath.SkipDir
		}
		if found, _ := filepath.Glob(filepath.Join(path, "*.parquet")); len(found) > 0 {
			files = append(files, filepath.Join(path, "*.parquet"))
		}
		return filepath.SkipDir
	})
	if len(files) == 0 {
		return ""
	}
	for i, f := range files {
		files[i] = "'" + strings.ReplaceAll(f, "'", "''") + "'"
	}
	return "[" + strings.Join(files, ", ") + "]"
}

// logFilters writes the filters of a query beyond the window, the entity and
// the minimum level. Every value goes in as an argument.
func logFilters(q *LogQuery) (string, []any, error) {
	var sb strings.Builder
	var args []any
	if len(q.Entities) > 0 {
		names := q.Entities
		if q.Entity != "" {
			// EntityName narrowed the query already; the list may only
			// repeat it.
			names = []string{q.Entity}
		}
		sb.WriteString(" AND entity_name IN (" + placeholders(len(names)) + ")")
		for _, n := range names {
			args = append(args, n)
		}
	}
	if len(q.Levels) > 0 {
		var levels []any
		for _, l := range q.Levels {
			if _, ok := levelRank(l); !ok {
				return "", nil, fmt.Errorf("%w: %q", registry.ErrUnknownLevel, l)
			}
			u := strings.ToUpper(l)
			levels = append(levels, u)
			if u == "WARN" {
				levels = append(levels, "WARNING")
			}
		}
		sb.WriteString(" AND upper(severity) IN (" + placeholders(len(levels)) + ")")
		args = append(args, levels...)
	}
	if t := strings.TrimSpace(q.Text); t != "" {
		sb.WriteString(" AND (body ILIKE ? ESCAPE '\\' OR attributes ILIKE ? ESCAPE '\\')")
		p := "%" + likeEscape(t) + "%"
		args = append(args, p, p)
	}
	for _, a := range q.Attrs {
		if strings.TrimSpace(a.Key) == "" {
			return "", nil, fmt.Errorf("%w: an attribute filter needs a key", registry.ErrBadLogQuery)
		}
		sb.WriteString(" AND json_extract_string(attributes, ?) ILIKE ? ESCAPE '\\'")
		args = append(args, jsonKeyPath(a.Key), "%"+likeEscape(a.Value)+"%")
	}
	if id := strings.TrimSpace(q.MessageID); id != "" {
		// The ISO 8583 gears logged the id as 0x and the hex of its text.
		sb.WriteString(" AND json_extract_string(attributes, '$.flux_id') IN (?, ?)")
		args = append(args, id, "0x"+hex.EncodeToString([]byte(id)))
	}
	if t := strings.TrimSpace(q.TraceID); t != "" {
		sb.WriteString(" AND trace_id = ?")
		args = append(args, t)
	}
	return sb.String(), args, nil
}

func placeholders(n int) string {
	return strings.TrimSuffix(strings.Repeat("?, ", n), ", ")
}

// likeEscape makes s a literal inside an ILIKE pattern.
func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, "%", `\%`, "_", `\_`).Replace(s)
}

// jsonKeyPath is the JSON path of a top-level key, quoted so that a key with
// dots, such as flux.name, is one key.
func jsonKeyPath(key string) string {
	return `$."` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(key) + `"`
}

// logOrder is the ORDER BY of a query.
func logOrder(order string) (string, error) {
	switch order {
	case "", registry.LogOrderNewest:
		return " ORDER BY timestamp DESC", nil
	case registry.LogOrderOldest:
		return " ORDER BY timestamp ASC", nil
	case registry.LogOrderSource:
		return " ORDER BY entity_name ASC, timestamp DESC", nil
	case registry.LogOrderLevel:
		return " ORDER BY " + severityRank + " DESC, timestamp DESC", nil
	default:
		return "", fmt.Errorf("%w: order %q: use newest, oldest, source or level", registry.ErrBadLogQuery, order)
	}
}

func (s *Store) QueryLogsFiltered(ctx context.Context, q LogQuery) ([]TelemetryLog, error) {
	if q.Since.IsZero() {
		q.Since = time.Now().Add(-registry.DefaultLogWindow)
	}
	if err := s.fetchBefore(ctx, "logs", q.Since, q.Until); err != nil {
		return nil, err
	}
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	order, err := logOrder(q.Order)
	if err != nil {
		return nil, err
	}
	query, args, err := s.logSelect(ctx, &q, "timestamp, entity_name, severity, body, attributes")
	if err != nil {
		return nil, err
	}
	if q.Offset < 0 {
		return nil, fmt.Errorf("%w: offset %d", registry.ErrBadLogQuery, q.Offset)
	}
	query += order + " LIMIT ? OFFSET ?"
	args = append(args, q.Limit, q.Offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, s.mapError(err)
	}
	defer func() { _ = rows.Close() }()

	logs := []TelemetryLog{} // Non-nil empty slice
	for rows.Next() {
		var l TelemetryLog
		var attrStr string
		if errScan := rows.Scan(&l.Timestamp, &l.EntityName, &l.Severity, &l.Body, &attrStr); errScan != nil {
			return nil, errScan
		}
		_ = json.Unmarshal([]byte(attrStr), &l.Attributes)
		logs = append(logs, l)
	}
	if errRows := rows.Err(); errRows != nil {
		return nil, errRows
	}
	return logs, nil
}

// CountLogs counts the logs of q's window by entity and severity. q.Limit is
// not used: the counts cover the whole window.
func (s *Store) CountLogs(ctx context.Context, q LogQuery) ([]registry.LogCount, error) {
	if q.Since.IsZero() {
		q.Since = time.Now().Add(-registry.DefaultLogWindow)
	}
	if err := s.fetchBefore(ctx, "logs", q.Since, q.Until); err != nil {
		return nil, err
	}
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()
	query, args, err := s.logSelect(ctx, &q, "timestamp, entity_name, severity")
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT entity_name, upper(severity), count(*) FROM ("+query+") GROUP BY 1, 2 ORDER BY 1, 2", args...)
	if err != nil {
		return nil, s.mapError(err)
	}
	defer func() { _ = rows.Close() }()
	counts := []registry.LogCount{}
	for rows.Next() {
		var c registry.LogCount
		if errScan := rows.Scan(&c.EntityName, &c.Severity, &c.Count); errScan != nil {
			return nil, errScan
		}
		counts = append(counts, c)
	}
	return counts, rows.Err()
}

// metricNames is Name and Names, without repeats or empty names.
func metricNames(q MetricQuery) []string {
	var names []string
	seen := map[string]bool{}
	for _, n := range append([]string{q.Name}, q.Names...) {
		if n != "" && !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	return names
}

func (s *Store) QueryMetricsFiltered(ctx context.Context, q MetricQuery) ([]TelemetryMetric, error) {
	if q.Since.IsZero() {
		q.Since = time.Now().Add(-24 * time.Hour)
	}
	if err := s.fetchBefore(ctx, "metrics", q.Since, q.Until); err != nil {
		return nil, err
	}
	s.filesMu.RLock()
	defer s.filesMu.RUnlock()

	var query string
	if files := s.telemetryFiles("metrics", q.Since); files != "" {
		query = `
			SELECT timestamp, entity_name, name, type, value, attributes FROM (
				SELECT timestamp, entity_name, name, type, value, attributes FROM telemetry_metrics
				UNION ALL
				SELECT timestamp, entity_name, name, type, value, attributes FROM read_parquet(` + files + `)
			) WHERE timestamp >= ?`
	} else {
		query = "SELECT timestamp, entity_name, name, type, value, attributes FROM telemetry_metrics WHERE timestamp >= ? "
	}

	args := []any{q.Since}
	if !q.Until.IsZero() {
		query += " AND timestamp <= ?"
		args = append(args, q.Until)
	}
	if q.Entity != "" {
		query += " AND entity_name = ?"
		args = append(args, q.Entity)
	}
	names := metricNames(q)
	if len(names) > 0 {
		query += " AND name IN (" + placeholders(len(names)) + ")"
		for _, n := range names {
			args = append(args, n)
		}
	}
	if len(names) > 1 {
		// The limit is per name: the newest points of each.
		query += " QUALIFY row_number() OVER (PARTITION BY name ORDER BY timestamp DESC) <= ?"
		args = append(args, q.Limit)
		query += " ORDER BY timestamp DESC"
	} else {
		query += " ORDER BY timestamp DESC LIMIT ?"
		args = append(args, q.Limit)
	}

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, s.mapError(err)
	}
	defer func() { _ = rows.Close() }()

	metrics := []TelemetryMetric{} // Non-nil empty slice
	for rows.Next() {
		var m TelemetryMetric
		var attrStr string
		if errScan := rows.Scan(&m.Timestamp, &m.EntityName, &m.Name, &m.Type, &m.Value, &attrStr); errScan != nil {
			return nil, errScan
		}
		_ = json.Unmarshal([]byte(attrStr), &m.Attributes)
		metrics = append(metrics, m)
	}
	if errRows := rows.Err(); errRows != nil {
		return nil, errRows
	}
	return metrics, nil
}

type TelemetryMetric struct {
	Timestamp  time.Time      `json:"timestamp"`
	EntityName string         `json:"entity_name"`
	Name       string         `json:"name"`
	Type       string         `json:"type"`
	Value      float64        `json:"value"`
	Attributes map[string]any `json:"attributes"`
}

type TelemetryLog struct {
	Timestamp  time.Time      `json:"timestamp"`
	EntityName string         `json:"entity_name"`
	Severity   string         `json:"severity"`
	Body       string         `json:"body"`
	Attributes map[string]any `json:"attributes"`
}

type LogQuery struct {
	Limit    int
	Entity   string
	MinLevel string
	Since    time.Time
	Until    time.Time

	// The filters, order and page of registry.LogQuery.
	Entities  []string
	Levels    []string
	Text      string
	Attrs     []registry.AttrMatch
	MessageID string
	TraceID   string
	Order     string
	Offset    int
}

// logQueryFrom carries a registry query to the store's own.
func logQueryFrom(q registry.LogQuery) LogQuery {
	return LogQuery{
		Limit: q.Limit, Entity: q.EntityName, MinLevel: q.MinLevel, Since: q.Since, Until: q.Until,
		Entities: q.Entities, Levels: q.Levels, Text: q.Text, Attrs: q.Attrs,
		MessageID: q.MessageID, TraceID: q.TraceID, Order: q.Order, Offset: q.Offset,
	}
}

type MetricQuery struct {
	Limit  int
	Entity string
	Name   string
	Names  []string // more names; with more than one, Limit is per name
	Since  time.Time
	Until  time.Time
}

// ListEntities returns the entities of the scenarios this Mixer registered:
// the scenario, its gears, their ports and the wires. The secret, the stats
// and the configuration columns stay out.
func (s *Store) ListEntities(ctx context.Context) ([]registry.Entity, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT entity_id, type_id, machine_id, mixer_id, coalesce(name, ''), coalesce(status, ''), coalesce(version, ''),
		first_seen, last_seen, coalesce(attributes, '') FROM registry WHERE type_id IN (5, 6, 7, 8, 10) ORDER BY type_id, name`)
	if err != nil {
		return nil, s.mapError(err)
	}
	defer func() { _ = rows.Close() }()
	out := []registry.Entity{}
	for rows.Next() {
		var e registry.Entity
		var typeID uint16
		var machine, mixer uuid.NullUUID
		var first, last sql.NullTime
		var attrs string
		if err := rows.Scan(&e.EntityID, &typeID, &machine, &mixer, &e.Name, &e.Status, &e.Version, &first, &last, &attrs); err != nil {
			return nil, err
		}
		e.TypeID = uint8(typeID)
		e.Type = registry.TypeName(e.TypeID)
		e.MachineID, e.MixerID = machine.UUID, mixer.UUID
		e.FirstSeen, e.LastSeen = first.Time, last.Time
		if attrs != "" && attrs != "{}" {
			_ = json.Unmarshal([]byte(attrs), &e.Attributes)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
