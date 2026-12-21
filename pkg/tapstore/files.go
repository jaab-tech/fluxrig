// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package tapstore keeps the records of the taps opened with a keep.
//
// A Rack publishes a copy of each record of such a tap on
// flux.tapkeep.<rack>.<gear>.<port>, and a stream captures it. The Mixer that
// holds the store lease reads the stream and writes the records to Parquet
// files on its disk, one directory per Rack, gear and port and one per hour:
//
//	<dir>/<rack>/<gear>/<port>/YYYY/MM/DD/HH/<first seq>_<rows>_<expires>.parquet
//
// The name of a file carries the stream sequence of the first record of its
// batch, the number of rows, and the latest expiry it holds, in Unix seconds.
// A batch written again after a restart replaces its own files, and the sweep
// and the row cap work from the names alone.
package tapstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	// The DuckDB driver writes and reads the Parquet files.
	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

// Row is one stored record: the columns a search needs, and the record whole.
type Row struct {
	MsgID           string
	RequestID       string
	Rack            string
	Gear            string
	Port            string
	Dir             string
	At              time.Time
	Message         string
	Flow            string
	Key             string
	RoundTripMicros int64
	Clear           bool
	ExpiresAt       time.Time
	Record          string
}

// RowOf builds the row of a record that arrived on the keep subject of a
// port. The Rack, the gear and the port come from the subject, which the bus
// lets each Rack publish on for its own gears only, not from the record, which
// the Rack writes. It returns false for a record without a keep.
func RowOf(rack, gear, port string, data []byte) (Row, bool, error) {
	var rec tap.Record
	if err := json.Unmarshal(data, &rec); err != nil {
		return Row{}, false, fmt.Errorf("tapstore: decode a record: %w", err)
	}
	if rec.KeepMillis <= 0 {
		return Row{}, false, nil
	}
	rack, gear, port = fluxmsg.SubjectToken(rack), fluxmsg.SubjectToken(gear), fluxmsg.SubjectToken(port)
	rec.Rack, rec.Gear, rec.Port = rack, gear, port
	whole, err := json.Marshal(rec)
	if err != nil {
		return Row{}, false, fmt.Errorf("tapstore: encode a record: %w", err)
	}
	at := rec.Time.UTC()
	return Row{
		MsgID: rec.MsgID, RequestID: rec.RequestID, Rack: rack, Gear: gear, Port: port,
		Dir: string(rec.Direction), At: at, Message: rec.MTI, Flow: rec.Flow, Key: rec.Key,
		RoundTripMicros: rec.RoundTripMicros, Clear: rec.Clear,
		ExpiresAt: at.Add(time.Duration(rec.KeepMillis) * time.Millisecond),
		Record:    string(whole),
	}, true, nil
}

// Files is the directory of the stored records.
type Files struct {
	dir string

	mu sync.Mutex
	db *sql.DB
}

const batchTable = `CREATE TABLE IF NOT EXISTS batch (
	msg_id VARCHAR, request_id VARCHAR, rack VARCHAR, gear VARCHAR, port VARCHAR, dir VARCHAR,
	seen_at TIMESTAMP, message VARCHAR, flow VARCHAR, key VARCHAR, round_trip_us BIGINT,
	clear BOOLEAN, expires_at TIMESTAMP, record VARCHAR)`

// Open opens the directory of the stored records, and makes it if needed.
func Open(dir string) (*Files, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("tapstore: make %s: %w", dir, err)
	}
	// A file half written when the Mixer stopped is written again from the
	// stream: the batch was not confirmed.
	_ = filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(d.Name(), ".parquet.tmp") {
			_ = os.Remove(path)
		}
		return nil
	})
	db, err := sql.Open("duckdb", "?TimeZone=UTC")
	if err != nil {
		return nil, fmt.Errorf("tapstore: open the engine: %w", err)
	}
	// One connection: the in-memory table lives in it.
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(batchTable); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("tapstore: make the batch table: %w", err)
	}
	return &Files{dir: dir, db: db}, nil
}

// Dir is the directory of the stored records.
func (f *Files) Dir() string { return f.dir }

// Close releases the engine.
func (f *Files) Close() error { return f.db.Close() }

// group is the rows of one port and hour.
type group struct {
	rack, gear, port string
	hour             time.Time
}

// Write writes one batch, whose first record has stream sequence first. A
// batch written again with the same first sequence replaces its files.
func (f *Files) Write(ctx context.Context, first uint64, rows []Row) error {
	groups := map[group][]Row{}
	for _, r := range rows {
		g := group{rack: r.Rack, gear: r.Gear, port: r.Port, hour: r.At.Truncate(time.Hour)}
		groups[g] = append(groups[g], r)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	for g, rs := range groups {
		if err := f.writeGroup(ctx, first, g, rs); err != nil {
			return err
		}
	}
	return nil
}

func (f *Files) writeGroup(ctx context.Context, first uint64, g group, rows []Row) error {
	dir := filepath.Join(f.dir, g.rack, g.gear, g.port, g.hour.Format("2006/01/02/15"))
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return fmt.Errorf("tapstore: make %s: %w", dir, err)
	}
	var expires time.Time
	for _, r := range rows {
		if r.ExpiresAt.After(expires) {
			expires = r.ExpiresAt
		}
	}
	prefix := fmt.Sprintf("%020d_", first)
	name := fmt.Sprintf("%s%d_%d.parquet", prefix, len(rows), expires.Unix())
	path := filepath.Join(dir, name)
	tmp := path + ".tmp"

	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("tapstore: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err = tx.ExecContext(ctx, "DELETE FROM batch"); err != nil {
		return fmt.Errorf("tapstore: clear the batch: %w", err)
	}
	ins, err := tx.PrepareContext(ctx, "INSERT INTO batch VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
	if err != nil {
		return fmt.Errorf("tapstore: prepare: %w", err)
	}
	defer func() { _ = ins.Close() }()
	for _, r := range rows {
		if _, err = ins.ExecContext(ctx, r.MsgID, r.RequestID, r.Rack, r.Gear, r.Port, r.Dir, r.At, r.Message, r.Flow, r.Key,
			r.RoundTripMicros, r.Clear, r.ExpiresAt, r.Record); err != nil {
			return fmt.Errorf("tapstore: add a row: %w", err)
		}
	}
	if _, err = tx.ExecContext(ctx, "COPY (SELECT * FROM batch ORDER BY seen_at) TO $path (FORMAT 'parquet', COMPRESSION 'zstd')",
		sql.Named("path", tmp)); err != nil {
		return fmt.Errorf("tapstore: write %s: %w", name, err)
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("tapstore: commit: %w", err)
	}
	// A batch written before with the same first sequence is replaced.
	olds, _ := filepath.Glob(filepath.Join(dir, prefix+"*.parquet"))
	if err = os.Rename(tmp, path); err != nil {
		return fmt.Errorf("tapstore: place %s: %w", name, err)
	}
	for _, old := range olds {
		if old != path {
			_ = os.Remove(old)
		}
	}
	return nil
}

// File is one stored file, read from its name.
type File struct {
	Path    string
	Rack    string
	Gear    string
	Port    string
	Hour    time.Time
	First   uint64
	Rows    int64
	Expires time.Time
	Bytes   int64
}

// List returns the stored files, oldest first.
func (f *Files) List() ([]File, error) {
	var out []File
	err := filepath.WalkDir(f.dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), ".parquet") {
			return nil
		}
		file, ok := parseFile(f.dir, path)
		if !ok {
			return nil
		}
		if info, errInfo := d.Info(); errInfo == nil {
			file.Bytes = info.Size()
		}
		out = append(out, file)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("tapstore: list %s: %w", f.dir, err)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Hour.Equal(out[j].Hour) {
			return out[i].Hour.Before(out[j].Hour)
		}
		return out[i].First < out[j].First
	})
	return out, nil
}

// parseFile reads a stored file from its path below dir.
func parseFile(dir, path string) (File, bool) {
	rel, err := filepath.Rel(dir, path)
	if err != nil {
		return File{}, false
	}
	parts := strings.Split(filepath.ToSlash(rel), "/")
	if len(parts) != 8 {
		return File{}, false
	}
	hour, err := time.Parse("2006/01/02/15", strings.Join(parts[3:7], "/"))
	if err != nil {
		return File{}, false
	}
	fields := strings.Split(strings.TrimSuffix(parts[7], ".parquet"), "_")
	if len(fields) != 3 {
		return File{}, false
	}
	first, err1 := strconv.ParseUint(fields[0], 10, 64)
	rows, err2 := strconv.ParseInt(fields[1], 10, 64)
	exp, err3 := strconv.ParseInt(fields[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return File{}, false
	}
	return File{Path: path, Rack: parts[0], Gear: parts[1], Port: parts[2], Hour: hour.UTC(), First: first, Rows: rows,
		Expires: time.Unix(exp, 0).UTC()}, true
}

// Sweep removes the files whose every row has expired, then, for each Rack
// over maxRows, its oldest files until it is not. It returns the files and
// the rows it removed.
func (f *Files) Sweep(now time.Time, maxRows int64) (files int, rows int64, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list, err := f.List()
	if err != nil {
		return 0, 0, err
	}
	perRack := map[string]int64{}
	var kept []File
	for _, file := range list {
		if !now.Before(file.Expires) {
			if errRm := os.Remove(file.Path); errRm == nil {
				files++
				rows += file.Rows
			}
			continue
		}
		perRack[file.Rack] += file.Rows
		kept = append(kept, file)
	}
	if maxRows > 0 {
		for _, file := range kept {
			if perRack[file.Rack] <= maxRows {
				continue
			}
			if errRm := os.Remove(file.Path); errRm == nil {
				files++
				rows += file.Rows
				perRack[file.Rack] -= file.Rows
			}
		}
	}
	f.removeEmptyDirs()
	return files, rows, nil
}

// removeEmptyDirs removes the directories left without files, deepest first.
func (f *Files) removeEmptyDirs() {
	var dirs []string
	_ = filepath.WalkDir(f.dir, func(path string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && path != f.dir {
			dirs = append(dirs, path)
		}
		return nil
	})
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })
	for _, d := range dirs {
		_ = os.Remove(d) // fails, as it should, on a directory that is not empty
	}
}
