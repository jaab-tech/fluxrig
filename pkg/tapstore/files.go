// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

// Package tapstore keeps the records of the taps opened with a keep.
//
// A Rack publishes a copy of each record of such a tap on
// flux.tapkeep.<rack>.<gear>.<port>, and a stream captures it. The Mixer that
// holds the store lease reads the stream and writes the records to Parquet
// files on its disk, one directory per Rack, gear and port and one per hour:
//
//	<dir>/<rack>/<gear>/<port>/YYYY/MM/DD/HH/<first seq>_<rows>_<expires>[_<last seq>].parquet
//
// The name of a file carries the stream sequence of the first record of its
// batch, the number of rows, and the latest expiry it holds, in Unix seconds.
// A batch written again after a restart replaces its own files, and the sweep
// and the row cap work from the names alone. Small files are joined (Merge):
// the name of a joined file also carries the first sequence of its last batch,
// and the file stands for every file from the one to the other.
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

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/store/duckdb" // its driver writes and reads the Parquet files
	"github.com/jaab-tech/fluxrig/pkg/tap"
	"github.com/jaab-tech/fluxrig/pkg/utils"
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

	// writing makes the writes, the sweeps and the purges take turns, and
	// guards db, where they work.
	writing sync.Mutex
	db      *sql.DB

	// A search lists the files and then reads them, so none of them may go
	// meanwhile: it holds reading, and what removes or replaces a file takes
	// it whole. A new file needs no lock, so a write does not wait for the
	// searches. It is taken after writing.
	reading sync.RWMutex
	reads   *sql.DB
}

// readers is how many searches run at the same time. The engine uses all
// the cores for one, so more of them only wait on each other.
const readers = 4

const batchTable = `CREATE OR REPLACE TABLE batch (
	msg_id VARCHAR, request_id VARCHAR, rack VARCHAR, gear VARCHAR, port VARCHAR, dir VARCHAR,
	seen_at TIMESTAMP, message VARCHAR, flow VARCHAR, key VARCHAR, round_trip_us BIGINT,
	clear BOOLEAN, expires_at TIMESTAMP, record VARCHAR)`

// batchColumns are the columns of the batch table, in the order of a row.
var batchColumns = []string{"msg_id", "request_id", "rack", "gear", "port", "dir", "seen_at", "message", "flow", "key",
	"round_trip_us", "clear", "expires_at", "record"}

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
	// The searches have an engine of their own, which holds no table.
	reads, err := sql.Open("duckdb", "?TimeZone=UTC")
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("tapstore: open the engine of the searches: %w", err)
	}
	reads.SetMaxOpenConns(readers)
	reads.SetMaxIdleConns(readers)
	f := &Files{dir: dir, db: db, reads: reads}
	// What a merge had joined and not removed when the Mixer stopped.
	all, err := f.list()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	_, replaced := current(all)
	for _, file := range replaced {
		_ = os.Remove(file.Path)
	}
	return f, nil
}

// Dir is the directory of the stored records.
func (f *Files) Dir() string { return f.dir }

// Close releases the engines.
func (f *Files) Close() error { return errors.Join(f.db.Close(), f.reads.Close()) }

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
	f.writing.Lock()
	defer f.writing.Unlock()
	var paths, tmps, dirs []string
	defer func() {
		for _, tmp := range tmps {
			_ = os.Remove(tmp) // the ones an error left
		}
	}()
	for g, rs := range groups {
		path := f.pathOf(first, g, rs)
		if err := utils.MkdirAllSynced(f.dir, filepath.Dir(path), 0o750); err != nil {
			return fmt.Errorf("tapstore: make %s: %w", filepath.Dir(path), err)
		}
		paths, tmps, dirs = append(paths, path), append(tmps, path+".tmp"), append(dirs, filepath.Dir(path))
		if err := f.writeGroup(ctx, path+".tmp", rs); err != nil {
			return err
		}
	}
	// The stream forgets the batch once Write returns, so the files and
	// their names are on the disk by then.
	if err := utils.SyncPaths(tmps...); err != nil {
		return fmt.Errorf("tapstore: %w", err)
	}
	for _, path := range paths {
		if err := f.place(path, first); err != nil {
			return err
		}
	}
	if err := utils.SyncPaths(dirs...); err != nil {
		return fmt.Errorf("tapstore: %w", err)
	}
	return nil
}

// pathOf is the file of the rows of one group.
func (f *Files) pathOf(first uint64, g group, rows []Row) string {
	var expires time.Time
	for _, r := range rows {
		if r.ExpiresAt.After(expires) {
			expires = r.ExpiresAt
		}
	}
	return filepath.Join(f.dir, g.rack, g.gear, g.port, g.hour.Format("2006/01/02/15"),
		fileName(first, int64(len(rows)), expires, first))
}

// writeGroup writes rows to the file tmp.
func (f *Files) writeGroup(ctx context.Context, tmp string, rows []Row) error {
	// The table is a scratch pad in memory, new for each use, so its steps
	// need no transaction around them. It is replaced and not emptied: rows
	// deleted from a table in memory keep their memory.
	conn, err := f.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("tapstore: open a connection: %w", err)
	}
	defer func() { _ = conn.Close() }()
	if _, err = conn.ExecContext(ctx, batchTable); err != nil {
		return fmt.Errorf("tapstore: make the batch table: %w", err)
	}
	values := make([][]any, 0, len(rows))
	for _, r := range rows {
		values = append(values, []any{r.MsgID, r.RequestID, r.Rack, r.Gear, r.Port, r.Dir, r.At, r.Message, r.Flow, r.Key,
			r.RoundTripMicros, r.Clear, r.ExpiresAt, r.Record})
	}
	if err = duckdb.AppendRows(conn, "batch", batchColumns, values); err != nil {
		return fmt.Errorf("tapstore: add the rows: %w", err)
	}
	if _, err = conn.ExecContext(ctx, "COPY (SELECT * FROM batch ORDER BY seen_at) TO $path (FORMAT 'parquet', COMPRESSION 'zstd')",
		sql.Named("path", tmp)); err != nil {
		return fmt.Errorf("tapstore: write %s: %w", tmp, err)
	}
	return nil
}

// place gives a written file its name. A file written before for the same
// batch, one with the same first sequence, is replaced.
func (f *Files) place(path string, first uint64) error {
	olds, _ := filepath.Glob(filepath.Join(filepath.Dir(path), fmt.Sprintf("%020d_*.parquet", first)))
	if len(olds) > 0 {
		f.reading.Lock()
		defer f.reading.Unlock()
	}
	if err := os.Rename(path+".tmp", path); err != nil {
		return fmt.Errorf("tapstore: place %s: %w", path, err)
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
	Last    uint64 // First, unless the file is a joined one
	Rows    int64
	Expires time.Time
	Bytes   int64
}

// List returns the stored files, oldest first.
func (f *Files) List() ([]File, error) {
	all, err := f.list()
	if err != nil {
		return nil, err
	}
	files, _ := current(all)
	return files, nil
}

func (f *Files) list() ([]File, error) {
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
	if len(fields) != 3 && len(fields) != 4 {
		return File{}, false
	}
	first, err1 := strconv.ParseUint(fields[0], 10, 64)
	rows, err2 := strconv.ParseInt(fields[1], 10, 64)
	exp, err3 := strconv.ParseInt(fields[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return File{}, false
	}
	last := first
	if len(fields) == 4 {
		if last, err = strconv.ParseUint(fields[3], 10, 64); err != nil || last <= first {
			return File{}, false
		}
	}
	return File{Path: path, Rack: parts[0], Gear: parts[1], Port: parts[2], Hour: hour.UTC(), First: first, Last: last, Rows: rows,
		Expires: time.Unix(exp, 0).UTC()}, true
}

// Swept is what a sweep removed.
type Swept struct {
	Files int
	Rows  int64
	// Early counts, by Rack, the rows removed for the row cap, before the end
	// of their keep.
	Early map[string]int64
}

// Sweep removes the files whose every row has expired, then, for each Rack
// over maxRows, its oldest files until it is not.
func (f *Files) Sweep(now time.Time, maxRows int64) (Swept, error) {
	f.writing.Lock()
	defer f.writing.Unlock()
	list, err := f.List()
	if err != nil {
		return Swept{}, err
	}
	f.reading.Lock()
	defer f.reading.Unlock()
	swept := Swept{Early: map[string]int64{}}
	perRack := map[string]int64{}
	var kept []File
	for _, file := range list {
		if !now.Before(file.Expires) {
			if errRm := os.Remove(file.Path); errRm == nil {
				swept.Files++
				swept.Rows += file.Rows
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
				swept.Files++
				swept.Rows += file.Rows
				swept.Early[file.Rack] += file.Rows
				perRack[file.Rack] -= file.Rows
			}
		}
	}
	f.removeEmptyDirs()
	return swept, nil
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
