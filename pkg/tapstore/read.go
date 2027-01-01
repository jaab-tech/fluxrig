// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jaab-tech/fluxrig/pkg/fluxmsg"
	"github.com/jaab-tech/fluxrig/pkg/utils"
)

// Query is a search of the stored records. An empty field does not filter.
type Query struct {
	Rack, Gear, Port string
	// From and To bound the time the tap saw the record: From included, To
	// not.
	From, To  time.Time
	MsgID     string
	RequestID string
	// Message is the message type, such as an MTI.
	Message string
	Dir     string
	// MaskedOnly leaves out the records kept clear. A read session gets
	// these only.
	MaskedOnly bool
	// Oldest orders the oldest record first. The default is the newest first.
	Oldest bool
	Limit  int
	Offset int
}

// token is a Rack, gear or port name as its directory names it.
func token(name string) string {
	if name == "" {
		return ""
	}
	return fluxmsg.SubjectToken(name)
}

// files returns the stored files of a Rack, a gear and a port, empty for all,
// that can hold a record seen in [from, to) and not expired at now.
func (f *Files) files(rack, gear, port string, from, to, now time.Time) ([]File, error) {
	list, err := f.List()
	if err != nil {
		return nil, err
	}
	rack, gear, port = token(rack), token(gear), token(port)
	out := list[:0]
	for _, file := range list {
		switch {
		case rack != "" && file.Rack != rack, gear != "" && file.Gear != gear, port != "" && file.Port != port:
		case !now.IsZero() && !now.Before(file.Expires):
		case !from.IsZero() && !file.Hour.Add(time.Hour).After(from):
		case !to.IsZero() && !file.Hour.Before(to):
		default:
			out = append(out, file)
		}
	}
	return out, nil
}

func paths(files []File) []string {
	out := make([]string, len(files))
	for i, file := range files {
		out[i] = file.Path
	}
	return out
}

// sqlList is a list of file paths as a DuckDB list literal. The paths come
// from the directory walk, not from a request, and each quote is doubled.
func sqlList(paths []string) string {
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = "'" + strings.ReplaceAll(p, "'", "''") + "'"
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

// Query returns the stored records that match q and have not expired at now,
// and how many match before the limit and the offset.
func (f *Files) Query(ctx context.Context, q Query, now time.Time) ([]Row, int64, error) {
	f.reading.RLock()
	defer f.reading.RUnlock()
	files, err := f.files(q.Rack, q.Gear, q.Port, q.From, q.To, now)
	if err != nil || len(files) == 0 {
		return nil, 0, err
	}
	cond, args := conditions(q, now)
	src := "read_parquet(" + sqlList(paths(files)) + ")"

	var total int64
	if err = f.reads.QueryRowContext(ctx, "SELECT count(*) FROM "+src+" WHERE "+cond, args...).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("tapstore: count the records: %w", err)
	}
	order := "seen_at DESC, msg_id DESC"
	if q.Oldest {
		order = "seen_at, msg_id"
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	page, err := f.page(ctx, files, "WHERE "+cond+" ORDER BY "+order+" LIMIT $limit OFFSET $offset",
		append(args, sql.Named("limit", limit), sql.Named("offset", max(q.Offset, 0))))
	if err != nil {
		return nil, 0, err
	}
	rows, err := f.rowsAt(ctx, page)
	if err != nil {
		return nil, 0, err
	}
	return rows, total, nil
}

// place is where a stored record is: its file, and its row in it.
type place struct {
	file string
	row  int64
}

// page returns where the records of a page are, in its order. It sorts the
// columns of the order only: with the whole records in it, a sort of some
// hundred thousand of them took gigabytes of memory to return a hundred.
func (f *Files) page(ctx context.Context, files []File, rest string, args []any) ([]place, error) {
	rs, err := f.reads.QueryContext(ctx, "SELECT filename, file_row_number FROM read_parquet("+sqlList(paths(files))+
		", filename = true, file_row_number = true) "+rest, args...)
	if err != nil {
		return nil, fmt.Errorf("tapstore: find the records: %w", err)
	}
	defer func() { _ = rs.Close() }()
	var out []place
	for rs.Next() {
		var p place
		if err = rs.Scan(&p.file, &p.row); err != nil {
			return nil, fmt.Errorf("tapstore: find a record: %w", err)
		}
		out = append(out, p)
	}
	if err = rs.Err(); err != nil {
		return nil, fmt.Errorf("tapstore: find the records: %w", err)
	}
	return out, nil
}

// readFiles is how many files one statement of rowsAt reads, which bounds the
// memory of a page whose records are in many files.
const readFiles = 16

// rowsAt reads the records at the places of page, in its order.
func (f *Files) rowsAt(ctx context.Context, page []place) ([]Row, error) {
	var (
		out   = make([]Row, len(page))
		at    = make(map[place]int, len(page))
		names []string
		rows  = map[string][]string{}
		read  int
	)
	for i, p := range page {
		at[p] = i
		if rows[p.file] == nil {
			names = append(names, p.file)
		}
		rows[p.file] = append(rows[p.file], strconv.FormatInt(p.row, 10))
	}
	for part := range slices.Chunk(names, readFiles) {
		// A statement for each file, with its own rows: one condition over
		// all the files and rows takes many times as long.
		stmts := make([]string, len(part))
		for i, name := range part {
			stmts[i] = fmt.Sprintf("SELECT %d, file_row_number, msg_id, request_id, rack, gear, port, dir, seen_at, message, flow, key, "+
				"round_trip_us, clear, expires_at, record FROM read_parquet(%s, file_row_number = true) WHERE file_row_number IN (%s)",
				i, sqlList([]string{name}), strings.Join(rows[name], ", "))
		}
		n, err := f.readInto(ctx, out, at, part, strings.Join(stmts, " UNION ALL "))
		if err != nil {
			return nil, err
		}
		read += n
	}
	if read != len(page) {
		return nil, fmt.Errorf("tapstore: read %d of the %d records of the page", read, len(page))
	}
	return out, nil
}

// readInto runs stmt, a part of rowsAt over the files of part, and puts each
// record where at says. It returns how many it read.
func (f *Files) readInto(ctx context.Context, out []Row, at map[place]int, part []string, stmt string) (int, error) {
	rs, err := f.reads.QueryContext(ctx, stmt)
	if err != nil {
		return 0, fmt.Errorf("tapstore: read the records: %w", err)
	}
	defer func() { _ = rs.Close() }()
	read := 0
	for rs.Next() {
		var (
			r    Row
			file int
			row  int64
		)
		if err = rs.Scan(&file, &row, &r.MsgID, &r.RequestID, &r.Rack, &r.Gear, &r.Port, &r.Dir, &r.At, &r.Message, &r.Flow, &r.Key,
			&r.RoundTripMicros, &r.Clear, &r.ExpiresAt, &r.Record); err != nil {
			return 0, fmt.Errorf("tapstore: read a record: %w", err)
		}
		i, ok := at[place{part[file], row}]
		if !ok {
			return 0, fmt.Errorf("tapstore: %s has an unexpected row %d", part[file], row)
		}
		r.At, r.ExpiresAt = r.At.UTC(), r.ExpiresAt.UTC()
		out[i] = r
		read++
	}
	if err = rs.Err(); err != nil {
		return 0, fmt.Errorf("tapstore: read the records: %w", err)
	}
	return read, nil
}

// conditions is the WHERE clause of q, with its arguments.
func conditions(q Query, now time.Time) (string, []any) {
	where := []string{"expires_at > $now"}
	args := []any{sql.Named("now", now.UTC())}
	add := func(cond, name string, v any) {
		where = append(where, cond)
		args = append(args, sql.Named(name, v))
	}
	if !q.From.IsZero() {
		add("seen_at >= $from", "from", q.From.UTC())
	}
	if !q.To.IsZero() {
		add("seen_at < $to", "to", q.To.UTC())
	}
	for _, c := range []struct{ col, v string }{
		{"msg_id", q.MsgID}, {"request_id", q.RequestID}, {"message", q.Message}, {"dir", q.Dir},
	} {
		if c.v != "" {
			add(c.col+" = $"+c.col, c.col, c.v)
		}
	}
	if q.MaskedOnly {
		where = append(where, "NOT clear")
	}
	return strings.Join(where, " AND "), args
}

// Bucket is how many stored records a tap saw in one interval, from At.
type Bucket struct {
	At    time.Time
	Count int64
}

// Histogram counts the stored records that match q in intervals of width,
// oldest first. An interval with none is absent. Limit, Offset and Oldest of
// q do not apply.
func (f *Files) Histogram(ctx context.Context, q Query, width time.Duration, now time.Time) ([]Bucket, error) {
	if width < time.Second {
		return nil, fmt.Errorf("tapstore: an interval is a second or longer, got %s", width)
	}
	f.reading.RLock()
	defer f.reading.RUnlock()
	files, err := f.files(q.Rack, q.Gear, q.Port, q.From, q.To, now)
	if err != nil || len(files) == 0 {
		return nil, err
	}
	cond, args := conditions(q, now)
	args = append(args, sql.Named("width", int64(width/time.Second)))
	src := "read_parquet(" + sqlList(paths(files)) + ")"
	rs, err := f.reads.QueryContext(ctx, "SELECT time_bucket(to_seconds($width), seen_at) AS bucket_at, count(*) FROM "+src+
		" WHERE "+cond+" GROUP BY bucket_at ORDER BY bucket_at", args...)
	if err != nil {
		return nil, fmt.Errorf("tapstore: count the records by interval: %w", err)
	}
	defer func() { _ = rs.Close() }()
	var out []Bucket
	for rs.Next() {
		var b Bucket
		if err := rs.Scan(&b.At, &b.Count); err != nil {
			return nil, fmt.Errorf("tapstore: read a count: %w", err)
		}
		b.At = b.At.UTC()
		out = append(out, b)
	}
	return out, rs.Err()
}

// Usage is what the store holds for one port.
type Usage struct {
	Rack, Gear, Port string
	Files            int
	Bytes            int64
	// Rows, Oldest and Newest count the records that have not expired.
	Rows           int64
	Oldest, Newest time.Time
}

// Usage returns what the store holds, by port.
func (f *Files) Usage(ctx context.Context, now time.Time) ([]Usage, error) {
	f.reading.RLock()
	defer f.reading.RUnlock()
	list, err := f.List()
	if err != nil || len(list) == 0 {
		return nil, err
	}
	type key struct{ rack, gear, port string }
	by := map[key]*Usage{}
	for _, file := range list {
		k := key{file.Rack, file.Gear, file.Port}
		u := by[k]
		if u == nil {
			u = &Usage{Rack: file.Rack, Gear: file.Gear, Port: file.Port}
			by[k] = u
		}
		u.Files++
		u.Bytes += file.Bytes
	}
	rs, err := f.reads.QueryContext(ctx, "SELECT rack, gear, port, count(*), min(seen_at), max(seen_at) FROM read_parquet("+
		sqlList(paths(list))+") WHERE expires_at > $now GROUP BY rack, gear, port", sql.Named("now", now.UTC()))
	if err != nil {
		return nil, fmt.Errorf("tapstore: count the stored records: %w", err)
	}
	defer func() { _ = rs.Close() }()
	for rs.Next() {
		var (
			k              key
			rows           int64
			oldest, newest time.Time
		)
		if err = rs.Scan(&k.rack, &k.gear, &k.port, &rows, &oldest, &newest); err != nil {
			return nil, fmt.Errorf("tapstore: read a count: %w", err)
		}
		if u := by[k]; u != nil {
			u.Rows, u.Oldest, u.Newest = rows, oldest.UTC(), newest.UTC()
		}
	}
	if err = rs.Err(); err != nil {
		return nil, fmt.Errorf("tapstore: count the stored records: %w", err)
	}
	out := make([]Usage, 0, len(by))
	for _, u := range by {
		out = append(out, *u)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Rack != out[j].Rack {
			return out[i].Rack < out[j].Rack
		}
		if out[i].Gear != out[j].Gear {
			return out[i].Gear < out[j].Gear
		}
		return out[i].Port < out[j].Port
	})
	return out, nil
}

// Purge names the records to remove: those of a Rack, a gear and a port,
// empty for all, seen before Before, zero for all.
type Purge struct {
	Rack, Gear, Port string
	Before           time.Time
}

// Purge removes the records p names. A file that holds records on both sides
// of Before is written again with the later ones. It returns the rows it
// removed, expired ones included.
func (f *Files) Purge(ctx context.Context, p Purge) (int64, error) {
	f.writing.Lock()
	defer f.writing.Unlock()
	files, err := f.files(p.Rack, p.Gear, p.Port, time.Time{}, p.Before, time.Time{})
	if err != nil {
		return 0, err
	}
	var rows int64
	for _, file := range files {
		if p.Before.IsZero() || !file.Hour.Add(time.Hour).After(p.Before) {
			if err = f.remove(file.Path); err != nil {
				return rows, fmt.Errorf("tapstore: remove %s: %w", file.Path, err)
			}
			rows += file.Rows
			continue
		}
		removed, errCut := f.cut(ctx, file, p.Before)
		rows += removed
		if errCut != nil {
			return rows, errCut
		}
	}
	f.removeEmptyDirs()
	return rows, nil
}

// remove takes one file away, once no search reads it.
func (f *Files) remove(path string) error {
	f.reading.Lock()
	defer f.reading.Unlock()
	return os.Remove(path)
}

// cut writes file again without its records seen before before.
func (f *Files) cut(ctx context.Context, file File, before time.Time) (int64, error) {
	src := "read_parquet(" + sqlList([]string{file.Path}) + ")"
	var (
		keep    int64
		expires sql.NullTime
	)
	if err := f.db.QueryRowContext(ctx, "SELECT count(*), max(expires_at) FROM "+src+" WHERE seen_at >= $before",
		sql.Named("before", before.UTC())).Scan(&keep, &expires); err != nil {
		return 0, fmt.Errorf("tapstore: read %s: %w", file.Path, err)
	}
	if keep == file.Rows {
		return 0, nil
	}
	if keep == 0 {
		if err := f.remove(file.Path); err != nil {
			return 0, fmt.Errorf("tapstore: remove %s: %w", file.Path, err)
		}
		return file.Rows, nil
	}
	name := fileName(file.First, keep, expires.Time, file.Last)
	path := filepath.Join(filepath.Dir(file.Path), name)
	tmp := path + ".tmp"
	if _, err := f.db.ExecContext(ctx, "COPY (SELECT * FROM "+src+" WHERE seen_at >= $before ORDER BY seen_at) TO $path (FORMAT 'parquet', COMPRESSION 'zstd')",
		sql.Named("before", before.UTC()), sql.Named("path", tmp)); err != nil {
		return 0, fmt.Errorf("tapstore: write %s: %w", name, err)
	}
	if err := utils.SyncPaths(tmp); err != nil {
		_ = os.Remove(tmp)
		return 0, fmt.Errorf("tapstore: %w", err)
	}
	f.reading.Lock()
	defer f.reading.Unlock()
	if err := os.Rename(tmp, path); err != nil {
		return 0, fmt.Errorf("tapstore: place %s: %w", name, err)
	}
	if err := utils.SyncPaths(filepath.Dir(path)); err != nil {
		return 0, fmt.Errorf("tapstore: %w", err)
	}
	if path != file.Path {
		if err := os.Remove(file.Path); err != nil {
			return 0, fmt.Errorf("tapstore: remove %s: %w", file.Path, err)
		}
	}
	return file.Rows - keep, nil
}
