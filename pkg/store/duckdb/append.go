// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package duckdb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"

	duck "github.com/duckdb/duckdb-go/v2"
	"github.com/google/uuid"
)

// AppendRows adds rows to table through DuckDB's appender: one transaction
// and no query plan for the whole set. An INSERT for each row pays for both
// every time, which costs milliseconds of CPU a row.
//
// Each row holds one value for each of columns, in that order; the other
// columns take their default. The rows are stored together or not at all: on
// an error none of them is in the table.
func (s *Store) AppendRows(ctx context.Context, table string, columns []string, rows [][]any) (err error) {
	if len(rows) == 0 {
		return nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("append to %s: %w", table, err)
	}
	defer func() { err = errors.Join(err, conn.Close()) }()
	return AppendRows(conn, table, columns, rows)
}

// AppendRows is Store.AppendRows on a connection of any DuckDB database.
func AppendRows(conn *sql.Conn, table string, columns []string, rows [][]any) error {
	if len(rows) == 0 {
		return nil
	}
	return conn.Raw(func(dc any) error {
		raw, ok := dc.(driver.Conn)
		if !ok {
			return fmt.Errorf("append to %s: unexpected connection type %T", table, dc)
		}
		app, errApp := duck.NewAppenderWithColumns(raw, "", "", table, columns)
		if errApp != nil {
			return errApp
		}
		var values []driver.Value
		for _, row := range rows {
			if cap(values) < len(row) {
				values = make([]driver.Value, len(row))
			} else {
				values = values[:len(row)]
			}
			for i, v := range row {
				if id, isID := v.(uuid.UUID); isID {
					v = duck.UUID(id)
				}
				values[i] = v
			}
			if errRow := app.AppendRow(values...); errRow != nil {
				// Close writes what the appender holds, so the rows before
				// this one are cleared first.
				return errors.Join(errRow, app.Clear(), app.Close())
			}
		}
		return app.Close()
	})
}
