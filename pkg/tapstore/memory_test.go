// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The engine keeps nothing of a batch it wrote. Rows deleted from a table in
// memory keep their memory, so a Mixer that stored taps grew for as long as it
// ran.
func TestFiles_WriteKeepsNoMemory(t *testing.T) {
	f := openFiles(t)
	rows := make([]Row, 2000)
	for i := range rows {
		rows[i] = Row{MsgID: fmt.Sprint(i), Rack: "rack-a", Gear: "enc", Port: "out", At: t0, ExpiresAt: t0.Add(time.Hour), Record: strings.Repeat("x", 500)}
	}
	used := func() (n int64) {
		require.NoError(t, f.db.QueryRow("SELECT coalesce(sum(memory_usage_bytes), 0)::BIGINT FROM duckdb_memory() WHERE tag = 'IN_MEMORY_TABLE'").Scan(&n))
		return n
	}
	for i := range uint64(20) {
		require.NoError(t, f.Write(context.Background(), i+1, rows))
	}
	// One batch is about 1 MiB; twenty of them were kept.
	require.Less(t, used(), int64(2<<20))
}
