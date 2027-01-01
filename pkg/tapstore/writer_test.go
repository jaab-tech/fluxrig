// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tapstore

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"

	"github.com/jaab-tech/fluxrig/pkg/snake"
	"github.com/jaab-tech/fluxrig/pkg/tap"
)

const testStream = "flux-tap-records"

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func startKeepStream(t *testing.T) jetstream.JetStream {
	t.Helper()
	s, err := snake.NewServer(context.Background(), snake.Config{
		Port: -1, StoreDir: t.TempDir(), StreamName: testStream, StreamSubjects: []string{tap.KeepSubjects},
	})
	require.NoError(t, err)
	t.Cleanup(s.Shutdown)
	nc, err := nats.Connect(s.ClientURL())
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	return js
}

func publishKept(t *testing.T, js jetstream.JetStream, rack, gear string, from, to int, keep time.Duration) {
	t.Helper()
	for i := from; i <= to; i++ {
		_, err := js.Publish(context.Background(), tap.KeepSubject(rack, gear, "out"), recordData(t, tap.Record{
			Time: time.Now(), MsgID: fmt.Sprintf("m%d", i), Direction: tap.Out, MTI: "0200", KeepMillis: keep.Milliseconds(),
		}))
		require.NoError(t, err)
	}
}

// runWriter runs a writer until the test ends or stop is called. held, when
// set, is the lease.
func runWriter(t *testing.T, js jetstream.JetStream, f *Files, held *atomic.Bool) (stop func()) {
	t.Helper()
	w := &Writer{
		JS: js, Stream: testStream, Files: f, BatchInterval: 100 * time.Millisecond, SweepInterval: time.Hour,
		LeaseCheck: 20 * time.Millisecond, MaxRows: 1000, Log: quiet,
	}
	if held != nil {
		w.Held = held.Load
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	var stopped atomic.Bool
	stop = func() {
		if stopped.CompareAndSwap(false, true) {
			cancel()
			<-done
		}
	}
	t.Cleanup(stop)
	return stop
}

func waitRows(t *testing.T, f *Files, want int) {
	t.Helper()
	require.Eventually(t, func() bool { return countRows(t, f) == want }, 10*time.Second, 20*time.Millisecond,
		"want %d stored rows", want)
}

func ackFloor(t *testing.T, js jetstream.JetStream) uint64 {
	t.Helper()
	c, err := js.Consumer(context.Background(), testStream, Durable)
	require.NoError(t, err)
	info, err := c.Info(context.Background())
	require.NoError(t, err)
	return info.AckFloor.Stream
}

// The kept records land in files under their Rack, gear and port, the records
// without a keep do not, and the batch is confirmed once written.
func TestWriterStoresKeptRecordsAndConfirmsThem(t *testing.T) {
	js := startKeepStream(t)
	f := openFiles(t)
	publishKept(t, js, "rack-a", "enc", 1, 3, time.Hour)
	publishKept(t, js, "rack-a", "enc", 4, 4, 0)
	publishKept(t, js, "rack-b", "dec", 5, 6, time.Hour)
	runWriter(t, js, f, nil)

	waitRows(t, f, 5)
	require.Eventually(t, func() bool { return ackFloor(t, js) == 6 }, 10*time.Second, 20*time.Millisecond)
	list, err := f.List()
	require.NoError(t, err)
	racks := map[string]bool{}
	for _, file := range list {
		racks[file.Rack+"/"+file.Gear+"/"+file.Port] = true
	}
	require.Equal(t, map[string]bool{"rack-a/enc/out": true, "rack-b/dec/out": true}, racks)
}

// A Mixer without the lease writes nothing, and starts when it takes it.
func TestWriterWritesOnlyWithTheLease(t *testing.T) {
	js := startKeepStream(t)
	f := openFiles(t)
	var held atomic.Bool
	runWriter(t, js, f, &held)
	publishKept(t, js, "rack-a", "enc", 1, 2, time.Hour)

	for range 10 {
		time.Sleep(50 * time.Millisecond)
		require.Zero(t, countRows(t, f))
	}
	held.Store(true)
	waitRows(t, f, 2)
}

// A new holder goes on from the last batch the previous one confirmed: it
// writes what was not confirmed, and not what was.
func TestANewHolderWritesWhatWasNotConfirmed(t *testing.T) {
	js := startKeepStream(t)
	first := openFiles(t)
	publishKept(t, js, "rack-a", "enc", 1, 3, time.Hour)
	stop := runWriter(t, js, first, nil)
	waitRows(t, first, 3)
	require.Eventually(t, func() bool { return ackFloor(t, js) == 3 }, 10*time.Second, 20*time.Millisecond)
	stop()

	// A holder that read a batch and stopped before it confirmed it.
	publishKept(t, js, "rack-a", "enc", 4, 6, time.Hour)
	c, err := js.Consumer(context.Background(), testStream, Durable)
	require.NoError(t, err)
	msgs, err := c.Fetch(3, jetstream.FetchMaxWait(time.Second))
	require.NoError(t, err)
	n := 0
	for range msgs.Messages() {
		n++
	}
	require.Equal(t, 3, n, "the stopped holder read the batch")

	second := openFiles(t)
	runWriter(t, js, second, nil)
	waitRows(t, second, 3)
	// Not require.Never: it can return while its last check still runs, and that
	// check then reads a directory the end of the test removed.
	for range 6 {
		time.Sleep(50 * time.Millisecond)
		require.Equal(t, 3, countRows(t, second), "a record is written once")
	}
}

// The confirmation of a batch confirms everything before it, so after a batch
// that was not written the writer goes back to it before it reads on.
func TestWriter_AFailedBatchIsWrittenBeforeTheNext(t *testing.T) {
	js := startKeepStream(t)
	f := openFiles(t)
	publishKept(t, js, "rack-a", "enc", 1, 3, time.Hour)

	// A file where the directory of the Rack goes: the first batch fails.
	blocker := filepath.Join(f.Dir(), "rack-a")
	require.NoError(t, os.WriteFile(blocker, nil, 0o600))
	w := &Writer{
		JS: js, Stream: testStream, Files: f, BatchInterval: 200 * time.Millisecond, SweepInterval: time.Hour,
		LeaseCheck: 10 * time.Millisecond, Log: slog.Default(),
	}
	ctx, cancel := context.WithCancel(context.Background())
	cons, err := w.takeOver(ctx)
	require.NoError(t, err)
	require.False(t, w.batch(ctx, cons), "the first batch cannot be written")

	require.NoError(t, os.Remove(blocker))
	publishKept(t, js, "rack-a", "enc", 4, 6, time.Hour)
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, func() bool { return countRows(t, f) == 6 }, 10*time.Second, 50*time.Millisecond)
}

// A batch takes more than the 1000 records the server hands out without a
// confirmation by default, and ends at its limit without waiting for its
// interval: the writer keeps up with whatever arrives.
func TestWriter_ABatchIsNotHeldAtTheServerDefault(t *testing.T) {
	js := startKeepStream(t)
	f := openFiles(t)
	publishKept(t, js, "rack-a", "enc", 1, 1600, time.Hour)
	w := &Writer{JS: js, Stream: testStream, Files: f, BatchInterval: time.Minute, SweepInterval: time.Hour, Log: quiet, limit: 1500}
	cons, err := w.takeOver(context.Background())
	require.NoError(t, err)
	start := time.Now()
	require.True(t, w.batch(context.Background(), cons))
	require.Less(t, time.Since(start), w.BatchInterval, "the batch waited out its interval")
	require.Equal(t, 1500, countRows(t, f))
}
