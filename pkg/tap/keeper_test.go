// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package tap

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeStore is a stream that can be away, or take only part of a batch.
type fakeStore struct {
	mu    sync.Mutex
	err   error
	part  int // how many records one send takes; 0 takes all
	got   []string
	sends int
	lost  int
}

func (s *fakeStore) send(_ context.Context, records []Kept) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sends++
	if s.err != nil {
		return 0, s.err
	}
	for i, r := range records {
		if string(r.Data) == "huge" {
			return i, ErrRecordTooLarge
		}
		if s.part > 0 && i == s.part {
			return i, errors.New("the connection broke")
		}
		s.got = append(s.got, string(r.Data))
	}
	return len(records), nil
}

func (s *fakeStore) set(err error) { s.mu.Lock(); defer s.mu.Unlock(); s.err = err }

func (s *fakeStore) stored() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.got...)
}

func startKeeper(t *testing.T, s *fakeStore, limit int) *Keeper {
	t.Helper()
	k := newKeeper(s.send, func(n, _ int, _ error) { s.mu.Lock(); defer s.mu.Unlock(); s.lost += n })
	k.linger, k.retry, k.never, k.limit = 5*time.Millisecond, 5*time.Millisecond, 50*time.Millisecond, limit
	go k.run()
	return k
}

func names(n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("r%04d", i)
	}
	return out
}

// What a tap copies while the bus is away is stored once it is back, in order
// and once, also when a send broke in the middle.
func TestKeeper_KeepsTheRecordsOfAnOutage(t *testing.T) {
	s := &fakeStore{err: errors.New("the bus is away"), part: 100}
	k := startKeeper(t, s, 1<<20)
	want := names(1500)
	for _, r := range want {
		require.NoError(t, k.Add("s", []byte(r)))
	}
	time.Sleep(20 * time.Millisecond)
	require.Empty(t, s.stored())
	s.set(nil)
	require.Eventually(t, func() bool { return len(s.stored()) == len(want) }, 10*time.Second, time.Millisecond)
	assert.Equal(t, want, s.stored())
	k.Close(context.Background())
	assert.Zero(t, s.lost)
	assert.Zero(t, k.bytes)
}

// The memory is bounded: the records past it are lost, and counted.
func TestKeeper_CountsWhatDoesNotFit(t *testing.T) {
	s := &fakeStore{err: errors.New("the bus is away")}
	k := startKeeper(t, s, 50)
	for _, r := range names(12) {
		_ = k.Add("s", []byte(r))
	}
	s.set(nil)
	k.Close(context.Background())
	assert.Equal(t, names(10), s.stored())
	assert.Equal(t, 2, s.lost)
	require.Error(t, k.Add("s", []byte("late")), "a closed keeper takes nothing")
}

// Without a Mixer that stores them the records do not pile up.
func TestKeeper_GivesUpWithoutAStore(t *testing.T) {
	s := &fakeStore{err: ErrNoStore}
	k := startKeeper(t, s, 1<<20)
	for _, r := range names(10) {
		require.NoError(t, k.Add("s", []byte(r)))
	}
	require.Eventually(t, func() bool { return k.waiting() == 0 }, 10*time.Second, time.Millisecond)
	s.set(nil)
	require.NoError(t, k.Add("s", []byte("now")))
	require.Eventually(t, func() bool { return len(s.stored()) == 1 }, 10*time.Second, time.Millisecond)
	k.Close(context.Background())
	assert.Equal(t, 10, s.lost)
}

// One record the bus never takes does not hold up the others.
func TestKeeper_SkipsARecordThatIsTooLarge(t *testing.T) {
	s := &fakeStore{}
	k := startKeeper(t, s, 1<<20)
	for _, r := range []string{"a", "huge", "b"} {
		require.NoError(t, k.Add("s", []byte(r)))
	}
	require.Eventually(t, func() bool { return len(s.stored()) == 2 }, 10*time.Second, time.Millisecond)
	k.Close(context.Background())
	assert.Equal(t, []string{"a", "b"}, s.stored())
	assert.Equal(t, 1, s.lost)
}

// Close with the bus away says what is lost and does not wait.
func TestKeeper_CloseWithoutABus(t *testing.T) {
	s := &fakeStore{err: errors.New("the bus is away")}
	k := startKeeper(t, s, 1<<20)
	require.NoError(t, k.Add("s", []byte("x")))
	start := time.Now()
	k.Close(context.Background())
	assert.Less(t, time.Since(start), 5*time.Second)
	assert.Equal(t, 1, s.lost)
	k.Close(context.Background())
}
