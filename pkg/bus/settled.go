// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

package bus

// recentSettled is how many settled messages a subscription remembers. It is
// well above the messages the client holds for a subscription (a pull asks for
// 500), which are the ones a second copy can hide among.
const recentSettled = 4096

// settledLog remembers the messages a subscription settled last.
//
// The server delivers a message again when its ack wait passes, and that time
// runs while the message waits in the client behind a slow one. After one slow
// message the client therefore holds several copies of everything that waited,
// and each of them would be handled again: a handler that fell behind gets
// more work, and falls further behind.
//
// A sequence alone does not identify a message: a stream that is deleted and
// created again starts at 1. The time the stream stored it goes with it.
type settledLog struct {
	slots []settledMsg // by sequence modulo recentSettled; nil until the first
}

type settledMsg struct {
	seq uint64
	at  int64
}

func (s *settledLog) add(seq uint64, at int64) {
	if s.slots == nil {
		s.slots = make([]settledMsg, recentSettled)
	}
	s.slots[seq%recentSettled] = settledMsg{seq, at}
}

func (s *settledLog) has(seq uint64, at int64) bool {
	return s.slots != nil && s.slots[seq%recentSettled] == settledMsg{seq, at}
}
