// Copyright (c) 2026 JAAB Tech SAS, Uruguay
// SPDX-License-Identifier: Apache-2.0

/*
Package observer implements the observer gear: it watches requests and their
replies pass and measures the time between them, without changing either.

Requests travel in → out, replies in_reply → out_reply. The observer pairs a
reply with its request by correlation_key, with the Conductor's semantics. It
keeps only the key and the time a request passed, never the message, and it
never holds or fails traffic: a request it cannot track still passes, and is
counted.

It is protocol-neutral. It reads only the correlation fields and, if
configured, the field that carries the reply's result code.

Counts per run. A run controller starts a run with sim.start (with a run_id)
and stops it with sim.stop. The observer then publishes its run report
(package runstats) on flux.runstats.<controller>.<rack>, under the name of the
Rack it runs on: requests received, matched, unmatched, expired, still in
flight, duplicates, untracked, result codes, and the round-trip histogram.
With per-Rack NATS permissions a Rack can publish there only under its own
name, which is how the controller knows who sent a report. Without a
controller, the observer only exports its metrics.

Limits. State lives in memory, on one Rack: requests and replies must pass the
same observer, and a restart forgets the requests in flight. The binding walk
treats the observer as opaque, so a Conductor that watches a destination's link
state through it falls back to outcome-based sensing.
*/
package observer
