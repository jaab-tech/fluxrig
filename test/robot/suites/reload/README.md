# Reload suite

A scenario reload, or a Rack that restarts, loses no message on a guaranteed
wire.

## What it proves

`rack-a` runs a sender that numbers its messages every 50 ms. A guaranteed
wire carries them to a receiver on `rack-b`, which writes the FluxID of each
message it handles to `received.jsonl` in the directory of the Rack. The
suite activates the scenario again twice. Each activation makes both Racks
stop their gears and wires and start them again.

Both Racks reload at the same moment, so the sender on `rack-a` is stopped
for about as long as the wire on `rack-b`. To put messages on the bus while
`rack-b` has no consumer, the suite also runs a publisher outside the Racks.
It sends a FluxMsg on `flux.msg.rack-a.sender.out` every 2 ms, through
JetStream, from before the first reload until after the second.

The check compares the receiver with the stream, not with the senders. The
stream holds what reached the bus. A sender that restarts begins its count
again, and a message still inside a stopping sender never reaches the bus:
neither is a loss on the wire. Every message the stream holds on the subject
must appear in `received.jsonl`. A message can appear two times. The sync
probes that a Rack publishes on the subject when it subscribes are not data,
and the check skips them.

The check covers the whole stream, from the first activation on. The two
Racks apply an activation at different moments, and `rack-a` can send before
`rack-b` subscribes. `rack-b` starts its wire at the time of the activation,
so those messages arrive too.

Each wire on the bus reads through a durable consumer of its own, named for
the Rack and the wire. A reload unsubscribes it and leaves the consumer on the
server, and the next subscription binds it again where it stopped.

After the reloads, the suite stops `rack-b` while the publisher keeps sending,
waits until the stream holds 200 more messages, and starts `rack-b` again. Its
wire binds the consumer it left, and every message the stream holds must
reach the receiver. Then it does the same once more, and deletes the consumer
of the wire while `rack-b` is down, as the server does when the consumer
passes its inactivity limit. `rack-b` creates the consumer again when it
applies the scenario, at the time of the activation that the Mixer sends with
every push, so the messages of the outage still arrive. Messages from before
the outage arrive a second time.

The receiver is a Bento gear, which acknowledges a message when its output
has written it. A message still in its queue or its pipeline when a reload
stops it is not acknowledged, and comes again.

A Rack whose reload or restart deletes the consumer of the wire, and whose
new consumer starts at new messages, fails this check: it loses what the
publisher sent between the two subscriptions.

## What it does not prove

That the Mixer deletes the consumer of a wire that a new scenario drops. The
unit tests of the Mixer and of the bus cover it.

## Run it

```bash
make test-robot-reload
```

It uses ports 4222 and 8090.
