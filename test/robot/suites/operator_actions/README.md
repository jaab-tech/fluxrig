# Operator actions suite

What an operator does to a running deployment, end to end: the Mixer API, a
real Rack, and the effect on the gears.

## What it proves

`rack-a` runs a sender and a receiver on an internal wire. The receiver
writes the FluxID of each message it handles to `received.jsonl`, in the
directory of the Rack. The suite reads that file to see what reached the
receiver.

| Case | What it checks |
|---|---|
| Gears listed | `GET /racks/rack-a/gears` names the receiver as running, with `in` among the ports a message can be injected into |
| Pause | After `POST .../receiver/pause` the gear is paused, with the reason given, and the receiver writes nothing for 1.5 s. At one message every 100 ms, a gear that kept running would write about fifteen |
| Resume | The gear runs again, and the receiver writes again |
| Restart | The sender reports at least one restart and runs, and messages reach the receiver |
| Inject | `POST .../receiver/ports/in/inject` answers with a FluxID, and the receiver writes that FluxID. An unknown port is refused with 404 |
| Tap viewers | Two viewers open the same tap and the list counts 2. When one leaves the tap stays open with 1, and when the other leaves it closes |
| Retire a scenario | Both versions are filed in the store and v1.1.0 is activated. v1.0.0 is retired: the listing marks it, its activation is refused with 409, and a restore lifts the mark. The active v1.1.0 cannot be retired (409) |
| Retire a spec | The reference spec is uploaded, retired, marked in its listing, and restored |
| Log level | `POST /racks/<id>/log-level` with `debug` reaches the Rack, which logs the change |
| Shutdown | `POST /racks/<id>/shutdown` answers once, and the Rack logs the command and exits |

The audit records of these actions are covered by the unit tests of
`pkg/mixer/api`. This suite runs a Mixer with no audit trail.

## Run it

```bash
make test-robot-operator-actions
```

The run's working directory is under `/tmp/fluxrig/work_robot_operator_actions_*`,
with the Rack's log and `received.jsonl`.
