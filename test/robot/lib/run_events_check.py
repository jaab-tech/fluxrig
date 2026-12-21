# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
"""Check of the RunEvents listener: `make test-robot-events`.

Runs a suite of three tests (pass, fail, skip) that needs no binaries, with the
listener attached the way run.sh attaches it, and checks the lines it wrote.
A run without FLUXRIG_ROBOT_EVENTS writes nothing.
"""

import json
import os
import sys
import tempfile

import robot

LIB = os.path.dirname(os.path.abspath(__file__))

SUITE = """\
*** Test Cases ***
Passes
    [Tags]    smoke
    Log    fine

Fails
    Fail    the failure message

Skips
    Skip    not here
"""


def run(workdir, events):
    suite = os.path.join(workdir, "events_fixture.robot")
    with open(suite, "w", encoding="utf-8") as f:
        f.write(SUITE)
    env_before = os.environ.pop("FLUXRIG_ROBOT_EVENTS", None)
    if events:
        os.environ["FLUXRIG_ROBOT_EVENTS"] = events
    try:
        with open(os.devnull, "w") as quiet:
            return robot.run(
                suite,
                outputdir=os.path.join(workdir, "results"),
                pythonpath=[LIB],
                listener="RunEvents",
                stdout=quiet,
                stderr=quiet,
            )
    finally:
        os.environ.pop("FLUXRIG_ROBOT_EVENTS", None)
        if env_before is not None:
            os.environ["FLUXRIG_ROBOT_EVENTS"] = env_before


def check(cond, what, problems):
    if not cond:
        problems.append(what)


def main():
    problems = []
    with tempfile.TemporaryDirectory(prefix="run_events_") as workdir:
        events = os.path.join(workdir, "events.jsonl")
        rc = run(workdir, events)
        check(rc == 1, f"robot exit code {rc}, want 1 (one failed test)", problems)

        with open(events, encoding="utf-8") as f:
            lines = [json.loads(line) for line in f]
        kinds = [e["event"] for e in lines]
        want = ["suite.start"] + ["test.start", "test.end"] * 3 + ["suite.end"]
        check(kinds[: len(want)] == want, f"events {kinds}, want {want} then files and close", problems)
        check(kinds[-1] == "close", f"last event {kinds[-1]}, want close", problems)
        check([e["seq"] for e in lines] == list(range(1, len(lines) + 1)), "seq is not 1..n", problems)
        check(all(e["v"] == 1 and e["at"].endswith("Z") for e in lines), "v or at is wrong", problems)

        start = lines[0]
        check(start["tests"] == 3, f"suite.start tests {start.get('tests')}, want 3", problems)
        ends = {e["name"]: e for e in lines if e["event"] == "test.end"}
        check(ends["Passes"]["status"] == "PASS" and ends["Passes"]["tags"] == ["smoke"], "Passes end is wrong", problems)
        check(ends["Fails"]["status"] == "FAIL" and ends["Fails"]["message"] == "the failure message", "Fails end is wrong", problems)
        check(ends["Skips"]["status"] == "SKIP" and ends["Skips"]["message"] == "not here", "Skips end is wrong", problems)
        check(all(isinstance(e["elapsed_ms"], int) for e in ends.values()), "elapsed_ms is not an integer", problems)

        end = next(e for e in lines if e["event"] == "suite.end")
        check(
            (end["status"], end["passed"], end["failed"], end["skipped"]) == ("FAIL", 1, 1, 1),
            f"suite.end {end}, want FAIL 1/1/1",
            problems,
        )
        files = {e["kind"]: e["path"] for e in lines if e["event"] == "file"}
        for kind in ("output", "log", "report"):
            check(kind in files and os.path.isfile(files[kind]), f"no {kind} file event with an existing path", problems)

    with tempfile.TemporaryDirectory(prefix="run_events_off_") as workdir:
        run(workdir, None)
        check(not any(n.endswith(".jsonl") for n in os.listdir(workdir)), "a run without the variable wrote events", problems)

    if problems:
        for p in problems:
            print(f"FAIL: {p}")
        return 1
    print(f"RunEvents: {len(lines)} events checked")
    return 0


if __name__ == "__main__":
    sys.exit(main())
