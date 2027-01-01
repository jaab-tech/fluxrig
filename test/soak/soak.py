#!/usr/bin/env python3
# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
"""
The soak test: a Mixer and two Racks under a steady load, with searches of the
stored tap records and a restart of the Mixer after a quarter of it, and a check
of what the run left behind.

The functional suites run for seconds with a handful of messages. A Mixer that
writes its telemetry one row at a time, loses a metric while it restarts, or
keeps a little more memory every minute passes all of them. This test looks for
exactly that:

  counts      the source sends an exact number of messages. Each gear's metric,
              each gear's spans and each tap must hold that number: nothing
              lost, nothing twice, also across the restart. Only a tap may miss
              the few records that were on their way when the Mixer stopped.
  lag         a span reaches the store within the intervals the design gives it.
              A Mixer that cannot keep up falls behind without an error.
  CPU         of the Mixer against that of the two Racks in the same minutes.
              The Racks do the work and the Mixer records it, on one host, so
              the ratio does not depend on how fast the host is.
  memory      of each process at the end of the load against its middle.
  searches    of the stored tap records, one every few seconds as an open
              console makes them: each gets its page.
  disk        each stream of the bus stays within its size limit, which the run
              is long enough to reach.
  consumers   no consumer of the bus is replaced while the Mixer is up.
  log         no error line.

Run it with `make test-soak`. SOAK_SECONDS and SOAK_RATE set the length and the
messages per second. The working directory, with the logs, the telemetry and
report.json, stays after the run.
"""

import json
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
# The binaries under test: another build, a released one for example, is
# measured by the same test.
BIN = Path(os.environ.get("SOAK_BIN", ROOT / "bin")).resolve()

SECONDS = int(os.environ.get("SOAK_SECONDS", "1800"))
RATE = int(os.environ.get("SOAK_RATE", "100"))
OUTAGE = int(os.environ.get("SOAK_OUTAGE", "10"))
RACKS = ("rack-switch", "rack-issuer")

# Each of these gears handles every message once.
GEARS = ("encode-request", "decode-request", "responder", "encode-reply", "decode-reply", "reply-sink")
GEAR_SPAN_NAMES = ", ".join(f"'gear_process {g}'" for g in GEARS)

# The three ports with keep in scenario.yaml. In each, a tap's msg_id is the
# flux_id of the message that passed through its gear.
TAPS = (
    ("rack-switch", "encode-request", "out"),
    ("rack-issuer", "decode-request", "in"),
    ("rack-switch", "decode-reply", "in"),
)
PANIC_LINE = re.compile(r"^(?:panic: |fatal error: |runtime: )")

# A Rack sends its spans every 5 s at the latest and the Mixer writes what it
# received every 5 s, so a span is stored within 10 s. The rest is margin for a
# busy host.
LAG_LIMIT = 20.0

# The searches of the stored records: the newest, a later page, a filter with the
# oldest first, and the counts of the chart.
SEARCHES = (
    "/taps/records?limit=100",
    "/taps/records?limit=1000&offset=5000",
    "/taps/records?message=0210&order=oldest&limit=100",
    "/taps/records/histogram",
)

# The limits of CPU and memory are ratios. The measured values behind them are
# in README.md. A process may also grow by MEMORY_STEP MiB, whatever its size: a
# Rack uses 50 MiB and takes single steps of up to 16 MiB that it does not repeat.
# In a default run that step is less than 400 bytes for each message between the
# two windows, so a process that keeps its messages still fails.
CPU_RATIO_LIMIT = float(os.environ.get("SOAK_CPU_RATIO", "0.8"))
MEMORY_GROWTH_LIMIT = float(os.environ.get("SOAK_MEMORY_GROWTH", "1.1"))
MEMORY_STEP = 24

# The size limit of each bus stream, low enough for the run to reach it. A
# stream lives in blocks and loses its oldest one at a time, so its directory
# can be somewhat larger than the limit.
STREAM_LIMIT = 64 << 20

MIXER_TOML = """
[logging]
level = "info"
filename = "logs/mixer.log"

[api]
port = {api}

[snake]
port = {bus}
url = "nats://127.0.0.1:{bus}"
stream_max_bytes = {stream}

[tap.store]
max_bytes = {stream}
max_rows = {rows}

[store]
dir = "./data"
database_file = "flux.duckdb"
cluster_key_file = "cluster.key"

[enrollment]
auto_adopt = true
"""

RACK_TOML = """
[logging]
level = "info"
filename = "logs/rack.log"

[store]
dir = "./data"
state_file = "state.flux"

[rack]
name = "{name}"

[rack.bus]
url = "nats://127.0.0.1:{bus}"

[rack.tap]
max_rate = {tap_rate}
"""


def free_ports(n):
    """Ports nobody listens on: the host can be shared with other runs."""
    held = [socket.create_server(("", 0)) for _ in range(n)]
    ports = [s.getsockname()[1] for s in held]
    for s in held:
        s.close()
    return ports


API_PORT, BUS_PORT, TCP_PORT = free_ports(3)
API = f"http://127.0.0.1:{API_PORT}/api/v1"


class Failure(Exception):
    """The run cannot go on: there is nothing to measure."""


def say(text):
    print(time.strftime("%H:%M:%S"), text, flush=True)


class Process:
    """One fluxrig process, and its samples of CPU and memory."""

    def __init__(self, name, binary, args, cwd):
        self.name, self.argv, self.cwd = name, [str(BIN / binary), *args], cwd
        self.proc, self.samples, self.cpu_before = None, [], 0.0

    def start(self):
        with open(self.cwd / "stdout.log", "ab") as out:
            env = {**os.environ, "FLUXRIG_API_AUTH_DISABLED_DANGEROUSLY": "true"}
            self.proc = subprocess.Popen(self.argv, cwd=self.cwd, env=env, stdout=out, stderr=subprocess.STDOUT)

    def alive(self):
        if self.proc.poll() is not None:
            raise Failure(f"{self.name} ended with code {self.proc.returncode}: see {self.cwd}/stdout.log")

    def stop(self, timeout=30):
        if self.proc is None or self.proc.poll() is not None:
            return
        self.cpu_before += self._cpu()
        self.proc.send_signal(signal.SIGTERM)
        try:
            self.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait()
            raise Failure(f"{self.name} did not stop within {timeout} s")

    def _cpu(self):
        stat = Path(f"/proc/{self.proc.pid}/stat").read_text()
        fields = stat.rsplit(")", 1)[1].split()
        return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")

    def sample(self, at):
        self.alive()
        rss = int(re.search(r"VmRSS:\s+(\d+)", Path(f"/proc/{self.proc.pid}/status").read_text())[1]) / 1024
        self.samples.append((at, self.cpu_before + self._cpu(), rss))


def call(method, path, body=None, ctype="application/x-yaml"):
    req = urllib.request.Request(API + path, data=body, method=method, headers={"Content-Type": ctype})
    with urllib.request.urlopen(req, timeout=10) as res:
        return res.read()


def search(path):
    """Runs one search. Returns its path, how long it took, and its error."""
    start = time.monotonic()
    try:
        call("GET", path)
        err = ""
    except (OSError, urllib.error.URLError) as e:
        err = str(e)
    return path, time.monotonic() - start, err


def wait_for(what, process, check, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        process.alive()
        try:
            if check():
                return
        except (OSError, urllib.error.URLError, ValueError):
            pass
        time.sleep(0.5)
    raise Failure(f"{what}: not within {seconds} s")


def racks_active():
    listed = json.loads(call("GET", "/racks?status=active"))
    return all(f'"{name}"' in json.dumps(listed) for name in RACKS)


def query(sql):
    res = subprocess.run(["duckdb", "-no-agent", "-json", "-c", sql], capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise Failure(f"duckdb: {res.stderr.strip()}")
    return json.loads(res.stdout or "[]")


def files_size(path):
    total = 0
    for f in path.rglob("*"):
        try:
            total += f.stat().st_size if f.is_file() else 0
        except FileNotFoundError:
            pass  # a file the Mixer has just compacted or removed
    return total


class Report:
    def __init__(self):
        self.checks, self.failed = [], 0

    def check(self, name, ok, text):
        self.checks.append({"check": name, "ok": bool(ok), "result": text})
        self.failed += not ok
        print(f"  {'ok  ' if ok else 'FAIL'} {name}: {text}", flush=True)


def window(samples, start, end):
    return [s for s in samples if start <= s[0] <= end]


def log_lines(path):
    """The lines of a log as (epoch seconds, level, text)."""
    for line in path.read_text(errors="replace").splitlines():
        parts = [p.strip() for p in line.split("|", 2)]
        if len(parts) != 3:
            continue
        try:
            at = datetime.fromisoformat(parts[0]).timestamp()
        except ValueError:
            continue
        yield at, parts[1], parts[2]


def run(work):
    if not Path("/proc/self/stat").exists():
        raise Failure("the soak test reads CPU and memory from /proc: run it on Linux")
    if shutil.which("duckdb") is None:
        raise Failure("the soak test reads the stored telemetry with the duckdb CLI: install it")

    dirs = {name: work / name for name in ("mixer", *RACKS)}
    for d in dirs.values():
        (d / "data").mkdir(parents=True)
    (dirs["mixer"] / "mixer.toml").write_text(MIXER_TOML.format(api=API_PORT, bus=BUS_PORT, stream=STREAM_LIMIT,
                                                                  # The tap check counts every record: none may go
                                                                  # for the row cap of a Rack, which has two taps.
                                                                  rows=max(1_000_000, 3 * SECONDS * RATE)))
    for name in RACKS:
        (dirs[name] / "rack.toml").write_text(RACK_TOML.format(name=name, bus=BUS_PORT, tap_rate=max(200, 2 * RATE)))
    subprocess.run([BIN / "fluxrig", "keys", "gen-cluster", "-o", dirs["mixer"] / "data/cluster.key"],
                   check=True, stdout=subprocess.DEVNULL)

    mixer = Process("mixer", "fluxrig-mixer", ["-c", "mixer.toml"], dirs["mixer"])
    racks = [Process(name, "fluxrig", ["rack", "-c", "rack.toml"], dirs[name]) for name in RACKS]
    everyone = [mixer, *racks]
    messages = SECONDS * RATE
    marks = {}
    try:
        mixer.start()
        wait_for("the API of the Mixer", mixer, lambda: call("GET", "/racks") is not None, 30)
        for r in racks:
            r.start()
        wait_for("the two Racks active", mixer, racks_active, 30)

        scenario = (HERE / "scenario.yaml").read_text()
        for key, value in {"COUNT": messages, "INTERVAL": f"{1e6 / RATE:.0f}us", "PORT": TCP_PORT,
                           "SPEC": ROOT / "test/robot/suites/payment_switch/specs/auth.yaml"}.items():
            scenario = scenario.replace(f"@{key}@", str(value))
        (work / "scenario.yaml").write_text(scenario)
        call("POST", "/scenario/import?activate=true", scenario.encode())

        say(f"{messages} messages at {RATE}/s for {SECONDS} s, the Mixer restarts after {SECONDS // 4} s: {work}")
        begin = time.time()
        marks["begin"] = begin
        restarted = False
        searches = []
        while (now := time.time()) < begin + SECONDS:
            if not restarted and now >= begin + SECONDS / 4:
                restarted = True
                marks["down"] = now
                say(f"the Mixer stops for {OUTAGE} s")
                mixer.stop()
                time.sleep(OUTAGE)
                mixer.start()
                wait_for("the API of the Mixer after the restart", mixer, lambda: call("GET", "/racks") is not None, 60)
                marks["up"] = time.time()
                say("the Mixer is back")
            for p in everyone:
                p.sample(time.time())
            searches.append(search(SEARCHES[len(searches) % len(SEARCHES)]))
            time.sleep(min(5, max(1, SECONDS / 100)))
        marks["end"] = time.time()
        # The source paces itself, so its last message is a little later than
        # the clock here. Then the last metrics and spans take their intervals.
        time.sleep(LAG_LIMIT + SECONDS * 0.02)
        for p in everyone:
            p.sample(time.time())
    finally:
        for p in [*racks, mixer]:
            p.stop()
    return messages, marks, everyone, dirs, searches


def parquet_files(directory):
    return list(directory.rglob("*.parquet")) if directory.is_dir() else []


def check_memory(report, processes, end):
    """Each process (its samples, and when its load began) ends near its middle."""
    memory = {}
    for name, (samples, since) in processes.items():
        length = end - since
        middle = statistics.median(s[2] for s in window(samples, since + length * 0.4, since + length * 0.6))
        last = statistics.median(s[2] for s in window(samples, since + length * 0.8, end))
        memory[name] = (middle, last)
    report.check("memory at the end against the middle",
                 all(e <= max(m * MEMORY_GROWTH_LIMIT, m + MEMORY_STEP) for m, e in memory.values()),
                 ", ".join(f"{n} {m:.0f} -> {e:.0f} MiB" for n, (m, e) in memory.items()) +
                 f", limit x{MEMORY_GROWTH_LIMIT} or {MEMORY_STEP} MiB more")
    return memory


def check_flux_ids(report, telemetry, messages, unsent):
    spans_dir = telemetry / "spans"
    if not parquet_files(spans_dir):
        report.check("messages per flux_id in each gear", False,
                     f"no span files stored, expected {messages} per gear")
        return

    spans = f"read_parquet('{spans_dir}/**/*.parquet')"
    rows = query(
        f"select name, count(*) n, count(distinct json_extract_string(attributes, '$.flux_id')) ids "
        f"from {spans} where name in ({GEAR_SPAN_NAMES}) group by 1")
    by_gear = {r["name"]: (int(r["n"]), int(r["ids"])) for r in rows}
    wrong = {}
    for g in GEARS:
        n, ids = by_gear.get(f"gear_process {g}", (0, 0))
        if n != messages or ids != messages:
            wrong[g] = f"{n} rows, {ids} flux_ids"

    # FluxID changes from gear to gear, so each gear is checked on its own.
    # A message processed twice and another dropped still give messages rows,
    # but fewer distinct flux_ids; a duplicate span adds rows without ids.
    ok = not wrong
    text = (f"{messages} distinct flux_ids once per gear, {unsent} reported as not sent" if ok
            else f"wrong={wrong}, expected {messages} rows and distinct flux_ids per gear, {unsent} reported as not sent")
    report.check("messages per flux_id in each gear", ok, text)


def check_spans(report, telemetry, messages):
    spans_dir = telemetry / "spans"
    if not parquet_files(spans_dir):
        report.check("spans stored for each gear", False, f"no span files stored, expected {messages} per gear")
        report.check("spans stored twice", False, "no span files stored")
        return
    spans = f"read_parquet('{spans_dir}/**/*.parquet')"
    stored = {r["entity_name"]: r for r in query(
        f"select name entity_name, count(distinct span_id) n, count(*) - count(distinct span_id) twice "
        f"from {spans} where name like 'gear_process %' group by 1")}
    wrong = {}
    for g in GEARS:
        n = int(stored.get(f"gear_process {g}", {}).get("n", 0))
        if n != messages:
            wrong[g] = n
    report.check("spans stored for each gear", not wrong, str(wrong or messages))
    twice = sum(int(r["twice"]) for r in stored.values())
    report.check("spans stored twice", twice == 0, str(twice))


def check_taps(report, data_dir, messages):
    taps_dir = data_dir / "taps"
    by_tap = {}
    if parquet_files(taps_dir):
        rows = query(
            f"select rack, gear, port, count(*) n, count(distinct msg_id) ids "
            f"from read_parquet('{taps_dir}/**/*.parquet') group by 1, 2, 3")
        by_tap = {(r["rack"], r["gear"], r["port"]): (int(r["n"]), int(r["ids"])) for r in rows}
    wrong = {}
    for t in TAPS:
        n, ids = by_tap.get(t, (0, 0))
        if n != ids or ids != messages:
            wrong[f"{t[0]}/{t[1]}/{t[2]}"] = f"{n} rows, {ids} msg_ids"
    report.check("tap store rows for each tap", not wrong,
                 f"{min(ids for _, ids in by_tap.values())} at least, none twice" if not wrong
                 else f"{wrong}, expected {messages}, and none twice")


def check_stdout_panics(report, dirs):
    panics = []
    for name, d in sorted(dirs.items()):
        out = d / "stdout.log"
        if not out.is_file():
            continue
        for lineno, line in enumerate(out.read_text(errors="replace").splitlines(), 1):
            if PANIC_LINE.match(line):
                panics.append(f"{name}/stdout.log:{lineno}: {line.strip()[:120]}")
    report.check("panics in stdout.log", not panics,
                 f"{len(panics)}: " + "; ".join(panics[:3]) if panics else "0")


def judge(work, messages, marks, everyone, dirs, searches):
    report = Report()
    mixer, racks = everyone[0], everyone[1:]
    telemetry = dirs["mixer"] / "data/telemetry"
    spans = f"read_parquet('{telemetry}/spans/**/*.parquet', filename=true)"
    metrics = f"read_parquet('{telemetry}/metrics/**/*.parquet')"
    print(f"\n{messages} messages, {SECONDS} s, the Mixer down for {marks['up'] - marks['down']:.0f} s\n")

    unsent = 0
    counted = {}
    if parquet_files(telemetry / "metrics"):
        counted = {r["entity_name"]: int(r["n"]) for r in query(
            f"select entity_name, sum(value) n from {metrics} where name = 'flux.gear.messages_in' group by 1")}
        unsent = int(query(f"select coalesce(sum(value), 0) n from {metrics} where name = 'flux.telemetry.spans_unsent'")[0]["n"])
    wrong = {g: counted.get(g, 0) for g in GEARS if counted.get(g, 0) != messages}
    report.check("messages counted by each gear", not wrong, str(wrong or messages))
    check_spans(report, telemetry, messages)
    check_flux_ids(report, telemetry, messages, unsent)
    check_taps(report, dirs["mixer"] / "data", messages)

    lag = query(
        f"with f as (select to_timestamp(regexp_extract(filename, '_(\\d+)\\.parquet', 1)::bigint / 1e9) stored,"
        f" max(end_time at time zone 'UTC') newest from {spans} group by 1)"
        f" select epoch(stored) flushed, epoch(stored) - epoch(newest) lag from f order by 1")
    settle = marks["up"] + 2 * LAG_LIMIT
    steady = [r["lag"] for r in lag if r["flushed"] < marks["down"] or settle < r["flushed"] < marks["end"]]
    worst = max(steady, default=float("inf"))
    report.check("seconds until a span is stored", worst <= LAG_LIMIT, f"{worst:.1f} at most, limit {LAG_LIMIT:.0f}")

    # After the restart, and a tenth of the load for caches and connections.
    first = marks["up"] + SECONDS * 0.1
    used = {}
    for p in everyone:
        w = window(p.samples, first, marks["end"])
        used[p.name] = (w[-1][1] - w[0][1]) / (w[-1][0] - w[0][0])
    ratio = used["mixer"] / sum(used[r.name] for r in racks)
    report.check("CPU of the Mixer against the Racks", ratio <= CPU_RATIO_LIMIT,
                 f"{ratio:.2f}, limit {CPU_RATIO_LIMIT}; " +
                 ", ".join(f"{n} {u * 100:.0f}% of a core" for n, u in used.items()))

    # The Mixer is a new process after its restart: its memory is judged there,
    # and that of the Racks over the whole load.
    memory = check_memory(report, {p.name: (p.samples, marks["up"] if p is mixer else marks["begin"])
                                   for p in everyone}, marks["end"])

    failed = [f"{path}: {err}" for path, _, err in searches if err]
    slowest = max(searches, key=lambda s: s[1])
    report.check("searches of the stored records", not failed,
                 f"{len(searches)}, the slowest in {slowest[1]:.1f} s ({slowest[0]})" if not failed
                 else f"{len(failed)} of {len(searches)} failed: " + "; ".join(failed[:3]))

    streams = {d.name: files_size(d) for d in (dirs["mixer"] / "data/snake/jetstream").glob("*/streams/*")}
    largest = max(streams, key=streams.get)
    report.check("size of the bus streams", streams[largest] <= STREAM_LIMIT * 1.5,
                 f"{largest} is the largest with {streams[largest] / (1 << 20):.0f} MiB, limit {STREAM_LIMIT >> 20} MiB")

    replaced, errors = [], []
    for name, d in dirs.items():
        for at, level, text in log_lines(next((d / "logs").glob("*.log"))):
            outage = marks["down"] - 1 <= at <= settle
            if "replac" in text and "consumer" in text and not outage:
                replaced.append(f"{name}: {text}")
            if level == "ERROR" and not outage:
                errors.append(f"{name}: {text}")
    report.check("consumers replaced", not replaced, "; ".join(replaced[:3]) or "0")
    report.check("error lines", not errors, f"{len(errors)} " + "; ".join(errors[:3]))
    check_stdout_panics(report, dirs)

    sizes = {n: files_size(dirs["mixer"] / "data" / n) for n in sorted(os.listdir(dirs["mixer"] / "data"))}
    per_message = {n: round(s / messages) for n, s in sizes.items() if s > messages}
    print(f"\n  disk of the Mixer, bytes per message: {per_message}")

    (work / "report.json").write_text(json.dumps({
        "messages": messages, "seconds": SECONDS, "marks": marks, "checks": report.checks,
        "cpu": used, "memory_mib": memory, "disk_bytes": sizes, "searches": searches,
        "samples": {p.name: p.samples for p in everyone}}, indent=1))
    return report.failed


def main():
    # A cancelled job ends the test with a signal: the processes end with it.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    base = Path(os.environ.get("SOAK_DIR", Path(tempfile.gettempdir()) / "fluxrig"))
    base.mkdir(parents=True, exist_ok=True)
    work = Path(tempfile.mkdtemp(prefix="soak_", dir=base))
    try:
        failed = judge(work, *run(work))
    except Failure as e:
        print(f"soak test: {e}\nthe run is in {work}", file=sys.stderr)
        return 2
    print(f"\n{'passed' if not failed else f'{failed} checks failed'}; the run is in {work}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
