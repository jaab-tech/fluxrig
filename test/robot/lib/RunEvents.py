# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
"""Progress of a Robot run, one JSON line per event.

run.sh attaches this listener when FLUXRIG_ROBOT_EVENTS names a file. The
listener appends one line to that file for each suite and test start and end,
for each result file Robot writes, and once when the run closes. A process
that follows the file (the Robot runner of fluxrig-ent) publishes the lines.
The listener has no bus connection and no credentials.

Each line is a JSON object with:

- ``v``: the version of this format, 1.
- ``seq``: the number of the line in the run, from 1.
- ``at``: the UTC time of the event, RFC 3339 with milliseconds.
- ``event``: ``suite.start``, ``suite.end``, ``test.start``, ``test.end``,
  ``file`` or ``close``.

Suite events carry ``suite`` (the long name), ``source`` and, at the start,
``tests`` (the number of tests under it). Test events carry ``suite``,
``test`` (the long name), ``name`` and ``tags``. End events carry ``status``
(PASS, FAIL, SKIP or NOT RUN), ``message`` and ``elapsed_ms``. A suite end
also carries ``passed``, ``failed`` and ``skipped``. A ``file`` event carries
``kind`` (output, log, report, xunit or debug) and ``path``.

A write that fails is reported on stderr once and does not fail the run.
"""

import json
import os
import sys
from datetime import datetime, timezone

ENV_PATH = "FLUXRIG_ROBOT_EVENTS"
FORMAT_VERSION = 1


def _elapsed_ms(result):
    # Robot 7 has elapsed_time (a timedelta). Earlier versions have
    # elapsedtime in milliseconds.
    elapsed = getattr(result, "elapsed_time", None)
    if elapsed is not None:
        return int(elapsed.total_seconds() * 1000)
    return int(getattr(result, "elapsedtime", 0) or 0)


def _name(item):
    # Robot 7 names it full_name. Earlier versions name it longname.
    return getattr(item, "full_name", None) or item.longname


def _source(item):
    source = getattr(item, "source", None)
    return str(source) if source else ""


class RunEvents:
    ROBOT_LISTENER_API_VERSION = 3

    def __init__(self, path=None):
        self._path = path or os.environ.get(ENV_PATH, "")
        self._seq = 0
        self._file = None
        self._failed = False
        if self._path:
            try:
                self._file = open(self._path, "a", encoding="utf-8", buffering=1)
            except OSError as err:
                self._report(err)

    def _report(self, err):
        if not self._failed:
            self._failed = True
            print(f"[RunEvents] cannot write {self._path}: {err}", file=sys.stderr)

    def _emit(self, event, **fields):
        if self._file is None:
            return
        self._seq += 1
        line = {
            "v": FORMAT_VERSION,
            "seq": self._seq,
            "at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "event": event,
        }
        line.update(fields)
        try:
            self._file.write(json.dumps(line, ensure_ascii=False) + "\n")
        except OSError as err:
            self._report(err)

    def start_suite(self, data, result):
        self._emit("suite.start", suite=_name(result), source=_source(data), tests=data.test_count)

    def end_suite(self, data, result):
        stats = result.statistics
        self._emit(
            "suite.end",
            suite=_name(result),
            source=_source(data),
            status=result.status,
            message=result.message,
            elapsed_ms=_elapsed_ms(result),
            passed=stats.passed,
            failed=stats.failed,
            skipped=stats.skipped,
        )

    def start_test(self, data, result):
        self._emit("test.start", suite=_name(result.parent), test=_name(result), name=result.name, tags=list(result.tags))

    def end_test(self, data, result):
        self._emit(
            "test.end",
            suite=_name(result.parent),
            test=_name(result),
            name=result.name,
            tags=list(result.tags),
            status=result.status,
            message=result.message,
            elapsed_ms=_elapsed_ms(result),
        )

    def output_file(self, path):
        self._emit("file", kind="output", path=str(path))

    def log_file(self, path):
        self._emit("file", kind="log", path=str(path))

    def report_file(self, path):
        self._emit("file", kind="report", path=str(path))

    def xunit_file(self, path):
        self._emit("file", kind="xunit", path=str(path))

    def debug_file(self, path):
        self._emit("file", kind="debug", path=str(path))

    def close(self):
        self._emit("close")
        if self._file is not None:
            try:
                self._file.close()
            except OSError as err:
                self._report(err)
            self._file = None
