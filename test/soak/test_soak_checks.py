#!/usr/bin/env python3
# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the per-message, tap store, memory and stdout checks of soak.py."""

import contextlib
import importlib.util
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location("soak", Path(__file__).resolve().parent / "soak.py")
soak = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(soak)


def sql_str(value):
    return "'" + str(value).replace("'", "''") + "'"


def write_parquet(rows, columns, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    values = ", ".join("(" + ", ".join(sql_str(v) for v in row) + ")" for row in rows)
    query = f"COPY (SELECT * FROM (VALUES {values}) AS t({', '.join(columns)})) TO {sql_str(path)} (FORMAT parquet)"
    subprocess.run(["duckdb", "-no-agent", "-c", query], check=True, capture_output=True, text=True)


class CheckTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="soak-checks-test-")
        self.addCleanup(self.tmp.cleanup)
        self.dir = Path(self.tmp.name)
        self.messages = 20

    def run_check(self, fn, *args):
        report = soak.Report()
        with contextlib.redirect_stdout(io.StringIO()):
            fn(report, *args)
        return report

    def write_spans(self, per_gear):
        rows = []
        for gear, fids in per_gear.items():
            for i, fid in enumerate(fids):
                rows.append((f"gear_process {gear}", f"{gear}-span-{i}", json.dumps({"flux_id": fid})))
        write_parquet(rows, ("name", "span_id", "attributes"), self.dir / "spans" / "2026" / "01" / "01" / "00" / "spans_1000.parquet")

    def test_flux_ids_healthy(self):
        fids = [f"m{i}" for i in range(self.messages)]
        self.write_spans({g: list(fids) for g in soak.GEARS})
        report = self.run_check(soak.check_flux_ids, self.dir, self.messages, 0)
        self.assertEqual(report.failed, 0, report.checks)

    def test_flux_ids_drop_and_duplicate_cancel_in_net_counts(self):
        fids = [f"m{i}" for i in range(self.messages)]
        broken = list(fids)
        broken.remove("m7")
        broken.append("m8")  # m8 processed twice, m7 never processed: net count still 20
        self.write_spans({g: (list(fids) if g != "encode-request" else broken) for g in soak.GEARS})
        report = self.run_check(soak.check_flux_ids, self.dir, self.messages, 0)
        self.assertEqual(report.failed, 1, report.checks)

    def test_flux_ids_different_flux_ids_per_gear_still_checked(self):
        # FluxIDs change between gears: disjoint sets across gears are valid.
        fids = {g: [f"{g}-m{i}" for i in range(self.messages)] for g in soak.GEARS}
        self.write_spans(fids)
        report = self.run_check(soak.check_flux_ids, self.dir, self.messages, 0)
        self.assertEqual(report.failed, 0, report.checks)

    def test_flux_ids_no_files_fails_without_error(self):
        report = self.run_check(soak.check_flux_ids, self.dir, self.messages, 0)
        self.assertEqual(report.failed, 1, report.checks)

    def write_taps(self, rows_by_tap):
        for tap, ids in rows_by_tap.items():
            rows = [(tap[0], tap[1], tap[2], mid) for mid in ids]
            write_parquet(rows, ("rack", "gear", "port", "msg_id"),
                          self.dir / "taps" / tap[0] / tap[1] / tap[2] / "2026" / "01" / "01" / "00" / "t.parquet")

    def test_taps_healthy(self):
        self.write_taps({t: [f"msg-{i}" for i in range(self.messages)] for t in soak.TAPS})
        report = self.run_check(soak.check_taps, self.dir, self.messages)
        self.assertEqual(report.failed, 0, report.checks)

    def test_taps_loss_fails(self):
        data = {t: [f"msg-{i}" for i in range(self.messages)] for t in soak.TAPS}
        del data[soak.TAPS[1]][-1:]
        self.write_taps(data)
        report = self.run_check(soak.check_taps, self.dir, self.messages)
        self.assertEqual(report.failed, 1, report.checks)

    def test_taps_duplicate_msg_id_fails(self):
        data = {t: [f"msg-{i}" for i in range(self.messages)] for t in soak.TAPS}
        data[soak.TAPS[0]] = data[soak.TAPS[0]] + [data[soak.TAPS[0]][0]]
        self.write_taps(data)
        report = self.run_check(soak.check_taps, self.dir, self.messages)
        self.assertEqual(report.failed, 1, report.checks)

    def test_taps_no_files_fails_without_error(self):
        report = self.run_check(soak.check_taps, self.dir, self.messages)
        self.assertEqual(report.failed, 1, report.checks)

    def test_span_counts_and_span_id_duplicates(self):
        base_rows = []
        for g in soak.GEARS:
            for i in range(self.messages):
                base_rows.append((f"gear_process {g}", f"s-{g}-{i}", "{}"))
        spans_dir = self.dir / "spans"
        write_parquet(base_rows, ("name", "span_id", "attributes"), spans_dir / "ok.parquet")
        ok_report = self.run_check(soak.check_spans, self.dir, self.messages)
        self.assertEqual(ok_report.failed, 0, ok_report.checks)

        (spans_dir / "ok.parquet").unlink()
        dup_rows = base_rows + [base_rows[0]]  # the same span_id stored again
        write_parquet(dup_rows, ("name", "span_id", "attributes"), spans_dir / "dup.parquet")
        dup_report = self.run_check(soak.check_spans, self.dir, self.messages)
        self.assertEqual(dup_report.failed, 1, dup_report.checks)  # spans stored twice; distinct span_id count is unchanged
        self.assertEqual(dup_report.checks[0]["check"], "spans stored for each gear")
        self.assertEqual(dup_report.checks[1]["check"], "spans stored twice")

        (spans_dir / "dup.parquet").unlink()
        fewer = [r for r in base_rows if not (r[0] == "gear_process responder" and r[1] == "s-responder-0")]
        write_parquet(fewer, ("name", "span_id", "attributes"), spans_dir / "fewer.parquet")
        few_report = self.run_check(soak.check_spans, self.dir, self.messages)
        self.assertEqual(few_report.failed, 1, few_report.checks)
        self.assertEqual(few_report.checks[0]["check"], "spans stored for each gear")

        self.assertEqual(self.run_check(soak.check_spans, self.dir / "empty", self.messages).failed, 2)

    def memory(self, mib, since=0):
        """The check of one process whose memory at second t is mib(t), over 1800 s."""
        samples = [(t, 0, mib(t)) for t in range(0, 1801, 5)]
        return self.run_check(soak.check_memory, {"p": (samples, since)}, 1800).failed

    def test_memory_level_and_single_step_pass(self):
        self.assertEqual(self.memory(lambda t: 520), 0)
        self.assertEqual(self.memory(lambda t: 50 if t < 1200 else 67), 0)
        # What a process does before its load begins does not count.
        self.assertEqual(self.memory(lambda t: 100 if t < 460 else 540, since=460), 0)

    def test_memory_growth_fails(self):
        # 1 KiB kept for each message, at 100 messages a second.
        self.assertEqual(self.memory(lambda t: 50 + t * 100 / 1024), 1)
        # A large process that grows by a fifth between the two windows.
        self.assertEqual(self.memory(lambda t: 400 + t / 6), 1)

    def test_stdout_panics(self):
        dirs = {"mixer": self.dir / "mixer", "rack": self.dir / "rack"}
        for d in dirs.values():
            d.mkdir(parents=True)
            (d / "stdout.log").write_text("normal line\n2026-01-01 | ERROR | gear process panic recovered\nprefix panic: not a crash\n")
        self.assertEqual(self.run_check(soak.check_stdout_panics, dirs).failed, 0)

        (dirs["mixer"] / "stdout.log").write_text("normal\npanic: boom\ngoroutine 1 [running]:\n")
        self.assertEqual(self.run_check(soak.check_stdout_panics, dirs).failed, 1)

        (dirs["mixer"] / "stdout.log").write_text("fatal error: concurrent map writes\n")
        self.assertEqual(self.run_check(soak.check_stdout_panics, dirs).failed, 1)


if __name__ == "__main__":
    unittest.main()
