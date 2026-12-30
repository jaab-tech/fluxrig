#!/bin/bash
# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

set -e
# Support common binary paths (Mac/Homebrew, Linux/usr/local)
export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"
unset MallocStackLogging
export MallocNanoZone=0

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
VENV_DIR="${BASE_DIR}/.venv"
RESULTS_DIR="${BASE_DIR}/results"

# 1. Setup Venv
if [ ! -d "$VENV_DIR" ]; then
    echo "[ROBOT] Creating venv..."
    python3 -m venv "$VENV_DIR"
    "$VENV_DIR/bin/python3" -m pip install --upgrade pip
fi

# 2. Sync Dependencies (Always ensure we have what's in requirements.txt)
echo "[ROBOT] Syncing dependencies..."
# Always through the venv's interpreter, never its pip or robot scripts: those
# carry the venv's absolute path in their first line, and stop working when the
# repository moves. The interpreter finds its venv from where it sits.
"$VENV_DIR/bin/python3" -m pip install -q -r "${BASE_DIR}/requirements.txt"

# Run Robot Framework
# We use a temp directory for global results to avoid polluting the source tree
TSTAMP=$(date +%Y%m%d_%H%M%S)
TEST_ROOT="/tmp/fluxrig/robot_run_${TSTAMP}"
WORK_DIR="${TEST_ROOT}/work"
RESULTS_DIR="${TEST_ROOT}/results"

mkdir -p "$WORK_DIR" "$RESULTS_DIR"
# The process that owns this run root, so pruning below never removes a root
# whose run is still going (several runs can share this machine).
echo "$$" > "${TEST_ROOT}/.owner"
# The checkout that made this run root: pruning only removes its own.
echo "$BASE_DIR" > "${TEST_ROOT}/.checkout"
# Every suite creates its workspace under this root (lib/keywords/process.py,
# Setup Workspace): <work>/<suite directory name>, with a suffix when several
# .robot files share a directory.
export FLUXRIG_ROBOT_WORK_ROOT="$WORK_DIR"

# Every run root is kept by default: the host can be shared, and a run's logs
# can be somebody's evidence. FLUXRIG_ROBOT_KEEP_RUNS=N keeps the newest N of
# this checkout (this run included) and removes the older ones of this checkout
# only. A root whose owner is still alive is kept whatever its age: removing it
# would delete a run that is still writing its logs.
KEEP_RUNS="${FLUXRIG_ROBOT_KEEP_RUNS:-0}"
if [ "$KEEP_RUNS" -gt 0 ] 2>/dev/null; then
    ls -1d /tmp/fluxrig/robot_run_* 2>/dev/null | sort -r | while read -r run; do
        if [ "$(cat "$run/.checkout" 2>/dev/null || true)" = "$BASE_DIR" ]; then
            echo "$run"
        fi
    done | tail -n +"$((KEEP_RUNS + 1))" | while read -r old; do
        [ "$old" = "$TEST_ROOT" ] && continue
        # `|| true`: an older root has no owner file, and under `set -e` a failed
        # read would end this script.
        owner=$(cat "$old/.owner" 2>/dev/null || true)
        if [ -n "$owner" ] && kill -0 "$owner" 2>/dev/null; then
            continue
        fi
        rm -rf "$old"
    done
fi

# Determine Suite Directory for Symlinks
TARGET="$1"
if [ -z "$TARGET" ]; then
    TARGET="suites"
fi

if [ -f "$TARGET" ]; then
    SUITE_DIR=$(dirname "$TARGET")
elif [ -d "$TARGET" ]; then
    SUITE_DIR="$TARGET"
else
    SUITE_DIR="suites"
fi

# A suite directory given as an absolute path (a suite kept in another repository)
# links its results next to itself. A relative one resolves against BASE_DIR.
case "$SUITE_DIR" in
    /*) LINK_BASE="$SUITE_DIR" ;;
    *)  LINK_BASE="${BASE_DIR}/${SUITE_DIR}" ;;
esac
mkdir -p "$LINK_BASE"

# Update Symlinks
rm -rf "${LINK_BASE}/results" "${LINK_BASE}/work"
ln -s "$RESULTS_DIR" "${LINK_BASE}/results"
ln -s "$WORK_DIR" "${LINK_BASE}/work"

echo "Running Robot Framework..."
echo "Run Root:    $TEST_ROOT"
echo "Results Dir: $RESULTS_DIR"
echo "Work Root:   $WORK_DIR (one directory per suite; each suite prints its own)"
echo "Symlink:     ${LINK_BASE}/results -> $RESULTS_DIR"

TARGETS="$@"
if [ -z "$TARGETS" ]; then
    TARGETS="${BASE_DIR}/suites"
fi

# A suite runs against the compiled binaries in bin/, and run.sh does not build
# them. Running it directly (rather than through `make test-robot-*`, which builds
# first) can test a missing binary, or worse a STALE one: edit a .go file, run the
# suite, and it silently exercises the old code, so a real failure reads as a pass.
# Refuse instead. The staleness rule mirrors the Makefile's bin/<x> prerequisites
# exactly (cmd/<x> + pkg, minus the generated OpenAPI docs); keep them in step, or
# a rebuild and this check will disagree and deadlock.
# Set FLUXRIG_ROBOT_SKIP_BIN_CHECK=true to run against bin/ as-is.
PROJECT_ROOT="$(cd "${BASE_DIR}/../.." && pwd)"
# FLUXRIG_BIN_DIR points the suites at binaries built elsewhere (see lib/binpaths.py).
# The caller owns that build, so only their presence is checked: staleness is measured
# against this repository's sources, which say nothing about a build made from others.
BIN_DIR="${FLUXRIG_BIN_DIR:-${PROJECT_ROOT}/bin}"
if [ "${FLUXRIG_ROBOT_SKIP_BIN_CHECK}" != "true" ]; then
    STALE=""
    for b in fluxrig fluxrig-mixer iso8583-tool; do
        bin="${BIN_DIR}/${b}"
        if [ ! -x "$bin" ]; then
            STALE="${STALE}
  ${bin} is missing"
        elif [ -z "${FLUXRIG_BIN_DIR}" ] && [ -n "$(find "${PROJECT_ROOT}/cmd/${b}" "${PROJECT_ROOT}/pkg" -name '*.go' -not -path '*/mixer/api/docs/*' -newer "$bin" -print -quit 2>/dev/null)" ]; then
            STALE="${STALE}
  bin/${b} is older than a .go source"
        fi
    done
    if [ -n "$STALE" ]; then
        printf '[ROBOT] Refusing to run against stale or missing binaries:%s\n' "$STALE" >&2
        if [ -n "${FLUXRIG_BIN_DIR}" ]; then
            printf '[ROBOT] FLUXRIG_BIN_DIR=%s is built by whoever set it.\n' "$FLUXRIG_BIN_DIR" >&2
        else
            printf '[ROBOT] Build them first:  make build-bin\n' >&2
        fi
        printf '[ROBOT] Or bypass on purpose:  FLUXRIG_ROBOT_SKIP_BIN_CHECK=true %s %s\n' "$0" "$*" >&2
        exit 1
    fi
fi

# Verify VENV
echo "[ROBOT] Using Python Environment: $VENV_DIR"
"$VENV_DIR/bin/python3" --version
"$VENV_DIR/bin/python3" -c "import sys; print(f'Python Executable: {sys.executable}')"

EXTRA_ARGS=""
if [ "${FLUXRIG_ROBOT_EXIT_ON_FAILURE}" = "true" ]; then
    echo "[ROBOT] Fast-Fail enabled (--exitonfailure)"
    EXTRA_ARGS="--exitonfailure"
fi

# FLUXRIG_ROBOT_EVENTS names a file that gets one JSON line per suite and test
# start and end (lib/RunEvents.py). The Robot runner follows that file.
if [ -n "${FLUXRIG_ROBOT_EVENTS}" ]; then
    echo "[ROBOT] Run events to ${FLUXRIG_ROBOT_EVENTS}"
    EXTRA_ARGS="$EXTRA_ARGS --listener RunEvents"
fi

"$VENV_DIR/bin/python3" -m robot \
    --outputdir "$RESULTS_DIR" \
    --pythonpath "${BASE_DIR}/lib" \
    --pythonpath "${BASE_DIR}/lib/keywords" \
    $EXTRA_ARGS \
    "${@:-$TARGETS}"

# Print summary
echo "------------------------------------------------------------------------------"
echo "Report: $RESULTS_DIR/report.html"
echo "Log:    $RESULTS_DIR/log.html"
echo "------------------------------------------------------------------------------"
