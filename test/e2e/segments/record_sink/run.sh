#!/bin/bash
# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0

set -u

# ==============================================================================
# Record sink segment: a Mixer that loses its trail does not write a second
# chain over the copy in its sink.
#
# What this proves, with real binaries:
#   - S3 and NATS sinks: seals reach the sink and verify passes.
#   - The trail is lost (the Mixer's data directory for S3; the two record
#     streams and the DuckDB checkpoint for NATS, whose object store lives in
#     the same JetStream directory). The Mixer starts again, takes new
#     records, and does not seal them: verify answers 409 and names the sink,
#     and every object the sink held is byte for byte what it was.
#   - S3 only, the recovery: a new record.sink_prefix starts a new chain that
#     verifies, and the old prefix still holds the old chain untouched.
#
# It does NOT prove the lease case (two Mixers): the HA suites cover it.
#
# Runs on its own ports (API 8113, snake 4312, S3 9113). Cleanup is
# PID-tracked only, never by process name.
# ==============================================================================

BASE_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "${BASE_DIR}/../../../.." && pwd)"

source "${ROOT_DIR}/test/e2e/utils/e2e_utils.sh"

setup_workspace "record_sink" "$BASE_DIR"

banner "Audit Trail Sink After A Lost Trail"

API_PORT=8113
SNAKE_PORT=4312
S3_PORT=9113
API_URL="http://127.0.0.1:${API_PORT}"
SNAKE_URL="nats://127.0.0.1:${SNAKE_PORT}"
BIN="$(bin_dir)"
TOOLS="$WORK_DIR/tools"
MIXER_PID=""
S3_PID=""

cleanup() {
    echo ""
    log_info "Shutting down..."
    for p in $MIXER_PID $S3_PID; do
        kill "$p" 2>/dev/null || true
        wait "$p" 2>/dev/null || true
    done
}
trap cleanup EXIT

require_free_ports "$API_PORT" "$SNAKE_PORT" "$S3_PORT"

if [ -z "${FLUXRIG_E2E_SKIP_BUILD:-}" ]; then
    log_info "Building..."
    (cd "$ROOT_DIR" && make build > "$WORK_DIR/build.log" 2>&1) || fail "Build failed. See $WORK_DIR/build.log"
fi
mkdir -p "$TOOLS"
(cd "$ROOT_DIR" && go build -o "$TOOLS/s3server" ./test/ha/mixers/tools/s3server \
    && go build -o "$TOOLS/sinkpeek" ./test/e2e/segments/record_sink/sinkpeek) > "$WORK_DIR/tools.log" 2>&1 \
    || fail "Tool build failed. See $WORK_DIR/tools.log"

# prepare_home HOME STORAGE_TOML PREFIX
prepare_home() {
    local h=$1
    mkdir -p "$h/data" "$h/logs"
    "$BIN/fluxrig" keys gen-cluster -o "$h/data/cluster.key" > /dev/null 2>&1 || fail "cluster key"
    "$BIN/fluxrig" record keygen --out "$h/record.key" > /dev/null 2>&1 || fail "record key"
    printf 'key\n' > "$h/s3.access"
    printf 'secret\n' > "$h/s3.secret"
    printf '%s\n' "$2" > "$h/storage.toml"
    write_config "$h" "$3"
}

# write_config HOME PREFIX
write_config() {
    cat > "$1/mixer.toml" <<EOF
[api]
  port = ${API_PORT}
[logging]
  level = "info"
  filename = "logs/mixer.log"
[snake]
  port = ${SNAKE_PORT}
  url = "${SNAKE_URL}"
[store]
  dir = "./data"
  cluster_key_file = "cluster.key"
[enrollment]
  auto_adopt = true
[registry]
  lease_enabled = true
$(cat "$1/storage.toml")
[record]
  enabled = true
  emit_control_plane = true
  signing_key_file = "record.key"
  trusted_signers_file = "record.key.pub"
  seal_interval = "1s"
  sink = "storage"
  sink_prefix = "$2"
  sink_hosts = ["127.0.0.1"]
EOF
}

start_mixer_in() {
    (cd "$1" && FLUXRIG_API_AUTH_DISABLED_DANGEROUSLY=true exec "$BIN/fluxrig-mixer" -c "$1/mixer.toml" \
        >> "$1/stdout.log" 2>&1) &
    MIXER_PID=$!
    wait_for_port "$API_PORT" 60 || { tail -20 "$1/stdout.log"; fail "The Mixer did not open its API"; }
}

stop_mixer() {
    kill "$MIXER_PID" 2>/dev/null || true
    wait "$MIXER_PID" 2>/dev/null || true
    MIXER_PID=""
}

# write_records N TAG
write_records() {
    for i in $(seq 1 "$1"); do
        printf '{"type":"test","action":"%s","n":%d}\n' "$2" "$i" > "$WORK_DIR/rec.json"
        "$BIN/fluxrig" record write --api-url "$API_URL" --subject flux.record.test.sink --file "$WORK_DIR/rec.json" \
            > "$WORK_DIR/write.out" 2>&1 || { cat "$WORK_DIR/write.out"; fail "record write $i"; }
    done
}

# verify_until pass|refused SECONDS LABEL
verify_until() {
    local end=$((SECONDS + $2)) rc
    while :; do
        "$BIN/fluxrig" record verify --api-url "$API_URL" > "$WORK_DIR/verify.out" 2>&1
        rc=$?
        if [ "$1" = pass ] && [ $rc -eq 0 ] && grep -qi 'sink' "$WORK_DIR/verify.out"; then break; fi
        if [ "$1" = refused ] && [ $rc -ne 0 ] && grep -q '409' "$WORK_DIR/verify.out" && grep -qi 'sink' "$WORK_DIR/verify.out"; then break; fi
        (( SECONDS < end )) || { cat "$WORK_DIR/verify.out"; fail "$3: verify never reached $1 (rc=$rc)"; }
        sleep 1
    done
    log_success "$3"
    sed 's/^/    /' "$WORK_DIR/verify.out"
}

# s3_objects SINK_PREFIX: the objects of one chain. The bucket holds only the
# trail, under the storage key prefix (observability.storage.s3.prefix).
s3_objects() {
    "$TOOLS/sinkpeek" s3 "127.0.0.1:${S3_PORT}" audit "" > "$WORK_DIR/s3.all" || fail "s3: read the sink"
    grep -E "(^|/)$1/" "$WORK_DIR/s3.all" || true
}

# same_objects BEFORE AFTER LABEL
same_objects() {
    [ -s "$1" ] || fail "$3: the sink held no objects before the loss"
    diff -u "$1" "$2" > "$WORK_DIR/objects.diff" || { cat "$WORK_DIR/objects.diff"; fail "$3: the sink objects changed"; }
    log_success "$3: the sink still holds the same $(wc -l < "$1") objects, byte for byte"
}

# ------------------------------------------------------------------------------
section "S3 sink"
"$TOOLS/s3server" -addr "127.0.0.1:${S3_PORT}" > "$WORK_DIR/s3.log" 2>&1 &
S3_PID=$!
wait_for_port "$S3_PORT" 20 || fail "The S3 server did not start"
H="$WORK_DIR/s3"
prepare_home "$H" "[observability.storage]
  type = \"s3\"
[observability.storage.s3]
  endpoint = \"127.0.0.1:${S3_PORT}\"
  bucket = \"audit\"
  region = \"us-east-1\"
  plaintext = true
  access_key_file = \"s3.access\"
  secret_key_file = \"s3.secret\"" records
start_mixer_in "$H"
write_records 3 first-chain
verify_until pass 60 "s3: the trail and the sink agree"
s3_objects records > "$WORK_DIR/s3.before"

log_info "s3: the Mixer loses its data directory, the sink keeps the old chain"
stop_mixer
find "$H/data" -mindepth 1 -maxdepth 1 ! -name cluster.key -exec rm -rf {} +
LINES=$(wc -l < "$H/logs/mixer.log")
start_mixer_in "$H"
write_records 1 after-the-loss
wait_for_log "$H/logs/mixer.log" "not sealing" 60 "$LINES" || fail "s3: the sealer did not hold back"
verify_until refused 60 "s3: verify refuses the empty trail"
s3_objects records > "$WORK_DIR/s3.after"
same_objects "$WORK_DIR/s3.before" "$WORK_DIR/s3.after" "s3"

log_info "s3: the recovery, a new sink prefix"
stop_mixer
write_config "$H" records-2
start_mixer_in "$H"
verify_until pass 60 "s3: the new chain verifies under records-2"
s3_objects records > "$WORK_DIR/s3.after-recovery"
same_objects "$WORK_DIR/s3.before" "$WORK_DIR/s3.after-recovery" "s3 after the recovery"
s3_objects records-2 > "$WORK_DIR/s3.new"
[ -s "$WORK_DIR/s3.new" ] || fail "s3: the new prefix holds no seal"
stop_mixer

# ------------------------------------------------------------------------------
section "NATS sink"
H="$WORK_DIR/nats"
prepare_home "$H" "[observability.storage]
  type = \"nats\"
[observability.storage.nats]
  bucket = \"fluxrig_audit\"" records
start_mixer_in "$H"
write_records 3 first-chain
verify_until pass 60 "nats: the trail and the sink agree"
"$TOOLS/sinkpeek" nats "$SNAKE_URL" fluxrig_audit records/ > "$WORK_DIR/nats.before" || fail "nats: read the sink"

log_info "nats: the Mixer loses the two record streams and its checkpoint, the object store stays"
stop_mixer
STREAMS=$(find "$H/data" -type d \( -name flux-record -o -name flux-record-seals \) -path '*streams*')
[ "$(echo "$STREAMS" | grep -c .)" -eq 2 ] || { echo "$STREAMS"; fail "nats: did not find the two record streams on disk"; }
echo "$STREAMS" | xargs rm -rf
find "$H/data" -maxdepth 2 -name '*.duckdb*' -exec rm -f {} +
LINES=$(wc -l < "$H/logs/mixer.log")
start_mixer_in "$H"
write_records 1 after-the-loss
wait_for_log "$H/logs/mixer.log" "not sealing" 60 "$LINES" || fail "nats: the sealer did not hold back"
verify_until refused 60 "nats: verify refuses the empty trail"
"$TOOLS/sinkpeek" nats "$SNAKE_URL" fluxrig_audit records/ > "$WORK_DIR/nats.after" || fail "nats: read the sink"
same_objects "$WORK_DIR/nats.before" "$WORK_DIR/nats.after" "nats"
stop_mixer

log_success "Record sink: PASSED"
