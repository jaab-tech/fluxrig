#!/usr/bin/env bash
# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
#
# Checks that the ports of a Robot suite are free, each moved by
# FLUXRIG_TEST_PORT_OFFSET as the suite moves them (lib/ports.py). It kills
# nothing: require_free_ports.sh names what holds a port and fails.
set -euo pipefail
offset="${FLUXRIG_TEST_PORT_OFFSET:-0}"
[[ "$offset" =~ ^[0-9]+$ ]] || { echo "FLUXRIG_TEST_PORT_OFFSET must be a whole number, got '$offset'" >&2; exit 2; }
moved=()
for p in "$@"; do
  q=$((p + offset))
  (( q <= 65535 )) || { echo "port $p plus FLUXRIG_TEST_PORT_OFFSET=$offset is $q, above 65535" >&2; exit 2; }
  moved+=("$q")
done
exec bash "$(dirname "$0")/../e2e/utils/require_free_ports.sh" "${moved[@]}"
