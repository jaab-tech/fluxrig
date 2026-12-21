# Copyright (c) 2026 JAAB Tech SAS, Uruguay
# SPDX-License-Identifier: Apache-2.0
"""
The ports of the suites, moved by FLUXRIG_TEST_PORT_OFFSET.

Every port a suite uses (a Mixer's API, NATS, a terminal listener, a simulated
scheme, a Toxiproxy listener) is written in the suite as the port it uses
without an offset. With FLUXRIG_TEST_PORT_OFFSET set, the harness adds the
offset to each one, so two suites can run at once on one host, each with its
own offset, and a suite can run beside a Mixer that holds the usual ports.

Without the variable, or with 0, nothing changes: every file is used as it is.

The ports reach the processes in three ways, and each is shifted:

- the variables of the .robot and .resource files compute their value from
  the variable themselves, with ${{ }};
- the TOML of a Mixer or a Rack and a scenario given to Import Scenario are
  copied with their ports shifted (materialize);
- the defaults of the keywords in these libraries use port().
"""

import hashlib
import os
import re

OFFSET_ENV = "FLUXRIG_TEST_PORT_OFFSET"
MAX_PORT = 65535


def offset() -> int:
    """The offset from the environment: 0 when the variable is not set."""
    raw = os.environ.get(OFFSET_ENV, "").strip()
    if not raw:
        return 0
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{OFFSET_ENV} must be a whole number, got {raw!r}") from None
    if value < 0:
        raise ValueError(f"{OFFSET_ENV} must not be negative, got {value}")
    return value


def port(p) -> int:
    """The port p moved by the offset."""
    moved = int(p) + offset()
    if moved > MAX_PORT:
        raise ValueError(f"port {p} plus {OFFSET_ENV}={offset()} is {moved}, above {MAX_PORT}")
    return moved


# A port in a file is shifted only where it has the shape of a port:
#   - in a quoted address or after "//": ":8583", "127.0.0.1:10001",
#     "nats://localhost:4222". The host, when there is one, has a letter, a dot
#     or a hyphen. A bare "max:4096" in a Bloblang mapping, or "8583:1987" (a
#     standard and its year), is left alone;
#   - as the value of a key whose name ends in "port": port = 8090, port: 8583.
_HOST_PORT = re.compile(
    r"((?<=[\"'/@])(?:[A-Za-z0-9.\-]*[A-Za-z.\-][A-Za-z0-9.\-]*)?:)(\d{4,5})(?!\d)"
)
_PORT_KEY = re.compile(r"(\b\w*port\s*[=:]\s*[\"']?)(\d{4,5})(?!\d)", re.IGNORECASE)


def shift_text(text: str) -> str:
    """The text with every port in it moved by the offset."""
    if offset() == 0:
        return text

    def moved(m: re.Match) -> str:
        return f"{m.group(1)}{port(m.group(2))}"

    return _PORT_KEY.sub(moved, _HOST_PORT.sub(moved, text))


def materialize(path: str) -> str:
    """
    The path of a file the harness gives to a process. Without an offset it is
    path itself. With one, it is a copy with the ports shifted, under the run's
    work root, named by the original path so that two suites do not share it.
    """
    if offset() == 0:
        return path
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    root = os.environ.get("FLUXRIG_ROBOT_WORK_ROOT") or os.path.join("/tmp", "fluxrig", f"ports-{os.getpid()}")
    out_dir = os.path.join(root, "ports")
    os.makedirs(out_dir, exist_ok=True)
    tag = hashlib.sha256(os.path.abspath(path).encode()).hexdigest()[:12]
    out = os.path.join(out_dir, f"{tag}-{os.path.basename(path)}")
    with open(out, "w", encoding="utf-8") as fh:
        fh.write(shift_text(text))
    return out
