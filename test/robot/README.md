<!-- Copyright (c) 2025 JAAB Tech SAS, Uruguay All Rights Reserved -->
<!-- See https://jaab.tech -->

# Robot Framework Validation Suite

## 🧪 Overview
This directory contains the **comprehensive validation suites** for fluxrig, covering Business Logic, Topology, and Resilience. Unlike the bash-based regression tests (which focus on local process/CLI mechanics), these tests validate the **system behavior** as a whole.

## 📂 Structure

| Directory | Content |
| :--- | :--- |
| **`suites/`** | The actual Test Cases organized by domain. |
| **`lib/`** | Custom Python libraries (`fluxrigLibrary`, `NATSLibrary`) extending Robot capabilities. |
| **`resources/`** | Reusable keywords (`setup.resource`, `chaos.resource`). |

## 📚 Terminology
*   **Test Case**: A specific validation unit (e.g., "Verify QoS Priority").
*   **Suite**: A file containing multiple related Test Cases.
*   **Scenario**: **Reserved** for fluxrig Topology definitions (`scenario.yaml`). We do NOT use this word for tests.

## 🚀 Running Tests
Use the helper script to run tests in a clean virtual environment:

```bash
# Run all suites
./run.sh

# Run specific suite
./run.sh suites/topology/
```

## Ports

Each suite uses fixed ports: 8090 for the Mixer API, 4222 for NATS, 8583 for a
terminal listener, and others for the schemes and proxies it simulates. To run
a suite beside something that holds them, or two suites at once on one host,
give each run its own offset:

```bash
FLUXRIG_TEST_PORT_OFFSET=2000 make test-robot-specs
FLUXRIG_TEST_PORT_OFFSET=3000 make test-robot-roaming
```

The harness adds the offset to every port of the run (`lib/ports.py`):

- the port variables of the `.robot` and `.resource` files compute their value
  from `${PORT_OFFSET}`;
- `Start Mixer`, `Start Rack`, `fluxrig Check` and `Import Scenario` give the
  process a copy of its TOML or scenario with the ports moved, under the run's
  work directory;
- the default ports of the keywords move too.

Without the variable, or with 0, every file is used as it is. A port is moved
in a file where it has the shape of a port: in a quoted address (`":8583"`,
`"127.0.0.1:10001"`, `"nats://localhost:4222"`) or as the value of a key whose
name ends in `port`. A new port in a suite follows the same rule: a variable
computed from `${PORT_OFFSET}`, or one of these shapes in a file.

## Run events

Set `FLUXRIG_ROBOT_EVENTS` to a file path, and `run.sh` attaches the listener
`lib/RunEvents.py`. The listener appends one JSON line to that file for each
suite and test start and end, for each result file (`output.xml`, `log.html`,
`report.html`), and once when the run closes. An end line has the status, the
message of a failure and the elapsed time. The format is in the docstring of
`lib/RunEvents.py`.

The Robot runner of fluxrig-ent follows the file and publishes the lines on
the bus. The listener itself has no bus connection. Without the variable,
`run.sh` does not attach it.

```bash
FLUXRIG_ROBOT_EVENTS=/tmp/events.jsonl make test-robot-topology
make test-robot-events      # check the listener: no binaries, no ports
```
